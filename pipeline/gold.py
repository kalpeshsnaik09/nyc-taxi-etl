"""Gold: business tables, rebuilt for the trip months a file touched. Built into staging
tables, reconciled against silver, and only then swapped in inside one transaction —
so a failed critical check leaves the published gold exactly as it was."""
from __future__ import annotations

import logging

import duckdb

from . import qc
from .db import transaction
from .fetch import trip_file_name
from .silver import affected_months, set_affected
from .timeutil import add_months, ny_local_hours, parse_month

log = logging.getLogger(__name__)
LAYER = "gold"
GOLD_TABLES = ("daily_zone_trips", "hourly_borough_weather", "monthly_summary")


def build_staging(con: duckdb.DuckDBPyConnection, months: list[str]) -> None:
    con.execute("CREATE OR REPLACE TEMP TABLE _hours_cal (trip_month DATE, pickup_hour TIMESTAMP)")
    rows = [(parse_month(m), h) for m in months for h in ny_local_hours(parse_month(m))]
    if rows:
        con.executemany("INSERT INTO _hours_cal VALUES (?, ?)", rows)
    # Calendar = every real local hour, plus any hour a trip reports (e.g. a meter
    # stamping 02:30 on the spring-forward day) so nothing is dropped from the grid.
    con.execute("""
        CREATE OR REPLACE TEMP TABLE _hours AS
        SELECT DISTINCT trip_month, pickup_hour FROM (
            SELECT * FROM _hours_cal
            UNION ALL
            SELECT trip_month, pickup_hour FROM silver.trips WHERE trip_month IN (SELECT m FROM _affected))""")

    con.execute("""
        CREATE OR REPLACE TEMP TABLE stg_daily_zone_trips AS
        SELECT trip_month, pickup_date, pu_location_id, pu_borough, pu_zone,
               count(*) AS trips, sum(total_amount) AS revenue, sum(fare_amount) AS fare_sum,
               sum(tip_amount) AS tip_sum, sum(trip_distance) AS distance_sum
        FROM silver.trips WHERE trip_month IN (SELECT m FROM _affected)
        GROUP BY ALL""")

    con.execute("""
        CREATE OR REPLACE TEMP TABLE stg_hourly_borough_weather AS
        WITH boroughs AS (
            SELECT DISTINCT borough AS pu_borough FROM silver.dim_zone
            UNION SELECT DISTINCT pu_borough FROM silver.trips WHERE trip_month IN (SELECT m FROM _affected)
        ),
        agg AS (
            SELECT trip_month, pickup_hour, pu_borough, count(*) AS trips, sum(total_amount) AS revenue,
                   sum(fare_amount) AS fare_sum, sum(tip_amount) AS tip_sum
            FROM silver.trips WHERE trip_month IN (SELECT m FROM _affected)
            GROUP BY ALL
        )
        SELECT h.trip_month, h.pickup_hour, b.pu_borough,
               coalesce(a.trips, 0) AS trips, coalesce(a.revenue, 0) AS revenue,
               coalesce(a.fare_sum, 0) AS fare_sum, coalesce(a.tip_sum, 0) AS tip_sum,
               w.precipitation_mm, w.temperature_c,
               CASE WHEN w.precipitation_mm IS NULL THEN 'unknown'
                    WHEN w.precipitation_mm >= 1 THEN 'rain'
                    WHEN w.precipitation_mm = 0 THEN 'dry'
                    ELSE 'light' END AS weather_condition
        FROM _hours h
        CROSS JOIN boroughs b
        LEFT JOIN agg a ON a.trip_month = h.trip_month AND a.pickup_hour = h.pickup_hour
                       AND a.pu_borough = b.pu_borough
        LEFT JOIN silver.weather_hourly w ON w.hour_start_local = h.pickup_hour""")

    con.execute("""
        CREATE OR REPLACE TEMP TABLE stg_monthly_summary AS
        SELECT trip_month, count(*) AS trips, sum(total_amount) AS revenue,
               sum(fare_amount) AS fare_sum, sum(tip_amount) AS tip_sum,
               round(100 * sum(tip_amount) / nullif(sum(fare_amount), 0), 2) AS tip_pct
        FROM silver.trips WHERE trip_month IN (SELECT m FROM _affected)
        GROUP BY trip_month""")


def checks(con: duckdb.DuckDBPyConnection, partition: str, months: list[str]) -> list:
    out = []
    silver_totals = {r[0]: (r[1], r[2]) for r in con.execute("""
        SELECT trip_month, count(*), sum(total_amount) FROM silver.trips
        WHERE trip_month IN (SELECT m FROM _affected) GROUP BY 1""").fetchall()}
    for table in GOLD_TABLES:
        got = {r[0]: (r[1], r[2]) for r in con.execute(
            f"SELECT trip_month, sum(trips), sum(revenue) FROM stg_{table} GROUP BY 1").fetchall()}
        bad = {m for m in set(silver_totals) | set(got)
               if (silver_totals.get(m, (0, 0))[0], silver_totals.get(m, (0, 0))[1] or 0)
               != (got.get(m, (0, 0))[0], got.get(m, (0, 0))[1] or 0)}
        diff_rows = sum(abs((silver_totals.get(m, (0, 0))[0] or 0) - (got.get(m, (0, 0))[0] or 0)) for m in bad)
        out.append(qc.check(f"{table}_reconciles_with_silver", LAYER, partition, qc.CRITICAL, not bad,
                            f"{len(bad)} month(s) differ", "trips and revenue equal silver", diff_rows,
                            ",".join(sorted(str(m) for m in bad))))

    neg = con.execute("SELECT count(*) FROM stg_daily_zone_trips WHERE revenue <= 0").fetchone()[0]
    out.append(qc.check("no_non_positive_revenue", LAYER, partition, qc.CRITICAL, neg == 0, neg, "0", neg))

    for month in months:
        m = parse_month(month)
        days = (add_months(m, 1) - m).days
        have = con.execute("SELECT count(DISTINCT pickup_date) FROM stg_daily_zone_trips WHERE trip_month = ?",
                           [m]).fetchone()[0]
        out.append(qc.check(f"every_day_has_trips[{month}]", LAYER, partition, qc.WARNING, have == days,
                            f"{have}/{days} days", f"{days}/{days}", days - have))
        unknown_wx = con.execute("""SELECT count(DISTINCT pickup_hour) FROM stg_hourly_borough_weather
                                    WHERE trip_month = ? AND weather_condition = 'unknown'""", [m]).fetchone()[0]
        out.append(qc.check(f"hours_without_weather[{month}]", LAYER, partition, qc.WARNING, unknown_wx == 0,
                            unknown_wx, "0", unknown_wx,
                            "expected 1 on the spring-forward day if a meter stamped the skipped hour"))
    return out


def stage_gold(con: duckdb.DuckDBPyConnection, settings, run_id: str, month: str) -> dict:
    months = affected_months(con, trip_file_name(month))
    set_affected(con, months)
    build_staging(con, months)
    qc.record_and_enforce(con, run_id, checks(con, month, months))
    with transaction(con):
        for table in GOLD_TABLES:
            con.execute(f"DELETE FROM gold.{table} WHERE trip_month IN (SELECT m FROM _affected)")
            con.execute(f"INSERT INTO gold.{table} BY NAME SELECT * FROM stg_{table}")
    summary = con.execute("""SELECT strftime(trip_month, '%Y-%m'), trips, revenue FROM gold.monthly_summary
                             WHERE trip_month IN (SELECT m FROM _affected) ORDER BY 1""").fetchall()
    log.info("gold published for %s: %s", months, summary)
    return {"published_months": months,
            "monthly": {m: {"trips": t, "revenue": float(r)} for m, t, r in summary}}
