"""Silver: one row per real trip; everything else goes to silver.quarantine with a reason.

Partitioning: silver is partitioned by *trip month* (month of the New York pickup time),
not by source file. Processing a file rebuilds only the trip months it touches, from
all bronze rows of those months. This makes the result a pure function of bronze:
- idempotent: re-running a file yields identical rows (trip_id is derived from lineage);
- incremental: a new month only rebuilds the months its rows belong to;
- late arrivals: a February file carrying January trips rebuilds January, so duplicates
  and refunds are matched across files.
"""
from __future__ import annotations

import logging

import duckdb

from . import qc, weather
from .config import Settings
from .bronze import sql_str
from .db import TRIP_COLUMNS, transaction
from .fetch import trip_file_name
from .rules import (DECIMAL_COLUMNS, RULE_REASON_SQL, VALID_TRIP_SQL, file_reason_sql,
                    in_window_sql)
from .timeutil import parse_month

log = logging.getLogger(__name__)
LAYER = "silver"

TRIP_COLS = [c for c, _, _, _ in TRIP_COLUMNS]
_DEDUP_KEY = ", ".join(TRIP_COLS)  # an exact duplicate = every source column equal
_REFUND_KEY = "vendor_id, tpep_pickup_datetime, tpep_dropoff_datetime, pu_location_id, do_location_id"


def affected_months(con: duckdb.DuckDBPyConnection, source_file: str) -> list[str]:
    row = con.execute("SELECT affected_months FROM meta.file_state WHERE source_file = ?",
                      [source_file]).fetchone()
    if row is None:
        raise RuntimeError(f"no bronze state for {source_file}; run the bronze stage first")
    return [m for m in row[0].split(",") if m]


def set_affected(con, months: list[str]) -> None:
    con.execute("CREATE OR REPLACE TEMP TABLE _affected (m DATE)")
    if months:
        con.executemany("INSERT INTO _affected VALUES (?)", [(parse_month(m),) for m in months])


def build_staging(con: duckdb.DuckDBPyConnection, settings: Settings, source_file: str) -> None:
    cand_cols = ",\n            ".join(
        f"TRY_CAST(round({c}, 2) AS DECIMAL(18, 2)) AS {c}" if c in DECIMAL_COLUMNS else c
        for c in TRIP_COLS)

    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE stg_cand AS
        SELECT md5(_source_file || ':' || CAST(_source_row AS VARCHAR)) AS trip_id,
               CAST(date_trunc('month', tpep_pickup_datetime) AS DATE) AS trip_month,
               {cand_cols},
               _source_file, _source_row
        FROM bronze.yellow_trips
        WHERE {in_window_sql(settings)}
          AND CAST(date_trunc('month', tpep_pickup_datetime) AS DATE) IN (SELECT m FROM _affected)""")

    # Duplicates first, then refund pairs (an original + its negative reversal, matched
    # one-to-one on trip identity and |total_amount|), then the business rules.
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE stg_class AS
        WITH d AS (
            SELECT *, row_number() OVER (PARTITION BY {_DEDUP_KEY}
                                         ORDER BY _source_file, _source_row) AS dup_rn
            FROM stg_cand
        ),
        pos AS (
            SELECT trip_id, {_REFUND_KEY}, total_amount AS amt,
                   row_number() OVER (PARTITION BY {_REFUND_KEY}, total_amount
                                      ORDER BY _source_file, _source_row) AS k
            FROM d WHERE dup_rn = 1 AND total_amount > 0
        ),
        neg AS (
            SELECT trip_id, {_REFUND_KEY}, -total_amount AS amt,
                   row_number() OVER (PARTITION BY {_REFUND_KEY}, total_amount
                                      ORDER BY _source_file, _source_row) AS k
            FROM d WHERE dup_rn = 1 AND total_amount < 0
        ),
        pairs AS (
            SELECT p.trip_id AS orig_id, n.trip_id AS rev_id
            FROM pos p JOIN neg n
              ON p.vendor_id IS NOT DISTINCT FROM n.vendor_id
             AND p.tpep_pickup_datetime = n.tpep_pickup_datetime
             AND p.tpep_dropoff_datetime IS NOT DISTINCT FROM n.tpep_dropoff_datetime
             AND p.pu_location_id IS NOT DISTINCT FROM n.pu_location_id
             AND p.do_location_id IS NOT DISTINCT FROM n.do_location_id
             AND p.amt = n.amt AND p.k = n.k
        )
        SELECT d.*,
               CASE
                   WHEN d.dup_rn > 1 THEN 'duplicate'
                   WHEN d.trip_id IN (SELECT rev_id FROM pairs) THEN 'refund_reversal'
                   WHEN d.trip_id IN (SELECT orig_id FROM pairs) THEN 'refunded_original'
                   ELSE {RULE_REASON_SQL}
               END AS reason
        FROM d""")

    con.execute("""
        CREATE OR REPLACE TEMP TABLE stg_trips AS
        SELECT c.trip_id, c.trip_month,
               CAST(c.tpep_pickup_datetime AS DATE) AS pickup_date,
               date_trunc('hour', c.tpep_pickup_datetime) AS pickup_hour,
               c.tpep_pickup_datetime, c.tpep_dropoff_datetime,
               CAST(date_diff('second', c.tpep_pickup_datetime, c.tpep_dropoff_datetime) / 60.0
                    AS DECIMAL(8, 2)) AS duration_min,
               c.vendor_id, TRY_CAST(c.passenger_count AS INTEGER) AS passenger_count,
               c.trip_distance, TRY_CAST(c.ratecode_id AS INTEGER) AS ratecode_id,
               c.store_and_fwd_flag, c.pu_location_id, c.do_location_id,
               coalesce(z.borough, 'Unknown') AS pu_borough,
               coalesce(z.zone, 'Unknown') AS pu_zone,
               TRY_CAST(c.payment_type AS INTEGER) AS payment_type,
               c.fare_amount, c.extra, c.mta_tax, c.tip_amount, c.tolls_amount,
               c.improvement_surcharge, c.total_amount, c.congestion_surcharge, c.airport_fee,
               c._source_file, c._source_row
        FROM stg_class c LEFT JOIN silver.dim_zone z ON z.location_id = c.pu_location_id
        WHERE c.reason IS NULL""")

    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE stg_q_month AS
        SELECT {", ".join(TRIP_COLS)}, _source_file, _source_row, trip_month, reason
        FROM stg_class WHERE reason IS NOT NULL""")

    # Rows of *this* file that cannot be assigned to a month partition.
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE stg_q_file AS
        SELECT {", ".join(TRIP_COLS)}, _source_file, _source_row,
               CAST(NULL AS DATE) AS trip_month, {file_reason_sql(settings)} AS reason
        FROM bronze.yellow_trips
        WHERE _source_file = {sql_str(source_file)} AND NOT coalesce({in_window_sql(settings)}, false)""")


def checks(con: duckdb.DuckDBPyConnection, settings: Settings, partition: str, months: list[str]) -> list:
    out = []
    bronze_rows = con.execute(f"""
        SELECT count(*) FROM bronze.yellow_trips
        WHERE {in_window_sql(settings)}
          AND CAST(date_trunc('month', tpep_pickup_datetime) AS DATE) IN (SELECT m FROM _affected)""").fetchone()[0]
    n_trips = con.execute("SELECT count(*) FROM stg_trips").fetchone()[0]
    n_q = con.execute("SELECT count(*) FROM stg_q_month").fetchone()[0]
    out.append(qc.check("row_conservation", LAYER, partition, qc.CRITICAL, bronze_rows == n_trips + n_q,
                        f"bronze={bronze_rows} silver={n_trips} quarantine={n_q}", "bronze = silver + quarantine",
                        abs(bronze_rows - n_trips - n_q)))

    dupes = con.execute("SELECT count(*) - count(DISTINCT trip_id) FROM stg_trips").fetchone()[0]
    out.append(qc.check("trip_id_unique", LAYER, partition, qc.CRITICAL, dupes == 0, dupes, "0", dupes))

    violations = con.execute(
        f"SELECT count(*) FROM stg_trips WHERE NOT coalesce({VALID_TRIP_SQL}, false)").fetchone()[0]
    out.append(qc.check("business_rules_hold", LAYER, partition, qc.CRITICAL, violations == 0,
                        violations, "0", violations, "re-check of every valid-trip rule on published rows"))

    for month in months:
        total, quarantined = con.execute("""
            SELECT count(*), count(*) FILTER (WHERE reason IS NOT NULL)
            FROM stg_class WHERE trip_month = ?""", [parse_month(month)]).fetchone()
        rate = quarantined / total if total else 0.0
        out.append(qc.check(f"quarantine_rate[{month}]", LAYER, partition, qc.CRITICAL,
                            rate <= settings.quarantine_critical_rate, f"{rate:.4f}",
                            f"<= {settings.quarantine_critical_rate}", quarantined if rate > settings.quarantine_critical_rate else 0))
        out.append(qc.check(f"quarantine_rate_warn[{month}]", LAYER, partition, qc.WARNING,
                            rate <= settings.quarantine_warn_rate, f"{rate:.4f}",
                            f"<= {settings.quarantine_warn_rate}", quarantined))

        hours_total = len(weather.ny_local_hours(parse_month(month)))
        missing = weather.missing_hours(con, month)
        share = missing / hours_total
        out.append(qc.check(f"weather_coverage[{month}]", LAYER, partition, qc.CRITICAL,
                            share <= settings.max_missing_weather_share, f"{missing}/{hours_total} hours missing",
                            f"<= {settings.max_missing_weather_share:.1%}", missing))

    unknown = con.execute("SELECT count(*) FILTER (WHERE pu_borough = 'Unknown'), count(*) FROM stg_trips").fetchone()
    rate = unknown[0] / unknown[1] if unknown[1] else 0.0
    out.append(qc.check("unknown_pickup_zone_rate", LAYER, partition, qc.WARNING,
                        rate <= settings.unknown_zone_warn_rate, f"{rate:.4f}",
                        f"<= {settings.unknown_zone_warn_rate}", unknown[0]))
    return out


def stage_silver(con: duckdb.DuckDBPyConnection, settings: Settings, run_id: str, month: str) -> dict:
    source_file = trip_file_name(month)
    months = affected_months(con, source_file)
    weather.ensure_weather(con, settings, months)
    set_affected(con, months)
    build_staging(con, settings, source_file)
    qc.record_and_enforce(con, run_id, checks(con, settings, month, months))

    with transaction(con):
        con.execute("DELETE FROM silver.trips WHERE trip_month IN (SELECT m FROM _affected)")
        con.execute("INSERT INTO silver.trips BY NAME SELECT * FROM stg_trips")
        con.execute("""DELETE FROM silver.quarantine
                       WHERE trip_month IN (SELECT m FROM _affected)
                          OR (trip_month IS NULL AND _source_file = ?)""", [source_file])
        con.execute("INSERT INTO silver.quarantine BY NAME SELECT * FROM stg_q_month")
        con.execute("INSERT INTO silver.quarantine BY NAME SELECT * FROM stg_q_file")

    stats = {
        "affected_months": months,
        "valid_trips": con.execute("SELECT count(*) FROM stg_trips").fetchone()[0],
        "quarantined_in_months": con.execute("SELECT count(*) FROM stg_q_month").fetchone()[0],
        "quarantined_out_of_window": con.execute("SELECT count(*) FROM stg_q_file").fetchone()[0],
    }
    log.info("silver %s: %s", source_file, stats)
    return stats
