"""Silver cleaning: every rule, duplicates, refunds, window assignment."""
from collections import Counter

from conftest import JAN_EXPECTED_REASONS, JAN_EXPECTED_VALID, J5, F_LATE
from pipeline.db import connection
from pipeline.runner import run_month


def _reasons(con, source_file):
    return Counter(dict(con.execute(
        "SELECT reason, count(*) FROM silver.quarantine WHERE _source_file = ? GROUP BY 1",
        [source_file]).fetchall()))


def test_january_alone_quarantines_each_bad_row_with_its_reason(settings, sent_alerts):
    run_month(settings, "2024-01")
    with connection(settings) as con:
        assert con.execute("SELECT count(*) FROM silver.trips").fetchone()[0] == JAN_EXPECTED_VALID
        assert _reasons(con, "yellow_tripdata_2024-01.parquet") == Counter(JAN_EXPECTED_REASONS)
        # nothing is lost: bronze rows == silver + quarantine
        assert con.execute("SELECT count(*) FROM bronze.yellow_trips").fetchone()[0] == \
            JAN_EXPECTED_VALID + sum(JAN_EXPECTED_REASONS.values())
    assert sent_alerts == []


def test_silver_rows_satisfy_every_business_rule(settings, sent_alerts):
    for m in ("2024-01", "2024-02", "2024-03"):
        run_month(settings, m)
    with connection(settings) as con:
        bad = con.execute("""
            SELECT count(*) FROM silver.trips
            WHERE NOT (tpep_dropoff_datetime > tpep_pickup_datetime
                       AND tpep_dropoff_datetime - tpep_pickup_datetime <= INTERVAL 6 HOUR
                       AND trip_distance > 0 AND trip_distance <= 100
                       AND total_amount > 0 AND fare_amount >= 0)""").fetchone()[0]
        assert bad == 0
        assert con.execute("SELECT count(*) - count(DISTINCT trip_id) FROM silver.trips").fetchone()[0] == 0


def test_late_trip_and_cross_file_refund_update_january(settings, sent_alerts):
    run_month(settings, "2024-01")
    run_month(settings, "2024-02")
    with connection(settings) as con:
        jan = con.execute("SELECT tpep_pickup_datetime, _source_file FROM silver.trips "
                          "WHERE trip_month = DATE '2024-01-01'").fetchall()
        pickups = {p for p, _ in jan}
        assert F_LATE["tpep_pickup_datetime"] in pickups          # late arrival counted in January
        assert J5["tpep_pickup_datetime"] not in pickups           # refunded by the February file
        assert len(jan) == JAN_EXPECTED_VALID - 1 + 1
        q = dict(con.execute("""SELECT _source_file || ':' || reason, count(*) FROM silver.quarantine
                                WHERE trip_month = DATE '2024-01-01' AND reason LIKE 'refund%'
                                GROUP BY 1""").fetchall())
        assert q == {"yellow_tripdata_2024-01.parquet:refunded_original": 2,
                     "yellow_tripdata_2024-01.parquet:refund_reversal": 1,
                     "yellow_tripdata_2024-02.parquet:refund_reversal": 1}
        assert _reasons(con, "yellow_tripdata_2024-02.parquet")["pickup_after_file_month"] == 1
        state = con.execute("SELECT affected_months FROM meta.file_state "
                            "WHERE source_file = 'yellow_tripdata_2024-02.parquet'").fetchone()[0]
        assert state == "2024-01,2024-02"
        assert con.execute("SELECT trips FROM gold.monthly_summary WHERE trip_month = DATE '2024-01-01'"
                           ).fetchone()[0] == JAN_EXPECTED_VALID


def test_trip_in_nonexistent_dst_hour_is_kept_and_reconciles(settings, sent_alerts):
    for m in ("2024-01", "2024-02", "2024-03"):
        run_month(settings, m)
    with connection(settings) as con:
        row = con.execute("""SELECT sum(trips), max(weather_condition) FROM gold.hourly_borough_weather
                             WHERE pickup_hour = TIMESTAMP '2024-03-10 02:00:00'""").fetchone()
        assert row == (1, "unknown")
