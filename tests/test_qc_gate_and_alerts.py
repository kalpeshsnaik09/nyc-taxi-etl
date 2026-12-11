"""A broken file must be blocked before gold and must raise an alert that says what
failed, where, and how many rows."""
import pytest

from conftest import MAR_ROWS, snapshot, trip, write_trips
from pipeline.alerts import build_alert
from pipeline.db import connection
from pipeline.qc import CRITICAL, QCFailure, check
from pipeline.runner import run_month

GOLD = ["gold.daily_zone_trips", "gold.hourly_borough_weather", "gold.monthly_summary"]


def _load_good(settings):
    for m in ("2024-01", "2024-02", "2024-03"):
        run_month(settings, m)


def test_bad_values_block_gold_and_alert(settings, sent_alerts):
    _load_good(settings)
    gold_before = snapshot(settings, GOLD + ["silver.trips"])

    strict = settings.with_overrides(quarantine_critical_rate=0.5)
    settings.inject_dir.mkdir(parents=True)
    bad_rows = [trip(f"2024-03-{d:02d} 10:00:00", trip_distance=-1.0) for d in range(1, 11)]
    write_trips(settings.inject_dir / "yellow_tripdata_2024-03.parquet", bad_rows)

    with pytest.raises(QCFailure) as exc:
        run_month(strict, "2024-03")
    assert any(f.name.startswith("quarantine_rate[2024-03]") for f in exc.value.failures)

    assert snapshot(settings, GOLD + ["silver.trips"]) == gold_before  # nothing published

    assert len(sent_alerts) == 1
    alert = sent_alerts[0]
    assert alert["payload"]["stage"] == "silver" and alert["payload"]["partition"] == "2024-03"
    assert alert["payload"]["rows_affected"] == 10
    assert "WHAT:" in alert["body"] and "WHERE:" in alert["body"] and "ROWS AFFECTED: 10" in alert["body"]

    with connection(settings) as con:
        fails = con.execute("SELECT layer, check_name, rows_affected FROM gold.qc_results "
                            "WHERE status = 'fail'").fetchall()
    assert ("silver", "quarantine_rate[2024-03]", 10) in fails


def test_schema_break_is_stopped_at_bronze(settings, sent_alerts):
    _load_good(settings)
    before = snapshot(settings, GOLD + ["bronze.yellow_trips"])
    settings.inject_dir.mkdir(parents=True)
    write_trips(settings.inject_dir / "yellow_tripdata_2024-03.parquet", MAR_ROWS,
                drop=("tpep_dropoff_datetime",))

    with pytest.raises(QCFailure) as exc:
        run_month(settings, "2024-03")
    assert [f.name for f in exc.value.failures] == ["schema_contract"]
    assert snapshot(settings, GOLD + ["bronze.yellow_trips"]) == before
    assert sent_alerts[0]["payload"]["stage"] == "bronze"
    assert sent_alerts[0]["payload"]["rows_affected"] == len(MAR_ROWS)


def test_recovery_after_fix_matches_original(settings, sent_alerts):
    _load_good(settings)
    good = snapshot(settings, GOLD)
    settings.inject_dir.mkdir(parents=True)
    bad = settings.inject_dir / "yellow_tripdata_2024-03.parquet"
    write_trips(bad, MAR_ROWS, drop=("tpep_dropoff_datetime",))
    with pytest.raises(QCFailure):
        run_month(settings, "2024-03")
    bad.unlink()
    run_month(settings, "2024-03")
    assert snapshot(settings, GOLD) == good


def test_alert_for_non_qc_error_still_says_what_and_where():
    subject, body, payload = build_alert("bronze", "2024-02", "run-1", RuntimeError("download failed: 404"))
    assert "download failed" in subject and "partition=2024-02" in body
    assert payload["rows_affected"] is None


def test_alert_lists_every_failed_check():
    failures = [check("a", "silver", "2024-01", CRITICAL, False, "0.4", "<= 0.15", 120),
                check("b", "silver", "2024-01", CRITICAL, False, "3", "0", 3)]
    _, body, payload = build_alert("silver", "2024-01", "r", QCFailure(failures))
    assert payload["rows_affected"] == 123 and "silver.a" in body and "silver.b" in body
