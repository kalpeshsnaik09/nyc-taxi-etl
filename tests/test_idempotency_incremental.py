"""Idempotency: re-running gives identical data. Incremental: a new month only touches
the months its rows belong to."""
from conftest import snapshot
from pipeline.db import connection
from pipeline.runner import run_month

MONTHS = ("2024-01", "2024-02", "2024-03")


def test_rerunning_a_month_gives_identical_results(settings, sent_alerts):
    for m in MONTHS:
        run_month(settings, m)
    first = snapshot(settings)
    run_month(settings, "2024-02")
    assert snapshot(settings) == first
    for m in MONTHS:
        run_month(settings, m)
    assert snapshot(settings) == first


def test_result_does_not_depend_on_arrival_order(settings, sent_alerts):
    for m in MONTHS:
        run_month(settings, m)
    in_order = snapshot(settings)
    # wipe and replay out of order
    import shutil
    shutil.rmtree(settings.data_dir)
    for m in ("2024-03", "2024-02", "2024-01"):
        run_month(settings, m)
    assert snapshot(settings) == in_order


def test_new_month_without_late_rows_does_not_touch_older_months(settings, sent_alerts):
    run_month(settings, "2024-01")
    run_month(settings, "2024-02")
    tables = ["silver.trips", "silver.quarantine", "gold.daily_zone_trips", "gold.monthly_summary"]
    before = snapshot(settings, tables)
    run_month(settings, "2024-03")
    with connection(settings) as con:
        state = con.execute("SELECT affected_months FROM meta.file_state "
                            "WHERE source_file = 'yellow_tripdata_2024-03.parquet'").fetchone()[0]
    assert state == "2024-03"  # only March was rebuilt
    after = snapshot(settings, tables)
    for t in tables:
        old = [r for r in after[t] if "2024-03" not in str(r)]
        assert old == [r for r in before[t] if "2024-03" not in str(r)], t
