import pytest

dagster = pytest.importorskip("dagster")


def test_definitions_load_with_schedule_sensor_and_three_partitions():
    from pipeline.dagster_defs import defs, monthly
    assert monthly.get_partition_keys() == ["2024-01-01", "2024-02-01", "2024-03-01"]
    repo = defs.get_repository_def()
    assert repo.has_job("monthly_taxi_etl")
    assert repo.has_schedule_def("daily_refresh")
    assert repo.has_sensor_def("alert_on_run_failure")
