"""Dagster code location: three monthly-partitioned assets (bronze -> silver -> gold),
a daily schedule, manual backfill from the UI, and a run-failure sensor.

All state lives in DuckDB, so assets pass nothing in memory; each asset reads what the
previous one published. Runs are serialised (max_concurrent_runs: 1 in dagster.yaml)
because DuckDB allows one writer. Correctness does not depend on run order: silver for a
month is a pure function of all bronze rows for that month."""
from __future__ import annotations

import json
from datetime import datetime

from dagster import (AssetExecutionContext, AssetSelection, DefaultScheduleStatus,
                     DefaultSensorStatus, Definitions, Failure, MaterializeResult, MetadataValue,
                     MonthlyPartitionsDefinition, RunFailureSensorContext, RunRequest, asset,
                     define_asset_job, run_failure_sensor, schedule)

from . import alerts
from .config import NY_TZ, load_settings
from .qc import QCFailure
from .runner import run_stage
from .timeutil import add_months, parse_month

settings = load_settings()

monthly = MonthlyPartitionsDefinition(
    start_date=f"{settings.first_month}-01",
    end_date=add_months(parse_month(settings.last_month), 1).isoformat(),  # exclusive
    timezone=NY_TZ,
)


def _jsonable(value):
    return json.loads(json.dumps(value, default=str))


def _run(context: AssetExecutionContext, stage: str) -> MaterializeResult:
    month = context.partition_key[:7]
    try:
        result = run_stage(settings, stage, month, context.run_id)  # alerts on failure
    except QCFailure as e:
        raise Failure(
            description=f"{stage} blocked for {month}: {len(e.failures)} critical QC check(s) failed",
            metadata={
                "failed_checks": MetadataValue.json([f.__dict__ for f in e.failures]),
                "rows_affected": sum(f.rows_affected for f in e.failures),
            },
            allow_retries=False,
        ) from e
    return MaterializeResult(metadata={"result": MetadataValue.json(_jsonable(result))})


@asset(partitions_def=monthly, group_name="taxi",
       description="Fetch the month's trip file + zone lookup, check it, land it as-is in bronze.")
def bronze_trips(context: AssetExecutionContext) -> MaterializeResult:
    return _run(context, "bronze")


@asset(partitions_def=monthly, group_name="taxi", deps=[bronze_trips],
       description="Clean, type, dedupe, remove refunds; quarantine failures with a reason. "
                   "Rebuilds every trip month the file touches (late arrivals).")
def silver_trips(context: AssetExecutionContext) -> MaterializeResult:
    return _run(context, "silver")


@asset(partitions_def=monthly, group_name="taxi", deps=[silver_trips],
       description="Daily zone trips/revenue, hourly borough demand with weather, monthly summary. "
                   "Published only if every critical check passes.")
def gold_tables(context: AssetExecutionContext) -> MaterializeResult:
    return _run(context, "gold")


monthly_job = define_asset_job(
    "monthly_taxi_etl",
    selection=AssetSelection.assets(bronze_trips, silver_trips, gold_tables),
    partitions_def=monthly,
)


@schedule(job=monthly_job, cron_schedule="0 6 * * *", execution_timezone=NY_TZ,
          default_status=DefaultScheduleStatus.RUNNING)
def daily_refresh(context):
    """Every morning at 06:00 New York time, (re)process the latest month. Re-runs are
    idempotent, so this also picks up corrected/late files without double counting."""
    key = monthly.get_last_partition_key()
    if key is None:
        return []
    return RunRequest(partition_key=key, tags={"trigger": "daily_refresh"})


@run_failure_sensor(monitored_jobs=[monthly_job], default_status=DefaultSensorStatus.RUNNING)
def alert_on_run_failure(context: RunFailureSensorContext):
    """Step failures are alerted by the pipeline itself (with QC detail). This catches
    the rest: a run that died without a step failure (crash, OOM, launch error)."""
    if context.get_step_failure_events():
        return
    run = context.dagster_run
    subject = f"[taxi-etl] FAILED run {run.run_id} ({run.tags.get('dagster/partition', 'no partition')})"
    body = (f"WHAT:  run failed outside a pipeline step: {context.failure_event.message}\n"
            f"WHERE: job={run.job_name} partition={run.tags.get('dagster/partition')} run_id={run.run_id}\n"
            f"ROWS AFFECTED: unknown\nEFFECT: nothing was published by this run.\n"
            f"TIME: {datetime.now().isoformat(timespec='seconds')}")
    alerts.send(settings, subject, body, {"status": "failed", "run_id": run.run_id,
                                         "partition": run.tags.get("dagster/partition"),
                                         "what": context.failure_event.message, "rows_affected": None})


defs = Definitions(
    assets=[bronze_trips, silver_trips, gold_tables],
    jobs=[monthly_job],
    schedules=[daily_refresh],
    sensors=[alert_on_run_failure],
)
