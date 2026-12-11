"""Runs one stage (or all three) for one monthly file. Used by the CLI and by Dagster.
Any failure in a stage sends an alert and is re-raised."""
from __future__ import annotations

import logging
import uuid

from . import alerts
from .bronze import stage_bronze
from .config import Settings
from .db import connection
from .gold import stage_gold
from .silver import stage_silver

log = logging.getLogger(__name__)

STAGES = {"bronze": stage_bronze, "silver": stage_silver, "gold": stage_gold}


def run_stage(settings: Settings, stage: str, month: str, run_id: str, alert: bool = True) -> dict:
    try:
        with connection(settings) as con:
            return STAGES[stage](con, settings, run_id, month)
    except Exception as exc:
        log.error("stage %s failed for %s: %s", stage, month, exc)
        if alert:
            alerts.alert_failure(settings, stage, month, run_id, exc)
        raise


def run_month(settings: Settings, month: str, run_id: str | None = None, alert: bool = True) -> dict:
    run_id = run_id or f"cli-{uuid.uuid4().hex[:12]}"
    return {stage: run_stage(settings, stage, month, run_id, alert=alert) for stage in STAGES}
