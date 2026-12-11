"""Alerts: email (Mailpit in docker compose) and/or a JSON webhook.
Every alert says WHAT failed, WHERE (layer, partition, run) and HOW MANY rows."""
from __future__ import annotations

import json
import logging
import smtplib
import urllib.request
from email.message import EmailMessage

from .config import Settings
from .qc import QCFailure

log = logging.getLogger(__name__)


def build_alert(stage: str, partition: str, run_id: str, exc: BaseException) -> tuple[str, str, dict]:
    if isinstance(exc, QCFailure):
        failures = exc.failures
        rows = sum(f.rows_affected for f in failures)
        what = f"{len(failures)} critical QC check(s) failed: " + ", ".join(f"{f.layer}.{f.name}" for f in failures)
        checks = [{"check": f.name, "layer": f.layer, "partition": f.partition, "observed": f.observed,
                   "threshold": f.threshold, "rows_affected": f.rows_affected, "details": f.details}
                  for f in failures]
    else:
        rows, checks = None, []
        what = f"{type(exc).__name__}: {exc}"

    subject = f"[taxi-etl] FAILED {stage} for {partition} - {what[:120]}"
    lines = [
        f"WHAT:  {what}",
        f"WHERE: layer={stage} partition={partition} run_id={run_id}",
        f"ROWS AFFECTED: {rows if rows is not None else 'unknown (run error, not a data check)'}",
        "EFFECT: this layer and everything after it was NOT published. "
        "Gold still holds the last good numbers.",
        "",
    ]
    for c in checks:
        lines.append(f"- {c['layer']}.{c['check']}: observed={c['observed']} threshold={c['threshold']} "
                     f"rows_affected={c['rows_affected']} {c['details']}")
    payload = {"status": "failed", "stage": stage, "partition": partition, "run_id": run_id,
               "what": what, "rows_affected": rows, "checks": checks}
    return subject, "\n".join(lines), payload


def send(settings: Settings, subject: str, body: str, payload: dict) -> list[str]:
    """Send on every configured channel. Never raises: alerting must not mask the
    original failure."""
    sent = []
    if settings.smtp_host:
        try:
            msg = EmailMessage()
            msg["Subject"], msg["From"], msg["To"] = subject, settings.alert_from, settings.alert_to
            msg.set_content(body)
            with smtplib.SMTP(settings.smtp_host, settings.smtp_port, timeout=10) as s:
                s.send_message(msg)
            sent.append("email")
        except Exception as e:  # noqa: BLE001
            log.error("email alert failed: %s", e)
    if settings.webhook_url:
        try:
            req = urllib.request.Request(settings.webhook_url, data=json.dumps(payload, default=str).encode(),
                                         headers={"Content-Type": "application/json"}, method="POST")
            urllib.request.urlopen(req, timeout=10).close()
            sent.append("webhook")
        except Exception as e:  # noqa: BLE001
            log.error("webhook alert failed: %s", e)
    if not sent:
        log.error("ALERT (no channel configured): %s\n%s", subject, body)
    return sent


def alert_failure(settings: Settings, stage: str, partition: str, run_id: str, exc: BaseException) -> list[str]:
    subject, body, payload = build_alert(stage, partition, run_id, exc)
    return send(settings, subject, body, payload)
