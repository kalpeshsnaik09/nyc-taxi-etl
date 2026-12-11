"""Quality-check primitives. Each layer produces CheckResults; all are logged to
gold.qc_results, and any failed *critical* check raises QCFailure, which stops the
layer from publishing (and therefore stops everything downstream, including gold)."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

import duckdb

CRITICAL = "critical"
WARNING = "warning"


@dataclass(frozen=True)
class CheckResult:
    name: str
    layer: str
    partition: str
    severity: str
    passed: bool
    observed: str = ""
    threshold: str = ""
    rows_affected: int = 0
    details: str = ""

    @property
    def status(self) -> str:
        if self.passed:
            return "pass"
        return "fail" if self.severity == CRITICAL else "warn"

    def summary(self) -> str:
        return (
            f"[{self.status.upper()}] {self.layer}.{self.name} on {self.partition}: "
            f"observed={self.observed} threshold={self.threshold} "
            f"rows_affected={self.rows_affected}. {self.details}".strip()
        )


class QCFailure(Exception):
    def __init__(self, failures: list[CheckResult]):
        self.failures = failures
        super().__init__("; ".join(f.summary() for f in failures))


def check(name, layer, partition, severity, passed, observed="", threshold="", rows_affected=0, details=""):
    return CheckResult(name, layer, partition, severity, bool(passed), str(observed), str(threshold),
                       int(rows_affected or 0), details)


def record(con: duckdb.DuckDBPyConnection, run_id: str, results: list[CheckResult]) -> None:
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    con.executemany(
        "INSERT INTO gold.qc_results VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [(run_id, now, r.partition, r.layer, r.name, r.severity, r.status, r.observed,
          r.threshold, r.rows_affected, r.details) for r in results],
    )


def enforce(results: list[CheckResult]) -> None:
    failures = [r for r in results if r.severity == CRITICAL and not r.passed]
    if failures:
        raise QCFailure(failures)


def record_and_enforce(con, run_id: str, results: list[CheckResult]) -> list[CheckResult]:
    record(con, run_id, results)
    enforce(results)
    return results
