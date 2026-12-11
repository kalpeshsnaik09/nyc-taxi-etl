# CLAUDE.md — project memory for the AI agent

Keep this file current. When a decision changes, update it in the same commit.

## What this is
Medallion ETL for NYC Yellow Taxi trips (Jan–Mar 2024) plus Open-Meteo hourly weather.
It answers: how many real trips, how much revenue, where demand came from, and whether rain changes it.
Stack: Python 3.12, DuckDB (single file `data/warehouse.duckdb`), Dagster 1.9, Mailpit, Docker Compose.

## Commands
- Tests (offline): `pytest -q`
- One month: `python -m pipeline run --month 2024-01` · all: `python -m pipeline run --all`
- Answers: `python -m pipeline answers --markdown`
- Broken-file demo: `python -m pipeline break --month 2024-03 --mode bad_values` / `unbreak`
- Full stack: `docker compose up --build` → Dagster :3000, Mailpit :8025

## Layout
`pipeline/rules.py` is the ONLY place business rules live (SQL fragments). `bronze.py`, `silver.py`
and `gold.py` each build staging → run QC (`qc.py`) → swap in one transaction. `runner.py` wraps a
stage, alerts on failure and re-raises. `dagster_defs.py` is a thin wrapper around `runner.run_stage`.

## Invariants — do not break these
1. Silver and gold are partitioned by **trip month** (NY pickup month), not source file. A run
   rebuilds only `meta.file_state.affected_months` for that file, from ALL bronze rows of those months.
2. Results must be a pure function of bronze: deterministic `trip_id = md5(source_file:row)`,
   every window function has `ORDER BY _source_file, _source_row`, money is DECIMAL (never sum DOUBLE).
3. Nothing is published unless its layer's critical checks pass. Never write gold outside the
   staging→check→swap path.
4. Bronze is raw: rename columns to canonical names, but never clean or filter values there.
5. Timestamps are New York wall-clock (naive). Weather arrives in GMT and is converted in `weather.py`.
6. No PRIMARY KEY constraints (DuckDB rejects DELETE+INSERT of the same key in one transaction);
   uniqueness is a QC check.
7. The pipeline fetches its own data over HTTP. It must never depend on MCP or the agent.

## Data gotchas (verified with the DuckDB MCP; add more as found)
- Column casing drifts: `Airport_fee` vs `airport_fee`. Mapping is case-insensitive in `db.TRIP_COLUMNS`.
- Files contain pickups years outside their month (e.g. 2002, 2009). These are quarantined by the window rule.
- Refunds/disputes = negative copies of a trip (negative fare/total, often payment_type 3/4).
  A reversal can arrive in a later file than the original.
- Open-Meteo `precipitation` at T = total for [T-1h, T). Local hour H uses the reading stamped H+1.
- 2024-03-10 02:00–03:00 does not exist in New York; meters may still stamp it.
- Cash tips are recorded as 0, so tip % over all trips understates tipping.

## Conventions
- New rule → add it to `rules.py`, a reason code, a test row in `tests/conftest.py`, and a line in README Assumptions.
- New check → `qc.check(...)` with an explicit severity, `rows_affected`, and a threshold in `config.py`.
- Tests use synthetic fixtures only (no network). Add a fixture row for every new edge case.
- Before saying something is done: run `pytest -q`. For SQL changes, also run against the real files
  and compare the answers before and after.

## How to check the agent's work (for me, the human)
- Ask for the SQL that answers a question and run it myself in the DuckDB MCP before trusting a number.
- Reconcile: bronze rows = silver + quarantine, per month and per file.
- Re-run a month and diff `snapshot()`; it must be identical.

## Open decisions / TODO
- [ ] Calibrate QC thresholds on real data (quarantine rate, row-count tolerance, in-month share).
- [ ] Record final answers in README.
