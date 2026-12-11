# NYC Taxi ETL — medallion pipeline with QC gates and alerts

Answers four morning questions for city operations: how many **real** trips, how much
we **earned**, **where** demand came from, and whether **rain** changes demand.
Built with an AI coding agent. See `AI_JOURNAL.md` and `ai_logs/`.

Stack: **Dagster** (orchestrator + UI) · **DuckDB** (local warehouse) · **Mailpit** (alert inbox) ·
Postgres (Dagster's own run storage) · Docker Compose · pytest · GitHub Actions.

---

## Run it

```bash
docker compose up --build
```

| What | Where |
|---|---|
| Dagster UI (runs, schedule, backfill, asset lineage) | http://localhost:3000 |
| Mailpit (alert emails) | http://localhost:8025 |
| Warehouse + raw files (local storage) | `./data/warehouse.duckdb`, `./data/raw/` |

**Process the three months in order (backfill).** In the Dagster UI open *Jobs → monthly_taxi_etl →
Materialize → select partitions 2024-01-01…2024-03-01 → Launch backfill*. Runs are queued one at a
time (`max_concurrent_runs: 1`, since DuckDB has one writer), so January, February and March run in order.
From the command line:

```bash
docker compose exec dagster-daemon \
  dagster job backfill -w workspace.yaml -j monthly_taxi_etl \
  --partitions 2024-01-01,2024-02-01,2024-03-01 --noprompt
```

**One month by hand.** Click a partition and choose *Materialize*, or run
`docker compose exec dagster-daemon python -m pipeline run --month 2024-02`.

**Schedule.** `daily_refresh` runs at 06:00 New York time and re-processes the latest month.
Because runs are idempotent, this is safe and picks up corrected files. It is switched on by default.

**Answers.** `docker compose exec dagster-daemon python -m pipeline answers --markdown`

**Without Docker:**
`pip install -r requirements.txt && python -m pipeline run --all && python -m pipeline answers`

### Demo: a broken file is blocked and raises an alert

```bash
docker compose exec dagster-daemon python -m pipeline break --month 2024-03 --mode bad_values
# then materialize partition 2024-03 in the UI -> silver fails, gold untouched, email in Mailpit
docker compose exec dagster-daemon python -m pipeline unbreak --month 2024-03
```

| Mode | What it breaks | Check that stops it |
|---|---|---|
| `schema` | drops `tpep_dropoff_datetime` | `bronze.schema_contract` |
| `bad_values` | 40% of distances set to −1 | `silver.quarantine_rate[2024-03]` |
| `wrong_month` | timestamps shifted one year | `bronze.pickup_in_file_month_share` |
| `truncated` | only 1,000 rows | `bronze.row_count_vs_history` |

---

## Architecture

```
 CloudFront parquet ─┐                       ┌──────────── QC ────────────┐
 zone lookup csv  ───┼─► fetch ─► data/raw/ ─┤ file, schema, month share, ├─► bronze.yellow_trips
 Open-Meteo json  ───┘   (atomic, sha256)    │ row count vs history       │   (1:1 rows + lineage)
                                             └────────────────────────────┘
                                                            │  QC: conservation, rules re-check,
                                                            ▼      unique ids, quarantine rate, weather coverage
                           silver.trips (one row per real trip)  +  silver.quarantine (row + reason)
                           silver.dim_zone · silver.weather_hourly (NY local hours)
                                                            │  QC: gold reconciles to silver (trips & revenue)
                                                            ▼
              gold.daily_zone_trips · gold.hourly_borough_weather · gold.monthly_summary · gold.qc_results
```

Each layer is built into **staging tables**, checked, and only then swapped in inside **one
transaction**. A failed critical check means that layer and everything after it is not published.
Gold keeps the last good numbers, and an alert goes out.

In Dagster these are three monthly-partitioned assets (`bronze_trips → silver_trips → gold_tables`).
All state lives in DuckDB, so a failed asset can be retried on its own.

### Partitioning, idempotency and late data

- **Silver and gold are partitioned by trip month** (the New York pickup month), not by file.
- When a file is processed, the pipeline works out which trip months it touches and rebuilds
  **only those months**, using **all** bronze rows for them. That set is the months in the new file
  plus any months the previous load of the same file touched.
- **Idempotent:** silver is a pure function of bronze. `trip_id = md5(source_file:row_number)`, every
  window function has a deterministic `ORDER BY`, and money is `DECIMAL` so sums are exact.
  Re-running a month gives byte-identical tables. This is tested, including replaying the months in reverse order.
- **Incremental:** March's file rebuilds only March. February's file carries late January trips (and a
  refund of a January trip), so it rebuilds January and February. `meta.file_state` records which months each file touched.
- **Late window:** a file for month M may carry pickups from M−1 (`PIPELINE_LATE_ARRIVAL_MONTHS`,
  default 1), but never from before the pipeline's first month.

### Quality checks

Critical checks block publishing; warnings are only logged. Every result goes to `gold.qc_results`.

| Layer | Check | Severity |
|---|---|---|
| bronze | zones lookup non-empty, LocationID unique | critical |
| bronze | file not empty · required columns present (`schema_contract`) | critical |
| bronze | ≥95% of rows have a pickup in the file's month | critical |
| bronze | row count within ±50% of the average of previous files | critical |
| bronze | rows loaded = rows in file | critical |
| bronze | optional columns present · null pickups | warning |
| silver | bronze rows = silver + quarantine (nothing lost) | critical |
| silver | every published row passes every business rule (re-check) | critical |
| silver | `trip_id` unique | critical |
| silver | quarantine rate ≤ 15% per month (warning at 8%) | critical |
| silver | weather covers ≥ 99.5% of local hours | critical |
| silver | unknown pickup zone ≤ 2% | warning |
| gold | each gold table's trips and revenue reconcile with silver | critical |
| gold | no zone-day with revenue ≤ 0 | critical |
| gold | every day has trips · hours without weather | warning |

Thresholds are environment variables (`PIPELINE_*`, see `pipeline/config.py`). They were calibrated
against the real files with the DuckDB MCP; see `AI_JOURNAL.md`.

### Alerts

A failed stage, for any reason, sends one alert: an email to Mailpit and/or a JSON POST to
`ALERT_WEBHOOK_URL`. The alert says:

```
WHAT:  1 critical QC check(s) failed: silver.quarantine_rate[2024-03]
WHERE: layer=silver partition=2024-03 run_id=…
ROWS AFFECTED: 1432101
EFFECT: this layer and everything after it was NOT published. Gold still holds the last good numbers.
- silver.quarantine_rate[2024-03]: observed=0.4012 threshold=<= 0.15 rows_affected=1432101
```

A Dagster run-failure sensor covers runs that die outside a step (a crash or a launch error).

---

## Assumptions

1. **Valid trip** = the assignment's rules, applied in this order (the first one that fails is the reason):
   dropoff after pickup · duration ≤ 6 h · 0 < distance ≤ 100 mi · `total_amount > 0` · `fare_amount ≥ 0`.
   Rules are applied to values rounded to cents/hundredths, the same values that get published.
2. **Duplicates:** rows identical in every source column are one trip. The copy with the lowest
   `(source_file, row)` is kept; the rest are quarantined as `duplicate`.
3. **Refunds:** a negative record reverses a positive one when vendor, pickup and dropoff time, pickup
   and dropoff zone match and `total_amount` is equal and opposite. Pairs are matched one-to-one, across
   files. Both sides are quarantined (`refunded_original`, `refund_reversal`). A negative record with no
   match fails `total_amount > 0` (`non_positive_total_amount`).
4. **Month of a trip** = month of its New York pickup time. Pickups before the pipeline's first month
   (January 2024; e.g. 2002, 2009, 31 Dec 2023) or after the file's month are quarantined with
   `pickup_before_window` / `pickup_after_file_month`.
5. **Weather:** Open-Meteo is requested in GMT and converted to New York time. Its `precipitation` at T
   is the total for the **preceding** hour, so the local hour [H, H+1) uses the reading stamped H+1;
   temperature uses the reading at H. Rainy hour = ≥ 1 mm, dry hour = exactly 0 mm; hours in between
   (`light`) are in neither group.
6. **DST:** 02:00–03:00 on 10 March 2024 does not exist in New York. Any trip stamped in it is kept,
   appears in the hourly grid, and has no weather (`unknown`).
7. **Tip %** = Σ tips ÷ Σ fares over the group (a ratio of sums, not an average of per-trip ratios).
   It includes cash trips, whose tips TLC records as 0, so it understates tipping. A card-only figure
   (`payment_type = 1`) can be computed from `silver.trips`.
8. **Zones:** IDs 264/265 (Unknown / Outside of NYC) are kept as valid trips. They are rule-valid, and
   they appear under borough `Unknown`/`N/A`.
9. **Hourly averages** (Q5) count every hour in the period, including hours with zero trips (the
   gold grid is zero-filled).
10. Q6 counts rows from the January file that are in quarantine **after all three months are
    loaded**. A refund arriving in February can move a January row into quarantine.

---

## Answers

> Fill in from `python -m pipeline answers --markdown` after running all three months.

1. **Valid trips and revenue per month:** _TBD_
2. **Top 5 pickup zones, February 2024:** _TBD_
3. **23 March 2024, 15:00–16:00 NY:** _TBD_ trips started; _TBD_ mm of rain
4. **Tip %, March 2024:** Manhattan _TBD_, Queens _TBD_, Brooklyn _TBD_
5. **Avg valid trips per hour:** rainy (≥ 1 mm) _TBD_ vs dry (0 mm) _TBD_
6. **January file quarantined:** _TBD_ rows; by reason: _TBD_

---

## Tests and CI

`pytest` runs fully offline on synthetic TLC-shaped files (`tests/conftest.py`) that contain one row
for each rule failure, a duplicate, a same-file refund, a cross-file refund, a late trip, out-of-window
pickups and a trip in the DST gap.

| File | Proves |
|---|---|
| `test_cleaning.py` | each bad row gets the right reason; silver satisfies every rule; late trips and cross-file refunds update January |
| `test_timeutil_weather.py` | UTC→NY conversion, DST calendar, precipitation shifted by one hour |
| `test_gold.py` | local-hour rain/trip matching, zero-filled grid, tip % as ratio of sums, revenue = total_amount |
| `test_idempotency_incremental.py` | re-runs are identical; order doesn't matter; a new month leaves old months alone |
| `test_qc_gate_and_alerts.py` | a broken file blocks gold, sends an alert with what/where/rows, and recovers cleanly |
| `test_dagster_defs.py` | Dagster definitions load with job, schedule, sensor and three partitions |

CI (`.github/workflows/ci.yml`) runs the tests, validates the Dagster definitions, checks the compose file and builds the image.

## Layout

```
pipeline/   config · fetch · bronze · silver · gold · rules · qc · alerts · weather · runner · cli · dagster_defs
tests/      offline pytest suite
docker/     dagster.yaml (instance config)
.mcp.json   MCP servers used while building (DuckDB, Fetch)
CLAUDE.md   agent project memory   ·   AI_JOURNAL.md   ·   ai_logs/   ·   docs/PLAYBOOK.md
```
