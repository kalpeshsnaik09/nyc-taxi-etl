# Playbook: building and checking this repo with Claude Code + MCP

A working guide for you, the candidate. It is not part of the graded docs, so delete it before
submitting or keep it as `docs/`. Run every step yourself in Claude Code so the exports in
`ai_logs/` are real.

## 0. Setup (≈10 min)
```bash
pip install uv          # uvx runs the MCP servers
claude                  # from the repo root; .mcp.json is picked up (approve the servers)
/mcp                    # confirm duckdb, duckdb-warehouse and fetch are connected
```
Export each session when you finish it (`/export`, or copy from `~/.claude/projects/…`) into
`ai_logs/NN-topic.md`. Don't edit the exports.

## 1. Profile the raw data via MCP *before* trusting the code
Ask Claude to run these through the `duckdb` MCP. Then run one or two yourself to spot-check.

```sql
INSTALL httpfs; LOAD httpfs;
CREATE VIEW jan AS SELECT * FROM read_parquet(
  'https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet');
DESCRIBE jan;                                    -- column names/types (Airport_fee casing!)
SELECT count(*) FROM jan;
SELECT date_trunc('month', tpep_pickup_datetime) m, count(*) FROM jan GROUP BY 1 ORDER BY 1;
SELECT count(*) FILTER (WHERE tpep_dropoff_datetime <= tpep_pickup_datetime) bad_order,
       count(*) FILTER (WHERE tpep_dropoff_datetime - tpep_pickup_datetime > INTERVAL 6 HOUR) too_long,
       count(*) FILTER (WHERE trip_distance <= 0) zero_dist,
       count(*) FILTER (WHERE trip_distance > 100) far,
       count(*) FILTER (WHERE total_amount <= 0) nonpos_total,
       count(*) FILTER (WHERE fare_amount < 0) neg_fare
FROM jan;
-- what do refunds look like?
SELECT payment_type, count(*) FROM jan WHERE total_amount < 0 GROUP BY 1;
SELECT n.* , p.total_amount AS orig_total FROM jan n JOIN jan p
  ON n.VendorID = p.VendorID AND n.tpep_pickup_datetime = p.tpep_pickup_datetime
 AND n.tpep_dropoff_datetime = p.tpep_dropoff_datetime AND n.PULocationID = p.PULocationID
 AND n.total_amount = -p.total_amount
WHERE n.total_amount < 0 LIMIT 20;
-- exact duplicates?
SELECT count(*) - count(DISTINCT COLUMNS(*)) FROM jan;   -- or GROUP BY ALL HAVING count(*) > 1
```
Then ask it to set the QC thresholds in `config.py` from what it measured (quarantine rate, row
counts) and to write down what it found in `CLAUDE.md → Data gotchas`. **Check its numbers against
your own query.** This is the easiest place to catch the agent being wrong.

Use the `fetch` MCP for the TLC data dictionary (payment_type codes, what negative records mean)
and the Open-Meteo docs (is precipitation for the preceding hour? what timezone by default?).

## 2. Get the tests green
```bash
pip install -r requirements.txt -r requirements-dev.txt
pytest -q
```
The code was written without DuckDB available, so expect a few fixes on the first run. Have Claude
fix them, but read every diff. Don't let it "fix" a failing test by weakening the assertion; ask
it to explain why the expectation is wrong first.

## 3. Run for real and sanity-check
```bash
python -m pipeline run --all && python -m pipeline answers
```
Reconcile through `duckdb-warehouse` (stop Dagster first: DuckDB allows one writer, and readers can't attach while it holds the file):
```sql
SELECT _source_file, count(*) FROM bronze.yellow_trips GROUP BY 1;
SELECT (SELECT count(*) FROM silver.trips) + (SELECT count(*) FROM silver.quarantine) AS out,
       (SELECT count(*) FROM bronze.yellow_trips) AS bronze_in;      -- must be equal
SELECT * FROM gold.qc_results WHERE status <> 'pass' ORDER BY checked_at DESC;
```
Plausibility: about 2.9M / 3.0M / 3.5M raw rows; most quarantine should be distance 0 and
negative totals; revenue per trip around $25–30. If a number looks off, ask the agent to *prove* it
with a query before changing code.

## 4. Things worth trying to catch the AI on (record what really happens in AI_JOURNAL §4)
- Matching weather by UTC hour instead of NY local hour.
- Using the precipitation stamped at H instead of H+1 (Open-Meteo's preceding-hour sum).
- Tip % as an average of per-trip ratios (divide-by-zero, skewed) instead of Σtips/Σfares.
- Counting the refunded original as a valid trip, or matching refunds only within one file.
- Summing DOUBLE money, so a re-run differs in the last decimal and the idempotency test is flaky.
- Q5 averaged only over hours that had trips (zero-trip hours dropped).
- Generating a "fixed" test that asserts whatever the code currently outputs.

## 5. Recording (≤10 min)
1. `docker compose up --build` → Dagster UI and Mailpit open.
2. Backfill Jan–Mar; show the runs going one by one, then `gold.monthly_summary`.
3. Re-run February; show the numbers are identical (run `answers` before and after).
4. `python -m pipeline break --month 2024-03 --mode bad_values` → materialize March → red run,
   gold unchanged, email in Mailpit with what/where/rows. Then `unbreak` and re-run.
5. Claude Code: ask a profiling question through the DuckDB MCP and verify one answer by hand.
