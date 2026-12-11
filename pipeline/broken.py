"""Demo helper: write a deliberately broken copy of a month's file to data/inject/, where
the fetch step picks it up instead of downloading. Used to show a bad file being
blocked before gold and the alert firing."""
from __future__ import annotations

import duckdb

from . import fetch
from .config import Settings

MODES = {
    # drops a required column -> bronze.schema_contract fails
    "schema": "SELECT * EXCLUDE (tpep_dropoff_datetime) FROM src",
    # 40% of distances become negative -> silver.quarantine_rate fails
    "bad_values": "SELECT * EXCLUDE (file_row_number) REPLACE ("
                  "CASE WHEN file_row_number % 5 < 2 THEN -1.0 ELSE trip_distance END AS trip_distance) FROM src",
    # timestamps shifted a year -> bronze.pickup_in_file_month_share fails
    "wrong_month": "SELECT * REPLACE (tpep_pickup_datetime + INTERVAL 1 YEAR AS tpep_pickup_datetime, "
                   "tpep_dropoff_datetime + INTERVAL 1 YEAR AS tpep_dropoff_datetime) FROM src",
    # only 1,000 rows -> bronze.row_count_vs_history fails
    "truncated": "SELECT * FROM src LIMIT 1000",
}


def make_broken(settings: Settings, month: str, mode: str) -> str:
    if mode not in MODES:
        raise ValueError(f"mode must be one of {sorted(MODES)}")
    name = fetch.trip_file_name(month)
    original = settings.raw_dir / "pristine" / name  # never the landed copy, which may be broken
    if not original.exists():
        fetch.download(settings.trip_url_template.format(month=month), original)
    settings.inject_dir.mkdir(parents=True, exist_ok=True)
    out = settings.inject_dir / name
    con = duckdb.connect()
    path = str(original).replace("'", "''")
    con.execute(f"CREATE VIEW src AS SELECT * FROM read_parquet('{path}', file_row_number = true)")
    query = MODES[mode] if mode == "bad_values" else MODES[mode].replace("FROM src", "FROM (SELECT * EXCLUDE (file_row_number) FROM src)")
    con.execute(f"COPY ({query}) TO '{str(out).replace(chr(39), chr(39) * 2)}' (FORMAT parquet)")
    con.close()
    return str(out)


def clear(settings: Settings, month: str) -> bool:
    path = settings.inject_dir / fetch.trip_file_name(month)
    if path.exists():
        path.unlink()
        return True
    return False
