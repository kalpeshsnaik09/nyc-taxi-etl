"""DuckDB warehouse: connection and DDL.

Layers live in schemas: bronze (raw rows + lineage), silver (clean trips, quarantine,
dimensions, weather), gold (business tables + QC log), meta (file registry, run state).
No PRIMARY KEY constraints: tables are rewritten with DELETE + INSERT inside one
transaction, which DuckDB's eager unique-constraint check rejects for repeated keys.
Uniqueness is enforced by QC checks instead.
Money and distance are DECIMAL so sums are exact and re-runs give identical numbers
(DOUBLE sums can differ in the last bits depending on thread scheduling)."""
from __future__ import annotations

from contextlib import contextmanager

import duckdb

from .config import Settings

# Canonical bronze column -> (accepted source names, lower-cased; type; required)
TRIP_COLUMNS: list[tuple[str, tuple[str, ...], str, bool]] = [
    ("vendor_id", ("vendorid",), "INTEGER", True),
    ("tpep_pickup_datetime", ("tpep_pickup_datetime",), "TIMESTAMP", True),
    ("tpep_dropoff_datetime", ("tpep_dropoff_datetime",), "TIMESTAMP", True),
    ("passenger_count", ("passenger_count",), "DOUBLE", False),
    ("trip_distance", ("trip_distance",), "DOUBLE", True),
    ("ratecode_id", ("ratecodeid",), "DOUBLE", False),
    ("store_and_fwd_flag", ("store_and_fwd_flag",), "VARCHAR", False),
    ("pu_location_id", ("pulocationid",), "INTEGER", True),
    ("do_location_id", ("dolocationid",), "INTEGER", True),
    ("payment_type", ("payment_type",), "BIGINT", False),
    ("fare_amount", ("fare_amount",), "DOUBLE", True),
    ("extra", ("extra",), "DOUBLE", False),
    ("mta_tax", ("mta_tax",), "DOUBLE", False),
    ("tip_amount", ("tip_amount",), "DOUBLE", True),
    ("tolls_amount", ("tolls_amount",), "DOUBLE", False),
    ("improvement_surcharge", ("improvement_surcharge",), "DOUBLE", False),
    ("total_amount", ("total_amount",), "DOUBLE", True),
    ("congestion_surcharge", ("congestion_surcharge",), "DOUBLE", False),
    ("airport_fee", ("airport_fee",), "DOUBLE", False),  # 'Airport_fee' in 2024 files
]

_trip_cols_ddl = ",\n    ".join(f"{c} {t}" for c, _, t, _ in TRIP_COLUMNS)

DDL = f"""
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS meta;

CREATE TABLE IF NOT EXISTS bronze.yellow_trips (
    {_trip_cols_ddl},
    _source_file VARCHAR NOT NULL,
    _source_row BIGINT NOT NULL,
    _file_month DATE NOT NULL,
    _file_sha256 VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS bronze.weather_hourly (
    time_utc TIMESTAMP NOT NULL,
    precipitation_mm DOUBLE,
    temperature_c DOUBLE,
    _source_file VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS bronze.taxi_zones (
    location_id INTEGER, borough VARCHAR, zone VARCHAR, service_zone VARCHAR,
    _source_file VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS silver.dim_zone (
    location_id INTEGER NOT NULL, borough VARCHAR NOT NULL, zone VARCHAR NOT NULL,
    service_zone VARCHAR
);

-- One row per New York local wall-clock hour [hour_start_local, +1h).
CREATE TABLE IF NOT EXISTS silver.weather_hourly (
    hour_start_local TIMESTAMP NOT NULL,
    precipitation_mm DECIMAL(6, 2),
    temperature_c DECIMAL(5, 2)
);

CREATE TABLE IF NOT EXISTS silver.trips (
    trip_id VARCHAR NOT NULL,
    trip_month DATE NOT NULL,
    pickup_date DATE NOT NULL,
    pickup_hour TIMESTAMP NOT NULL,
    tpep_pickup_datetime TIMESTAMP NOT NULL,
    tpep_dropoff_datetime TIMESTAMP NOT NULL,
    duration_min DECIMAL(8, 2) NOT NULL,
    vendor_id INTEGER,
    passenger_count INTEGER,
    trip_distance DECIMAL(10, 2) NOT NULL,
    ratecode_id INTEGER,
    store_and_fwd_flag VARCHAR,
    pu_location_id INTEGER,
    do_location_id INTEGER,
    pu_borough VARCHAR NOT NULL,
    pu_zone VARCHAR NOT NULL,
    payment_type INTEGER,
    fare_amount DECIMAL(12, 2) NOT NULL,
    extra DECIMAL(12, 2),
    mta_tax DECIMAL(12, 2),
    tip_amount DECIMAL(12, 2) NOT NULL,
    tolls_amount DECIMAL(12, 2),
    improvement_surcharge DECIMAL(12, 2),
    total_amount DECIMAL(12, 2) NOT NULL,
    congestion_surcharge DECIMAL(12, 2),
    airport_fee DECIMAL(12, 2),
    _source_file VARCHAR NOT NULL,
    _source_row BIGINT NOT NULL
);

-- Rows that are not real trips, with the reason. trip_month is NULL for rows that
-- could not be assigned to a month partition (missing/out-of-window pickup); those
-- are owned by their source file instead.
CREATE TABLE IF NOT EXISTS silver.quarantine (
    {_trip_cols_ddl},
    _source_file VARCHAR NOT NULL,
    _source_row BIGINT NOT NULL,
    trip_month DATE,
    reason VARCHAR NOT NULL
);

CREATE TABLE IF NOT EXISTS gold.daily_zone_trips (
    trip_month DATE NOT NULL,
    pickup_date DATE NOT NULL,
    pu_location_id INTEGER,
    pu_borough VARCHAR NOT NULL,
    pu_zone VARCHAR NOT NULL,
    trips BIGINT NOT NULL,
    revenue DECIMAL(18, 2) NOT NULL,
    fare_sum DECIMAL(18, 2) NOT NULL,
    tip_sum DECIMAL(18, 2) NOT NULL,
    distance_sum DECIMAL(18, 2) NOT NULL
);

-- Full grid: every local hour of the month x every borough, zero-filled.
CREATE TABLE IF NOT EXISTS gold.hourly_borough_weather (
    trip_month DATE NOT NULL,
    pickup_hour TIMESTAMP NOT NULL,
    pu_borough VARCHAR NOT NULL,
    trips BIGINT NOT NULL,
    revenue DECIMAL(18, 2) NOT NULL,
    fare_sum DECIMAL(18, 2) NOT NULL,
    tip_sum DECIMAL(18, 2) NOT NULL,
    precipitation_mm DECIMAL(6, 2),
    temperature_c DECIMAL(5, 2),
    weather_condition VARCHAR NOT NULL  -- rain (>=1mm) | light (0-1mm) | dry (0mm) | unknown
);

CREATE TABLE IF NOT EXISTS gold.monthly_summary (
    trip_month DATE NOT NULL,
    trips BIGINT NOT NULL,
    revenue DECIMAL(18, 2) NOT NULL,
    fare_sum DECIMAL(18, 2) NOT NULL,
    tip_sum DECIMAL(18, 2) NOT NULL,
    tip_pct DECIMAL(8, 2)
);

-- Append-only log of every check of every run (pass, warn and fail).
CREATE TABLE IF NOT EXISTS gold.qc_results (
    run_id VARCHAR NOT NULL,
    checked_at TIMESTAMP NOT NULL,
    partition_key VARCHAR NOT NULL,
    layer VARCHAR NOT NULL,
    check_name VARCHAR NOT NULL,
    severity VARCHAR NOT NULL,
    status VARCHAR NOT NULL,
    observed VARCHAR,
    threshold VARCHAR,
    rows_affected BIGINT,
    details VARCHAR
);

CREATE TABLE IF NOT EXISTS meta.file_registry (
    source_file VARCHAR NOT NULL,
    source_uri VARCHAR,
    sha256 VARCHAR,
    row_count BIGINT,
    loaded_at TIMESTAMP
);

-- Which trip months a file's last load touched (written by bronze, read by silver/gold
-- so each Dagster asset can be retried on its own).
CREATE TABLE IF NOT EXISTS meta.file_state (
    source_file VARCHAR NOT NULL,
    affected_months VARCHAR NOT NULL  -- comma-separated YYYY-MM
);

CREATE OR REPLACE VIEW gold.quarantine_by_file AS
SELECT _source_file, reason, count(*) AS row_count
FROM silver.quarantine GROUP BY ALL;
"""


def connect(settings: Settings, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(settings.db_path), read_only=read_only)
    con.execute(f"SET memory_limit='{settings.duckdb_memory_limit}'")
    if not read_only:
        con.execute(DDL)
    return con


@contextmanager
def connection(settings: Settings, read_only: bool = False):
    con = connect(settings, read_only=read_only)
    try:
        yield con
    finally:
        con.close()


@contextmanager
def transaction(con: duckdb.DuckDBPyConnection):
    con.execute("BEGIN TRANSACTION")
    try:
        yield con
    except BaseException:
        con.execute("ROLLBACK")
        raise
    else:
        con.execute("COMMIT")
