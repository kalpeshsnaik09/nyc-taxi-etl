"""Bronze: raw files land byte-for-byte in data/raw/, and their rows are copied 1:1 into
bronze.yellow_trips with lineage columns (source file, row number, checksum). Column
names are normalised (e.g. 'Airport_fee' vs 'airport_fee'); values are not cleaned."""
from __future__ import annotations

import logging
from datetime import datetime, timezone

import duckdb

from . import fetch, qc
from .config import Settings
from .db import TRIP_COLUMNS, transaction
from .rules import in_window_sql
from .timeutil import month_str, parse_month

log = logging.getLogger(__name__)
LAYER = "bronze"


def sql_str(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def source_columns(con: duckdb.DuckDBPyConnection, path) -> dict[str, str]:
    """lower-cased column name -> actual column name in the parquet file."""
    rows = con.execute(f"DESCRIBE SELECT * FROM read_parquet({sql_str(path)})").fetchall()
    return {r[0].lower(): r[0] for r in rows}


def select_list(cols: dict[str, str]) -> tuple[str, list[str], list[str]]:
    """SQL select list mapping the file's columns onto canonical bronze columns."""
    parts, missing_required, missing_optional = [], [], []
    for canonical, aliases, typ, required in TRIP_COLUMNS:
        actual = next((cols[a] for a in aliases if a in cols), None)
        if actual is None:
            (missing_required if required else missing_optional).append(canonical)
            parts.append(f"CAST(NULL AS {typ}) AS {canonical}")
        else:
            parts.append(f'CAST("{actual}" AS {typ}) AS {canonical}')
    return ",\n    ".join(parts), missing_required, missing_optional


def load_zones(con: duckdb.DuckDBPyConnection, settings: Settings, run_id: str, partition: str):
    landed = fetch.land_zones(settings)
    src = f"read_csv({sql_str(landed.path)}, header=true, all_varchar=true)"
    total, distinct_ids, bad_ids = con.execute(f"""
        SELECT count(*), count(DISTINCT "LocationID"),
               count(*) FILTER (WHERE TRY_CAST("LocationID" AS INTEGER) IS NULL)
        FROM {src}""").fetchone()
    results = [
        qc.check("zones_not_empty", LAYER, partition, qc.CRITICAL, total > 0, total, "> 0", 0),
        qc.check("zones_location_id_unique_and_int", LAYER, partition, qc.CRITICAL,
                 distinct_ids == total and bad_ids == 0, f"{distinct_ids}/{total} unique, {bad_ids} non-int",
                 "all unique ints", (total - distinct_ids) + bad_ids),
    ]
    qc.record_and_enforce(con, run_id, results)
    with transaction(con):
        con.execute("DELETE FROM bronze.taxi_zones")
        con.execute(f"""
            INSERT INTO bronze.taxi_zones
            SELECT CAST("LocationID" AS INTEGER), "Borough", "Zone", service_zone, {sql_str(landed.source_file)}
            FROM {src}""")
        con.execute("DELETE FROM silver.dim_zone")
        con.execute("""
            INSERT INTO silver.dim_zone
            SELECT location_id, coalesce(nullif(trim(borough), ''), 'Unknown'),
                   coalesce(nullif(trim(zone), ''), 'Unknown'), service_zone
            FROM bronze.taxi_zones""")


def months_owned_by_file(con: duckdb.DuckDBPyConnection, source_file: str) -> set[str]:
    rows = con.execute("""
        SELECT DISTINCT trip_month FROM silver.trips WHERE _source_file = ?
        UNION
        SELECT DISTINCT trip_month FROM silver.quarantine WHERE _source_file = ? AND trip_month IS NOT NULL
    """, [source_file, source_file]).fetchall()
    return {month_str(r[0]) for r in rows}


def months_in_bronze(con, settings: Settings, source_file: str) -> set[str]:
    rows = con.execute(f"""
        SELECT DISTINCT CAST(date_trunc('month', tpep_pickup_datetime) AS DATE)
        FROM bronze.yellow_trips WHERE _source_file = ? AND {in_window_sql(settings)}
    """, [source_file]).fetchall()
    return {month_str(r[0]) for r in rows}


def precheck(con, settings: Settings, landed: fetch.LandedFile, month: str) -> tuple[list, str, int]:
    partition = month
    cols = source_columns(con, landed.path)
    select_sql, missing_req, missing_opt = select_list(cols)
    file_rows = con.execute(f"SELECT count(*) FROM read_parquet({sql_str(landed.path)})").fetchone()[0]

    results = [
        qc.check("file_not_empty", LAYER, partition, qc.CRITICAL, file_rows > 0, file_rows, "> 0", 0,
                 f"file={landed.source_file}"),
        qc.check("schema_contract", LAYER, partition, qc.CRITICAL, not missing_req,
                 ",".join(missing_req) or "all required present", "no missing required columns",
                 file_rows if missing_req else 0, f"file={landed.source_file}"),
        qc.check("optional_columns_present", LAYER, partition, qc.WARNING, not missing_opt,
                 ",".join(missing_opt) or "all present", "none missing", 0),
    ]
    if missing_req or file_rows == 0:
        return results, select_sql, file_rows

    file_month = parse_month(month)
    in_month, null_pickup = con.execute(f"""
        SELECT count(*) FILTER (WHERE date_trunc('month', p) = CAST(? AS TIMESTAMP)),
               count(*) FILTER (WHERE p IS NULL)
        FROM (SELECT CAST("{cols['tpep_pickup_datetime']}" AS TIMESTAMP) AS p
              FROM read_parquet({sql_str(landed.path)}))""", [file_month]).fetchone()
    share = in_month / file_rows
    results.append(qc.check(
        "pickup_in_file_month_share", LAYER, partition, qc.CRITICAL, share >= settings.min_in_month_share,
        f"{share:.4f}", f">= {settings.min_in_month_share}", file_rows - in_month,
        "share of rows whose pickup falls in the file's month (guards against a wrong/renamed file)"))
    results.append(qc.check("null_pickup_rows", LAYER, partition, qc.WARNING, null_pickup == 0,
                            null_pickup, "0", null_pickup))

    hist = con.execute("SELECT avg(row_count), count(*) FROM meta.file_registry WHERE source_file <> ?",
                       [landed.source_file]).fetchone()
    if hist[1]:
        ratio = file_rows / hist[0]
        ok = abs(ratio - 1) <= settings.row_count_tolerance
        results.append(qc.check(
            "row_count_vs_history", LAYER, partition, qc.CRITICAL, ok, f"{file_rows} rows (x{ratio:.2f} of avg)",
            f"within ±{settings.row_count_tolerance:.0%} of {hist[0]:.0f}",
            abs(file_rows - int(hist[0])) if not ok else 0))
    else:
        results.append(qc.check("row_count_vs_history", LAYER, partition, qc.WARNING, True,
                                file_rows, "no history yet", 0))
    return results, select_sql, file_rows


def stage_bronze(con: duckdb.DuckDBPyConnection, settings: Settings, run_id: str, month: str) -> dict:
    load_zones(con, settings, run_id, month)
    landed = fetch.land_trip_file(settings, month)
    pre, select_sql, file_rows = precheck(con, settings, landed, month)
    qc.record_and_enforce(con, run_id, pre)

    old_months = months_owned_by_file(con, landed.source_file)
    try:
        with transaction(con):
            con.execute("DELETE FROM bronze.yellow_trips WHERE _source_file = ?", [landed.source_file])
            con.execute(f"""
                INSERT INTO bronze.yellow_trips
                SELECT {select_sql},
                       {sql_str(landed.source_file)} AS _source_file,
                       file_row_number AS _source_row,
                       DATE '{parse_month(month).isoformat()}' AS _file_month,
                       {sql_str(landed.sha256)} AS _file_sha256
                FROM read_parquet({sql_str(landed.path)}, file_row_number = true)""")
            loaded = con.execute("SELECT count(*) FROM bronze.yellow_trips WHERE _source_file = ?",
                                 [landed.source_file]).fetchone()[0]
            post = [qc.check("loaded_rows_match_file", LAYER, month, qc.CRITICAL, loaded == file_rows,
                             loaded, file_rows, abs(loaded - file_rows))]
            qc.enforce(post)
            new_months = months_in_bronze(con, settings, landed.source_file)
            affected = sorted(old_months | new_months)
            con.execute("DELETE FROM meta.file_state WHERE source_file = ?", [landed.source_file])
            con.execute("INSERT INTO meta.file_state VALUES (?, ?)", [landed.source_file, ",".join(affected)])
            con.execute("DELETE FROM meta.file_registry WHERE source_file = ?", [landed.source_file])
            con.execute("INSERT INTO meta.file_registry VALUES (?, ?, ?, ?, ?)",
                        [landed.source_file, landed.source_uri, landed.sha256, file_rows,
                         datetime.now(timezone.utc).replace(tzinfo=None)])
    except qc.QCFailure as e:
        qc.record(con, run_id, e.failures)
        raise
    qc.record(con, run_id, post)
    log.info("bronze %s: %d rows, affected months %s", landed.source_file, loaded, affected)
    return {"source_file": landed.source_file, "rows": loaded, "sha256": landed.sha256,
            "affected_months": affected}
