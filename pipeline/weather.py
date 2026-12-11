"""Hourly weather: Open-Meteo (UTC) -> New York local pickup hours.

Two alignment details that are easy to get wrong:
1. Open-Meteo timestamps are GMT; trip timestamps are New York wall-clock time.
2. Open-Meteo `precipitation` at time T is the sum over the *preceding* hour [T-1h, T),
   while `temperature_2m` is instantaneous at T. So the local hour [H, H+1h) gets the
   precipitation stamped H+1h and the temperature stamped H.
"""
from __future__ import annotations

import logging
from datetime import datetime, timedelta
from decimal import Decimal

import duckdb

from . import fetch
from .config import Settings
from .timeutil import add_months, ny_local_hours, parse_month, utc_to_ny_naive

log = logging.getLogger(__name__)


def parse_payload(payload: dict) -> list[tuple[datetime, float | None, float | None]]:
    hourly = payload["hourly"]
    times = [datetime.fromisoformat(t) for t in hourly["time"]]
    return list(zip(times, hourly["precipitation"], hourly["temperature_2m"]))


def align_to_local_hours(rows: list[tuple[datetime, float | None, float | None]]):
    """UTC rows (time, precip_preceding_hour, temp_at_time) ->
    sorted [(hour_start_local, precipitation_mm, temperature_c)]."""
    by_time = {t: (p, temp) for t, p, temp in rows}
    acc: dict[datetime, list] = {}
    for t, (_, temp) in sorted(by_time.items()):
        nxt = by_time.get(t + timedelta(hours=1))
        if nxt is None:
            continue  # no reading covering [t, t+1h)
        precip = nxt[0]
        local = utc_to_ny_naive(t)
        slot = acc.setdefault(local, [None, []])  # fall-back hour can repeat: sum rain, avg temp
        if precip is not None:
            slot[0] = (slot[0] or 0.0) + precip
        if temp is not None:
            slot[1].append(temp)
    out = []
    for local, (precip, temps) in sorted(acc.items()):
        p = None if precip is None else Decimal(str(round(precip, 2)))
        tc = Decimal(str(round(sum(temps) / len(temps), 2))) if temps else None
        out.append((local, p, tc))
    return out


def load_bronze(con: duckdb.DuckDBPyConnection, payload: dict, source_file: str) -> int:
    rows = parse_payload(payload)
    if not rows:
        return 0
    lo, hi = min(r[0] for r in rows), max(r[0] for r in rows)
    con.execute("DELETE FROM bronze.weather_hourly WHERE time_utc BETWEEN ? AND ?", [lo, hi])
    con.executemany("INSERT INTO bronze.weather_hourly VALUES (?, ?, ?, ?)",
                    [(t, p, temp, source_file) for t, p, temp in rows])
    return len(rows)


def rebuild_silver(con: duckdb.DuckDBPyConnection) -> int:
    rows = con.execute(
        "SELECT time_utc, precipitation_mm, temperature_c FROM bronze.weather_hourly").fetchall()
    aligned = align_to_local_hours(rows)
    con.execute("DELETE FROM silver.weather_hourly")
    if aligned:
        con.executemany("INSERT INTO silver.weather_hourly VALUES (?, ?, ?)", aligned)
    return len(aligned)


def missing_hours(con: duckdb.DuckDBPyConnection, month: str) -> int:
    hours = ny_local_hours(parse_month(month))
    have = {r[0] for r in con.execute(
        "SELECT hour_start_local FROM silver.weather_hourly WHERE date_trunc('month', hour_start_local) = ?",
        [parse_month(month)]).fetchall()}
    return sum(1 for h in hours if h not in have)


def ensure_weather(con: duckdb.DuckDBPyConnection, settings: Settings, months: list[str]) -> None:
    """Fetch weather for any month that is not fully covered yet. The request spans one
    extra UTC day on each side so local month edges and the +1h precipitation shift
    are covered."""
    changed = False
    for month in months:
        if missing_hours(con, month) == 0:
            continue
        m = parse_month(month)
        start = (m - timedelta(days=1)).isoformat()
        end = (add_months(m, 1)).isoformat()  # first day of next month (inclusive)
        log.info("fetching weather %s..%s", start, end)
        payload = fetch.fetch_weather_json(settings, start, end)
        load_bronze(con, payload, f"open_meteo_{start}_{end}.json")
        changed = True
    if changed:
        rebuild_silver(con)
