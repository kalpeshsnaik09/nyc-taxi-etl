"""Month arithmetic and New York local-time helpers (pure functions, unit tested)."""
from __future__ import annotations

import re
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from .config import NY_TZ

NY = ZoneInfo(NY_TZ)
_MONTH_RE = re.compile(r"(\d{4})-(\d{2})")


def parse_month(value: str) -> date:
    """'2024-01', '2024-01-01' or 'yellow_tripdata_2024-01.parquet' -> date(2024, 1, 1)."""
    m = _MONTH_RE.search(value)
    if not m:
        raise ValueError(f"no YYYY-MM month in {value!r}")
    return date(int(m.group(1)), int(m.group(2)), 1)


def month_str(d: date) -> str:
    return f"{d.year:04d}-{d.month:02d}"


def add_months(d: date, n: int) -> date:
    idx = d.year * 12 + (d.month - 1) + n
    return date(idx // 12, idx % 12 + 1, 1)


def month_range(first: str, last: str) -> list[str]:
    cur, end, out = parse_month(first), parse_month(last), []
    while cur <= end:
        out.append(month_str(cur))
        cur = add_months(cur, 1)
    return out


def utc_to_ny_naive(ts_utc: datetime) -> datetime:
    """Naive UTC datetime -> naive New York wall-clock datetime."""
    return ts_utc.replace(tzinfo=timezone.utc).astimezone(NY).replace(tzinfo=None)


def ny_local_hours(month: date) -> list[datetime]:
    """Every wall-clock hour that actually exists in New York during `month`.

    Built by walking UTC hours, so the spring-forward gap (02:00 on DST day) is
    skipped and the fall-back repeat (01:00) appears once."""
    start_local = datetime(month.year, month.month, 1, tzinfo=NY)
    nxt = add_months(month, 1)
    end_local = datetime(nxt.year, nxt.month, 1, tzinfo=NY)
    cur = start_local.astimezone(timezone.utc)
    end = end_local.astimezone(timezone.utc)
    seen: dict[datetime, None] = {}
    while cur < end:
        seen[cur.astimezone(NY).replace(tzinfo=None)] = None
        cur += timedelta(hours=1)
    return list(seen)
