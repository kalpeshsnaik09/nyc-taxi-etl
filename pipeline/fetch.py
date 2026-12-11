"""Downloads. The pipeline fetches its own data (no agent involved). Files land in
data/raw/ byte-for-byte as received (bronze landing zone), written atomically."""
from __future__ import annotations

import hashlib
import json
import logging
import os
import shutil
import time
import urllib.request
from dataclasses import dataclass
from pathlib import Path

from .config import Settings

log = logging.getLogger(__name__)


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def download(url: str, dest: Path, timeout: int = 300, retries: int = 3) -> Path:
    """Fetch url (http(s) or file://) to dest atomically, with retries."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    last_err: Exception | None = None
    for attempt in range(1, retries + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "nyc-taxi-etl/1.0"})
            with urllib.request.urlopen(req, timeout=timeout) as resp, open(tmp, "wb") as out:
                shutil.copyfileobj(resp, out, length=1 << 20)
            os.replace(tmp, dest)
            return dest
        except Exception as e:  # noqa: BLE001 - retried, then re-raised
            last_err = e
            log.warning("download %s failed (attempt %d/%d): %s", url, attempt, retries, e)
            time.sleep(min(2 ** attempt, 30))
    tmp.unlink(missing_ok=True)
    raise RuntimeError(f"download failed after {retries} attempts: {url}: {last_err}")


@dataclass(frozen=True)
class LandedFile:
    source_file: str  # logical name, e.g. yellow_tripdata_2024-01.parquet
    path: Path
    source_uri: str
    sha256: str


def trip_file_name(month: str) -> str:
    return f"yellow_tripdata_{month}.parquet"


def land_trip_file(settings: Settings, month: str) -> LandedFile:
    name = trip_file_name(month)
    dest = settings.raw_dir / "trips" / name
    injected = settings.inject_dir / name
    if injected.exists():
        # Demo / replay hook: a file dropped in data/inject/ replaces the download.
        log.warning("using injected file %s instead of downloading", injected)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(injected, dest)
        uri = f"file://{injected.resolve()}"
    else:
        uri = settings.trip_url_template.format(month=month)
        download(uri, dest, timeout=settings.http_timeout_s)
    return LandedFile(name, dest, uri, sha256_of(dest))


def land_zones(settings: Settings) -> LandedFile:
    dest = settings.raw_dir / "reference" / "taxi_zone_lookup.csv"
    download(settings.zones_url, dest, timeout=settings.http_timeout_s)
    return LandedFile(dest.name, dest, settings.zones_url, sha256_of(dest))


def fetch_weather_json(settings: Settings, start: str, end: str) -> dict:
    """Raw Open-Meteo archive response for [start, end] (dates, inclusive)."""
    url = settings.weather_url_template.format(start=start, end=end)
    dest = settings.raw_dir / "weather" / f"open_meteo_{start}_{end}.json"
    download(url, dest, timeout=settings.http_timeout_s)
    with open(dest) as f:
        return json.load(f)
