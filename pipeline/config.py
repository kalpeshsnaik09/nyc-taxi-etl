"""Runtime settings. Everything is overridable with PIPELINE_* environment variables
so the same code runs in docker compose, in CI and in tests (which point the URLs at
local file:// fixtures)."""
from __future__ import annotations

import os
from dataclasses import dataclass, field, replace
from pathlib import Path

NY_TZ = "America/New_York"

DEFAULT_TRIP_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{month}.parquet"
DEFAULT_ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
# Open-Meteo returns GMT timestamps when no timezone is given; we ask for GMT explicitly
# and convert to New York local time ourselves (see pipeline/weather.py).
DEFAULT_WEATHER_URL = (
    "https://archive-api.open-meteo.com/v1/archive?latitude=40.7128&longitude=-74.006"
    "&start_date={start}&end_date={end}&hourly=precipitation,temperature_2m&timezone=GMT"
)


def _env(name: str, default: str) -> str:
    return os.environ.get(f"PIPELINE_{name}", default)


@dataclass(frozen=True)
class Settings:
    data_dir: Path = field(default_factory=lambda: Path(_env("DATA_DIR", "data")))
    trip_url_template: str = field(default_factory=lambda: _env("TRIP_URL_TEMPLATE", DEFAULT_TRIP_URL))
    zones_url: str = field(default_factory=lambda: _env("ZONES_URL", DEFAULT_ZONES_URL))
    weather_url_template: str = field(default_factory=lambda: _env("WEATHER_URL_TEMPLATE", DEFAULT_WEATHER_URL))

    # Pipeline scope. Trips picked up before first_month are quarantined (we have no
    # weather or context for them). last_month bounds the Dagster partitions.
    first_month: str = field(default_factory=lambda: _env("FIRST_MONTH", "2024-01"))
    last_month: str = field(default_factory=lambda: _env("LAST_MONTH", "2024-03"))
    # A file for month M may carry trips that started up to this many months earlier
    # (late arrivals). They update the month they belong to.
    late_arrival_months: int = field(default_factory=lambda: int(_env("LATE_ARRIVAL_MONTHS", "1")))

    # QC thresholds (calibrate these against the real files with the DuckDB MCP).
    min_in_month_share: float = field(default_factory=lambda: float(_env("MIN_IN_MONTH_SHARE", "0.95")))
    row_count_tolerance: float = field(default_factory=lambda: float(_env("ROW_COUNT_TOLERANCE", "0.5")))
    quarantine_warn_rate: float = field(default_factory=lambda: float(_env("QUARANTINE_WARN_RATE", "0.08")))
    quarantine_critical_rate: float = field(default_factory=lambda: float(_env("QUARANTINE_CRITICAL_RATE", "0.15")))
    max_missing_weather_share: float = field(default_factory=lambda: float(_env("MAX_MISSING_WEATHER_SHARE", "0.005")))
    unknown_zone_warn_rate: float = field(default_factory=lambda: float(_env("UNKNOWN_ZONE_WARN_RATE", "0.02")))

    # Alerting: SMTP (Mailpit in docker compose) and/or a webhook. Empty = disabled.
    smtp_host: str = field(default_factory=lambda: _env("SMTP_HOST", ""))
    smtp_port: int = field(default_factory=lambda: int(_env("SMTP_PORT", "1025")))
    alert_from: str = field(default_factory=lambda: _env("ALERT_FROM", "taxi-etl@localhost"))
    alert_to: str = field(default_factory=lambda: _env("ALERT_TO", "city-ops@localhost"))
    webhook_url: str = field(default_factory=lambda: _env("ALERT_WEBHOOK_URL", ""))

    duckdb_memory_limit: str = field(default_factory=lambda: _env("DUCKDB_MEMORY_LIMIT", "4GB"))
    http_timeout_s: int = field(default_factory=lambda: int(_env("HTTP_TIMEOUT_S", "300")))

    @property
    def db_path(self) -> Path:
        return self.data_dir / "warehouse.duckdb"

    @property
    def raw_dir(self) -> Path:
        """Bronze landing zone: source files byte-for-byte as received."""
        return self.data_dir / "raw"

    @property
    def inject_dir(self) -> Path:
        """Demo hook: a file placed here replaces the download for that month."""
        return self.data_dir / "inject"

    def with_overrides(self, **kwargs) -> "Settings":
        return replace(self, **kwargs)


def load_settings(**overrides) -> Settings:
    return Settings().with_overrides(**overrides) if overrides else Settings()
