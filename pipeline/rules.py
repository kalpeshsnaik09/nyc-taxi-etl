"""Business rules as SQL fragments: the single source of truth, used both to classify
rows in silver and to re-check silver in QC."""
from __future__ import annotations

from .config import Settings

# Columns cast to DECIMAL before any rule is applied, so the rules and the published
# values agree exactly (a 0.004-mile DOUBLE would pass "> 0" but publish as 0.00).
DECIMAL_COLUMNS = (
    "trip_distance", "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge", "airport_fee",
)

# Reason codes, in priority order (a row gets the first that applies).
FILE_SCOPED_REASONS = ("missing_pickup", "pickup_before_window", "pickup_after_file_month")
MONTH_SCOPED_REASONS = (
    "duplicate", "refund_reversal", "refunded_original", "missing_dropoff",
    "dropoff_not_after_pickup", "duration_over_6h", "non_positive_distance",
    "distance_over_100mi", "non_positive_total_amount", "negative_fare_amount",
)

RULE_REASON_SQL = """
CASE
    WHEN tpep_dropoff_datetime IS NULL THEN 'missing_dropoff'
    WHEN tpep_dropoff_datetime <= tpep_pickup_datetime THEN 'dropoff_not_after_pickup'
    WHEN tpep_dropoff_datetime - tpep_pickup_datetime > INTERVAL 6 HOUR THEN 'duration_over_6h'
    WHEN trip_distance IS NULL OR trip_distance <= 0 THEN 'non_positive_distance'
    WHEN trip_distance > 100 THEN 'distance_over_100mi'
    WHEN total_amount IS NULL OR total_amount <= 0 THEN 'non_positive_total_amount'
    WHEN fare_amount IS NULL OR fare_amount < 0 THEN 'negative_fare_amount'
    ELSE NULL
END"""

VALID_TRIP_SQL = """(
    tpep_dropoff_datetime > tpep_pickup_datetime
    AND tpep_dropoff_datetime - tpep_pickup_datetime <= INTERVAL 6 HOUR
    AND trip_distance > 0 AND trip_distance <= 100
    AND total_amount > 0 AND fare_amount >= 0
)"""


def window_lower_sql(settings: Settings) -> str:
    """Earliest pickup a file may carry: its own month minus the late-arrival allowance,
    but never before the pipeline's first month."""
    first = f"{settings.first_month}-01"
    late = int(settings.late_arrival_months)
    return (f"greatest(TIMESTAMP '{first} 00:00:00', "
            f"CAST(_file_month AS TIMESTAMP) - INTERVAL {late} MONTH)")


def in_window_sql(settings: Settings) -> str:
    return (f"(tpep_pickup_datetime IS NOT NULL "
            f"AND tpep_pickup_datetime >= {window_lower_sql(settings)} "
            f"AND tpep_pickup_datetime < CAST(_file_month AS TIMESTAMP) + INTERVAL 1 MONTH)")


def file_reason_sql(settings: Settings) -> str:
    return f"""
CASE
    WHEN tpep_pickup_datetime IS NULL THEN 'missing_pickup'
    WHEN tpep_pickup_datetime < {window_lower_sql(settings)} THEN 'pickup_before_window'
    ELSE 'pickup_after_file_month'
END"""
