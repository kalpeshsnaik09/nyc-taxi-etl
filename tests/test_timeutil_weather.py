from datetime import date, datetime
from decimal import Decimal

from pipeline.timeutil import add_months, month_range, ny_local_hours, parse_month, utc_to_ny_naive
from pipeline.weather import align_to_local_hours


def test_parse_and_add_months():
    assert parse_month("yellow_tripdata_2024-02.parquet") == date(2024, 2, 1)
    assert add_months(date(2024, 1, 1), -1) == date(2023, 12, 1)
    assert add_months(date(2024, 12, 1), 1) == date(2025, 1, 1)
    assert month_range("2024-01", "2024-03") == ["2024-01", "2024-02", "2024-03"]


def test_utc_to_new_york_respects_dst():
    assert utc_to_ny_naive(datetime(2024, 1, 15, 17)) == datetime(2024, 1, 15, 12)  # EST, UTC-5
    assert utc_to_ny_naive(datetime(2024, 3, 23, 19)) == datetime(2024, 3, 23, 15)  # EDT, UTC-4


def test_local_hour_calendar_skips_spring_forward_gap():
    hours = ny_local_hours(date(2024, 3, 1))
    assert len(hours) == 31 * 24 - 1
    assert datetime(2024, 3, 10, 2) not in hours
    assert hours[0] == datetime(2024, 3, 1, 0) and hours[-1] == datetime(2024, 3, 31, 23)
    assert len(ny_local_hours(date(2024, 11, 1))) == 30 * 24  # fall-back hour appears once


def test_precipitation_uses_the_reading_stamped_at_the_end_of_the_hour():
    # Open-Meteo: precipitation at T = rain during [T-1h, T); temperature at T is instantaneous.
    rows = [
        (datetime(2024, 3, 23, 19), 0.4, 10.0),  # 15:00 EDT
        (datetime(2024, 3, 23, 20), 3.3, 11.0),  # 16:00 EDT -> rain during 15:00-16:00
        (datetime(2024, 3, 23, 21), 0.0, 12.0),
    ]
    aligned = {h: (p, t) for h, p, t in align_to_local_hours(rows)}
    assert aligned[datetime(2024, 3, 23, 15)] == (Decimal("3.3"), Decimal("10.0"))
    assert aligned[datetime(2024, 3, 23, 16)] == (Decimal("0.0"), Decimal("11.0"))
    assert datetime(2024, 3, 23, 17) not in aligned  # no reading yet for its end


def test_missing_precipitation_stays_null():
    rows = [(datetime(2024, 1, 1, 5), 0.0, 1.0), (datetime(2024, 1, 1, 6), None, 2.0)]
    (hour, precip, temp), = align_to_local_hours(rows)
    assert hour == datetime(2024, 1, 1, 0) and precip is None and temp == Decimal("1.0")
