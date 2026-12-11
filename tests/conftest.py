"""Offline fixtures: small synthetic TLC-shaped parquet files served via file:// URLs and
a fake Open-Meteo response, so the full pipeline runs in CI without network.

The three files are built so every business rule, a duplicate, a same-file refund,
a cross-file refund, a late-arriving trip, out-of-window pickups and the DST gap
are all exercised."""
from __future__ import annotations

from datetime import datetime, timedelta

import duckdb
import pytest

from pipeline import fetch
from pipeline.config import Settings

SOURCE_SCHEMA = [
    ("VendorID", "INTEGER"), ("tpep_pickup_datetime", "TIMESTAMP"), ("tpep_dropoff_datetime", "TIMESTAMP"),
    ("passenger_count", "BIGINT"), ("trip_distance", "DOUBLE"), ("RatecodeID", "BIGINT"),
    ("store_and_fwd_flag", "VARCHAR"), ("PULocationID", "INTEGER"), ("DOLocationID", "INTEGER"),
    ("payment_type", "BIGINT"), ("fare_amount", "DOUBLE"), ("extra", "DOUBLE"), ("mta_tax", "DOUBLE"),
    ("tip_amount", "DOUBLE"), ("tolls_amount", "DOUBLE"), ("improvement_surcharge", "DOUBLE"),
    ("total_amount", "DOUBLE"), ("congestion_surcharge", "DOUBLE"), ("Airport_fee", "DOUBLE"),
]

ZONES_CSV = """"LocationID","Borough","Zone","service_zone"
1,"EWR","Newark Airport","EWR"
61,"Brooklyn","Crown Heights North","Boro Zone"
132,"Queens","JFK Airport","Airports"
161,"Manhattan","Midtown Center","Yellow Zone"
236,"Manhattan","Upper East Side North","Yellow Zone"
264,"Unknown","N/A","N/A"
265,"N/A","Outside of NYC","N/A"
"""


def ts(s: str) -> datetime:
    return datetime.fromisoformat(s)


def trip(pickup: str, minutes: float = 20, **kw) -> dict:
    """A valid trip unless overridden. fare + tip + 5.0 fees = total."""
    p = ts(pickup)
    fare, tip = kw.pop("fare", 15.0), kw.pop("tip", 3.0)
    row = {
        "VendorID": 2, "tpep_pickup_datetime": p, "tpep_dropoff_datetime": p + timedelta(minutes=minutes),
        "passenger_count": 1, "trip_distance": 2.5, "RatecodeID": 1, "store_and_fwd_flag": "N",
        "PULocationID": 161, "DOLocationID": 236, "payment_type": 1, "fare_amount": fare, "extra": 1.0,
        "mta_tax": 0.5, "tip_amount": tip, "tolls_amount": 0.0, "improvement_surcharge": 1.0,
        "total_amount": round(fare + tip + 5.0, 2), "congestion_surcharge": 2.5, "Airport_fee": 0.0,
    }
    row.update(kw)
    return row


def reversal(original: dict) -> dict:
    neg = dict(original)
    for k in ("fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge",
              "total_amount", "congestion_surcharge", "Airport_fee"):
        neg[k] = -original[k]
    neg["payment_type"] = 4  # dispute
    return neg


def write_trips(path, rows: list[dict], drop: tuple[str, ...] = ()) -> None:
    cols = [(c, t) for c, t in SOURCE_SCHEMA if c not in drop]
    con = duckdb.connect()
    con.execute("CREATE TABLE t (" + ", ".join(f'"{c}" {t}' for c, t in cols) + ")")
    con.executemany(f"INSERT INTO t VALUES ({', '.join('?' * len(cols))})",
                    [[r.get(c) for c, _ in cols] for r in rows])
    con.execute(f"COPY t TO '{path}' (FORMAT parquet)")
    con.close()


# ---- the scenario ---------------------------------------------------------------

J1 = trip("2024-01-05 08:00:00")
J2 = trip("2024-01-05 09:00:00", PULocationID=236)
J3 = trip("2024-01-10 12:00:00", PULocationID=132, fare=50.0, tip=10.0, trip_distance=17.0)
J4 = trip("2024-01-20 18:00:00", PULocationID=61)
J5 = trip("2024-01-25 07:00:00")  # refunded by a reversal that arrives in the FEBRUARY file
JR = trip("2024-01-12 14:00:00", PULocationID=236, fare=20.0, tip=5.0)  # refunded in the same file

JAN_ROWS = [
    J1, J2, J3, J4, J5,
    dict(J1),                                                        # duplicate
    JR, reversal(JR),                                                # refunded_original + refund_reversal
    trip("2024-01-06 10:00:00", minutes=-5),                         # dropoff_not_after_pickup
    trip("2024-01-06 11:00:00", minutes=7 * 60),                     # duration_over_6h
    trip("2024-01-06 12:00:00", trip_distance=0.0),                  # non_positive_distance
    trip("2024-01-06 13:00:00", trip_distance=150.0),                # distance_over_100mi
    trip("2024-01-06 14:00:00", fare=0.0, tip=0.0, total_amount=0.0),  # non_positive_total_amount
    trip("2024-01-06 15:00:00", fare=-1.0, tip=0.0, total_amount=5.0),  # negative_fare_amount
    trip("2009-01-01 10:00:00"),                                     # pickup_before_window
    trip("2023-12-31 23:50:00"),                                     # pickup_before_window
]
JAN_EXPECTED_VALID = 5
JAN_EXPECTED_REASONS = {
    "duplicate": 1, "refunded_original": 1, "refund_reversal": 1, "dropoff_not_after_pickup": 1,
    "duration_over_6h": 1, "non_positive_distance": 1, "distance_over_100mi": 1,
    "non_positive_total_amount": 1, "negative_fare_amount": 1, "pickup_before_window": 2,
}

F_LATE = trip("2024-01-31 23:50:00")  # belongs to January
FEB_ROWS = [
    trip("2024-02-02 08:00:00"),
    trip("2024-02-14 19:00:00", PULocationID=132, fare=60.0, tip=12.0),
    trip("2024-02-20 07:30:00", PULocationID=61),
    F_LATE,
    reversal(J5),                         # cross-file refund of a January trip
    trip("2024-03-01 00:05:00"),          # pickup_after_file_month
]

M1 = trip("2024-03-23 15:10:00", fare=10.0, tip=2.0)
M2 = trip("2024-03-23 15:40:00", PULocationID=132, fare=40.0, tip=0.0)
M3 = trip("2024-03-23 16:00:00")
M4 = trip("2024-03-10 02:30:00", PULocationID=61)  # wall-clock hour that does not exist (DST)
M5 = trip("2024-03-05 12:00:00", PULocationID=61, fare=20.0, tip=5.0)
MAR_ROWS = [M1, M2, M3, M4, M5]


def fake_weather(settings, start: str, end: str) -> dict:
    """Open-Meteo shaped payload in GMT. Rain >=1mm every 3rd day at 12:00 UTC stamp;
    3.3 mm stamped 2024-03-23 20:00 UTC (= rain during 15:00-16:00 EDT), 0.4 mm stamped
    19:00 UTC (= 14:00-15:00 EDT)."""
    t = datetime.fromisoformat(start)
    stop = datetime.fromisoformat(end) + timedelta(hours=23)
    times, precip, temp = [], [], []
    while t <= stop:
        p = 1.5 if (t.day % 3 == 0 and t.hour == 12) else 0.0
        if t == datetime(2024, 3, 23, 20):
            p = 3.3
        if t == datetime(2024, 3, 23, 19):
            p = 0.4
        times.append(t.strftime("%Y-%m-%dT%H:%M"))
        precip.append(p)
        temp.append(float(t.hour))  # temperature == UTC hour: makes alignment visible
        t += timedelta(hours=1)
    return {"hourly": {"time": times, "precipitation": precip, "temperature_2m": temp}}


@pytest.fixture
def source_dir(tmp_path):
    src = tmp_path / "source"
    src.mkdir()
    write_trips(src / "yellow_tripdata_2024-01.parquet", JAN_ROWS)
    write_trips(src / "yellow_tripdata_2024-02.parquet", FEB_ROWS)
    write_trips(src / "yellow_tripdata_2024-03.parquet", MAR_ROWS)
    (src / "taxi_zone_lookup.csv").write_text(ZONES_CSV)
    return src


@pytest.fixture
def settings(tmp_path, source_dir, monkeypatch) -> Settings:
    monkeypatch.setattr(fetch, "fetch_weather_json", fake_weather)
    return Settings(
        data_dir=tmp_path / "data",
        trip_url_template=f"file://{source_dir}/yellow_tripdata_{{month}}.parquet",
        zones_url=f"file://{source_dir}/taxi_zone_lookup.csv",
        weather_url_template="unused://{start}/{end}",
        first_month="2024-01", last_month="2024-03", late_arrival_months=1,
        min_in_month_share=0.5, row_count_tolerance=100.0,
        quarantine_warn_rate=0.99, quarantine_critical_rate=0.99,
        max_missing_weather_share=0.0, smtp_host="", webhook_url="", duckdb_memory_limit="1GB",
    )


@pytest.fixture
def sent_alerts(monkeypatch):
    """Capture alerts instead of sending them."""
    from pipeline import alerts
    captured = []
    monkeypatch.setattr(alerts, "send", lambda s, subject, body, payload: captured.append(
        {"subject": subject, "body": body, "payload": payload}) or ["captured"])
    return captured


SNAPSHOT_TABLES = [
    "bronze.yellow_trips", "silver.trips", "silver.quarantine", "silver.weather_hourly",
    "gold.daily_zone_trips", "gold.hourly_borough_weather", "gold.monthly_summary",
]


def snapshot(settings, tables=SNAPSHOT_TABLES) -> dict:
    """Every row of every data table (run logs excluded), in a canonical order."""
    from pipeline.db import connection
    with connection(settings) as con:
        return {t: con.execute(f"SELECT * FROM {t} ORDER BY ALL").fetchall() for t in tables}
