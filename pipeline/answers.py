"""The six business questions, answered from gold tables only."""
from __future__ import annotations

import duckdb

QUESTIONS: list[tuple[str, str]] = [
    ("Q1 Valid trips and revenue per month", """
        SELECT strftime(trip_month, '%Y-%m') AS month, trips, revenue
        FROM gold.monthly_summary
        WHERE trip_month BETWEEN DATE '2024-01-01' AND DATE '2024-03-01'
        ORDER BY month"""),
    ("Q2 Top 5 pickup zones by valid trips, February 2024", """
        SELECT pu_location_id, pu_zone, pu_borough, sum(trips) AS trips
        FROM gold.daily_zone_trips
        WHERE trip_month = DATE '2024-02-01'
        GROUP BY ALL ORDER BY trips DESC, pu_location_id LIMIT 5"""),
    ("Q3 23 March 2024 15:00-16:00 New York time: valid trips started and rain", """
        SELECT sum(trips) AS trips, max(precipitation_mm) AS precipitation_mm,
               max(weather_condition) AS condition
        FROM gold.hourly_borough_weather
        WHERE pickup_hour = TIMESTAMP '2024-03-23 15:00:00'"""),
    ("Q4 Tip % (sum tips / sum fares) in March 2024 by pickup borough", """
        SELECT pu_borough, sum(tip_sum) AS tips, sum(fare_sum) AS fares,
               round(100 * sum(tip_sum) / sum(fare_sum), 2) AS tip_pct
        FROM gold.daily_zone_trips
        WHERE trip_month = DATE '2024-03-01' AND pu_borough IN ('Manhattan', 'Queens', 'Brooklyn')
        GROUP BY 1 ORDER BY 1"""),
    ("Q5 Average valid trips per hour: rainy (>=1 mm) vs dry (0 mm), Jan-Mar 2024", """
        WITH city AS (
            SELECT pickup_hour, sum(trips) AS trips, any_value(weather_condition) AS condition
            FROM gold.hourly_borough_weather
            WHERE trip_month BETWEEN DATE '2024-01-01' AND DATE '2024-03-01'
            GROUP BY pickup_hour
        )
        SELECT condition, count(*) AS hours, round(avg(trips), 1) AS avg_trips_per_hour
        FROM city WHERE condition IN ('rain', 'dry')
        GROUP BY 1 ORDER BY 1 DESC"""),
    ("Q6 Rows quarantined from the January file, by reason", """
        SELECT reason, row_count FROM gold.quarantine_by_file
        WHERE _source_file = 'yellow_tripdata_2024-01.parquet'
        UNION ALL
        SELECT 'TOTAL', sum(row_count) FROM gold.quarantine_by_file
        WHERE _source_file = 'yellow_tripdata_2024-01.parquet'
        ORDER BY row_count DESC"""),
]


def answer_all(con: duckdb.DuckDBPyConnection) -> list[tuple[str, list[str], list[tuple]]]:
    out = []
    for title, sql in QUESTIONS:
        cur = con.execute(sql)
        out.append((title, [d[0] for d in cur.description], cur.fetchall()))
    return out


def to_markdown(results) -> str:
    parts = []
    for title, cols, rows in results:
        parts.append(f"**{title}**\n")
        parts.append("| " + " | ".join(cols) + " |")
        parts.append("|" + "---|" * len(cols))
        for r in rows:
            parts.append("| " + " | ".join("" if v is None else str(v) for v in r) + " |")
        parts.append("")
    return "\n".join(parts)
