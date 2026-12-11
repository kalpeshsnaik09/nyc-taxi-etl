from decimal import Decimal

from conftest import M1, M2, M3, M5
from pipeline.answers import answer_all, to_markdown
from pipeline.db import connection
from pipeline.runner import run_month


def _run_all(settings):
    for m in ("2024-01", "2024-02", "2024-03"):
        run_month(settings, m)


def test_hour_window_counts_trips_and_rain_in_local_time(settings, sent_alerts):
    _run_all(settings)
    with connection(settings) as con:
        trips, rain, temp, cond = con.execute("""
            SELECT sum(trips), max(precipitation_mm), max(temperature_c), max(weather_condition)
            FROM gold.hourly_borough_weather WHERE pickup_hour = TIMESTAMP '2024-03-23 15:00:00'""").fetchone()
    assert trips == 2                       # M1 and M2; M3 starts at 16:00
    assert rain == Decimal("3.30")          # stamped 20:00 UTC = end of 15:00-16:00 EDT
    assert temp == Decimal("19.00")         # temperature at 19:00 UTC = 15:00 EDT
    assert cond == "rain"


def test_gold_grid_is_complete_and_zero_filled(settings, sent_alerts):
    _run_all(settings)
    with connection(settings) as con:
        hours = con.execute("""SELECT count(DISTINCT pickup_hour) FROM gold.hourly_borough_weather
                               WHERE trip_month = DATE '2024-03-01'""").fetchone()[0]
        boroughs = con.execute("SELECT count(DISTINCT pu_borough) FROM gold.hourly_borough_weather").fetchone()[0]
        rows = con.execute("SELECT count(*) FROM gold.hourly_borough_weather "
                           "WHERE trip_month = DATE '2024-03-01'").fetchone()[0]
    assert hours == 31 * 24 - 1 + 1        # every real hour + the DST-gap hour a meter reported
    assert rows == hours * boroughs


def test_tip_pct_is_sum_of_tips_over_sum_of_fares(settings, sent_alerts):
    _run_all(settings)
    with connection(settings) as con:
        res = dict(con.execute("""SELECT pu_borough, round(100 * sum(tip_sum) / sum(fare_sum), 2)
                                  FROM gold.daily_zone_trips WHERE trip_month = DATE '2024-03-01'
                                  GROUP BY 1""").fetchall())
    manhattan = [M1, M3]
    expected = round(100 * sum(t["tip_amount"] for t in manhattan) / sum(t["fare_amount"] for t in manhattan), 2)
    assert float(res["Manhattan"]) == expected
    assert float(res["Queens"]) == round(100 * M2["tip_amount"] / M2["fare_amount"], 2)
    assert float(res["Brooklyn"]) == round(100 * (M5["tip_amount"] + 3.0) / (M5["fare_amount"] + 15.0), 2)


def test_revenue_equals_total_amount(settings, sent_alerts):
    _run_all(settings)
    with connection(settings) as con:
        gold = con.execute("SELECT sum(revenue) FROM gold.monthly_summary").fetchone()[0]
        silver = con.execute("SELECT sum(total_amount) FROM silver.trips").fetchone()[0]
    assert gold == silver


def test_answers_run_against_gold(settings, sent_alerts):
    _run_all(settings)
    with connection(settings) as con:
        results = answer_all(con)
    assert len(results) == 6
    q1 = results[0][2]
    assert [r[0] for r in q1] == ["2024-01", "2024-02", "2024-03"]
    assert "Q6" in to_markdown(results)
