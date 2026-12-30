"""Tests for the PySpark job. Skipped when PySpark is not installed."""
from datetime import date, datetime, timedelta, timezone

import pytest

pytest.importorskip("pyspark")

from daily_summary import create_spark, day_limits, summarize_day

START = datetime(2026, 12, 29, 15, 0, tzinfo=timezone.utc)
COLUMNS = "station_id string, feed_updated_at timestamp, bikes_available long, " \
          "docks_available long, is_installed boolean, is_renting boolean"


@pytest.fixture(scope="module")
def spark():
    session = create_spark()
    yield session
    session.stop()


def summarize(spark, readings, end_minute):
    rows = [
        ("a", START + timedelta(minutes=minute), bikes, docks, True, renting)
        for minute, bikes, docks, renting in readings
    ]
    result = summarize_day(spark.createDataFrame(rows, COLUMNS), START + timedelta(minutes=end_minute))
    return [row.asDict() for row in result.collect()]


def test_readings_are_weighted_by_time(spark):
    # Empty for 5 minutes, then 10 bikes for 15 minutes
    [row] = summarize(spark, [(0, 0, 20, True), (5, 10, 10, True)], end_minute=20)
    assert row["snapshots"] == 2
    assert row["minutes_observed"] == 20
    assert row["avg_bikes"] == 7.5
    assert row["pct_time_empty"] == 25
    assert row["pct_time_full"] == 0


def test_long_gaps_count_for_30_minutes_at_most(spark):
    # 8 hours without data must not count as 8 empty hours
    [row] = summarize(spark, [(0, 0, 20, True), (480, 20, 0, True)], end_minute=510)
    assert row["minutes_observed"] == 60
    assert row["pct_time_empty"] == 50
    assert row["pct_time_full"] == 50


def test_closed_readings_are_left_out(spark):
    [row] = summarize(spark, [(0, 4, 5, True), (10, 0, 5, False), (20, 4, 5, True)], end_minute=30)
    assert row["snapshots"] == 2
    assert row["minutes_observed"] == 20
    assert row["pct_time_empty"] == 0


def test_day_limits_use_new_york_time():
    now = datetime(2026, 12, 30, 17, 0, tzinfo=timezone.utc)
    assert day_limits(date(2026, 12, 29), now) == (
        datetime(2026, 12, 29, 5, 0, tzinfo=timezone.utc),
        datetime(2026, 12, 30, 5, 0, tzinfo=timezone.utc),
    )
    assert day_limits(date(2026, 12, 30), now)[1] == now  # today ends now
