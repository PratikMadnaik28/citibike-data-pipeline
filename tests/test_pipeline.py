"""Tests for the pipeline. They need no internet or Google Cloud account."""
from datetime import datetime, timezone
from unittest.mock import Mock

import pytest
from google.api_core.exceptions import Conflict

import pipeline
from check_quality import label
from collect import parse_feed
from load_stations import parse_stations

SNAPSHOT_EPOCH = 1798574400
NOW = datetime(2026, 12, 29, 20, 1, tzinfo=timezone.utc)


def make_station(number: int, **changes) -> dict:
    station = {
        "station_id": f"station-{number}",
        "num_bikes_available": 5,
        "num_ebikes_available": 2,
        "num_bikes_disabled": 0,
        "num_docks_available": 10,
        "num_docks_disabled": 0,
        "is_installed": 1,
        "is_renting": 1,
        "is_returning": 1,
        "last_reported": SNAPSHOT_EPOCH - 60,
    }
    return station | changes


def make_feed(stations: list[dict]) -> dict:
    return {"last_updated": SNAPSHOT_EPOCH, "data": {"stations": stations}}


@pytest.fixture
def client():
    """A stand-in for BigQuery that accepts every load."""
    fake = Mock()
    fake.get_table.return_value.schema = []
    fake.load_table_from_json.side_effect = lambda rows, *args, **kwargs: Mock(output_rows=len(rows))
    return fake


# Checking the feed

def test_valid_rows_are_kept():
    updated_at, rows, errors = parse_feed(make_feed([make_station(1), make_station(2)]), NOW)
    assert updated_at == datetime.fromtimestamp(SNAPSHOT_EPOCH, tz=timezone.utc)
    assert len(rows) == 2
    assert errors == []
    assert rows[0]["bikes_available"] == 5
    assert rows[0]["collected_at"] == NOW.isoformat()


@pytest.mark.parametrize(
    "bad_station",
    [
        make_station(99, num_bikes_available=-1),
        make_station(99, num_docks_available="many"),
        make_station(99, station_id=""),
        make_station(1),  # repeats station 1
    ],
    ids=["negative bikes", "text instead of a number", "empty ID", "repeated station"],
)
def test_bad_rows_are_rejected(bad_station):
    stations = [make_station(number) for number in range(40)] + [bad_station]
    _, rows, errors = parse_feed(make_feed(stations), NOW)
    assert len(rows) == 40
    assert len(errors) == 1


def test_too_many_bad_rows_stop_the_run():
    stations = [make_station(1), make_station(2, num_bikes_available=-1)]
    with pytest.raises(ValueError, match="1 of 2 rows failed"):
        parse_feed(make_feed(stations), NOW)


def test_empty_feed_stops_the_run():
    with pytest.raises(ValueError, match="no stations"):
        parse_feed(make_feed([]), NOW)


def test_placeholder_time_becomes_null():
    _, rows, _ = parse_feed(make_feed([make_station(1, last_reported=86400)]), NOW)
    assert rows[0]["last_reported_at"] is None


# Loading into BigQuery

def test_same_snapshot_always_gets_the_same_job_id(client):
    updated_at = datetime.fromtimestamp(SNAPSHOT_EPOCH, tz=timezone.utc)
    assert pipeline.load_snapshot(client, [{"a": 1}], updated_at) == 1
    job_id = client.load_table_from_json.call_args.kwargs["job_id"]
    assert job_id == f"citibike_status_{SNAPSHOT_EPOCH}"


def test_snapshot_already_loaded_is_skipped(client):
    client.load_table_from_json.side_effect = Conflict("job already exists")
    client.get_job.return_value = Mock(state="DONE", error_result=None)
    assert pipeline.load_snapshot(client, [{"a": 1}], NOW) == 0
    assert client.load_table_from_json.call_count == 1


def test_snapshot_is_loaded_again_if_the_first_attempt_failed(client):
    client.load_table_from_json.side_effect = [Conflict("job already exists"), Mock(output_rows=1)]
    client.get_job.return_value = Mock(state="DONE", error_result={"reason": "backendError"})
    assert pipeline.load_snapshot(client, [{"a": 1}], NOW) == 1
    assert client.load_table_from_json.call_count == 2


def test_successful_run_is_recorded(client, monkeypatch):
    monkeypatch.setattr(pipeline, "fetch_feed", lambda: make_feed([make_station(1)]))
    record = pipeline.run(client)
    assert record["status"] == "success"
    assert record["rows_loaded"] == 1


def test_failed_run_is_recorded(client, monkeypatch):
    monkeypatch.setattr(pipeline, "fetch_feed", Mock(side_effect=ConnectionError("feed is down")))
    with pytest.raises(ConnectionError):
        pipeline.run(client)
    rows, table = client.load_table_from_json.call_args.args
    assert table == pipeline.RUNS_TABLE
    assert rows[0]["status"] == "failed"
    assert "feed is down" in rows[0]["error_message"]


# Station details and quality checks

def test_station_details_include_the_region():
    station = {"station_id": "a", "name": "W 21 St", "lat": 40.7, "lon": -74.0, "region_id": "71"}
    rows, errors = parse_stations([station], {"71": "NYC District"})
    assert errors == []
    assert rows[0]["region"] == "NYC District"
    assert rows[0]["capacity"] is None


def test_station_outside_new_york_is_rejected():
    station = {"station_id": "a", "name": "Nowhere", "lat": 0.0, "lon": 0.0}
    with pytest.raises(ValueError, match="1 of 1 rows failed"):
        parse_stations([station], {})


@pytest.mark.parametrize(
    ("severity", "problems", "expected"),
    [("error", 0, "PASS"), ("error", 3, "FAIL"), ("warning", 3, "WARN")],
)
def test_quality_check_labels(severity, problems, expected):
    assert label(severity, problems) == expected
