"""Collect one Citi Bike snapshot and load it into BigQuery.

Safe to run again: each snapshot has a fixed BigQuery job ID, so the same
snapshot is never loaded twice. Every run is recorded in pipeline_runs.
"""
import os
import uuid
from datetime import datetime, timezone

from google.api_core.exceptions import Conflict
from google.cloud import bigquery

from collect import fetch_feed, parse_feed

PROJECT_ID = os.getenv("GCP_PROJECT_ID", "electricity-forecast-518920")
STATUS_TABLE = f"{PROJECT_ID}.citibike.station_status"
RUNS_TABLE = f"{PROJECT_ID}.citibike.pipeline_runs"
LOCATION = "US"


def append_rows(client: bigquery.Client, table_id: str, rows: list[dict], job_id: str) -> int:
    """Append rows with a load job, which is free in BigQuery."""
    config = bigquery.LoadJobConfig(
        schema=client.get_table(table_id).schema,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
    )
    job = client.load_table_from_json(
        rows, table_id, job_id=job_id, location=LOCATION, job_config=config
    )
    job.result()
    return job.output_rows


def load_snapshot(client: bigquery.Client, rows: list[dict], feed_updated_at: datetime) -> int:
    """Load one snapshot. Returns 0 if it is already in the table."""
    job_id = f"citibike_status_{int(feed_updated_at.timestamp())}"
    try:
        return append_rows(client, STATUS_TABLE, rows, job_id)
    except Conflict:
        earlier = client.get_job(job_id, location=LOCATION)
        if earlier.state != "DONE":
            earlier.result()
        if earlier.error_result is None:
            return 0
        # The earlier attempt failed, so this snapshot still needs loading
        return append_rows(client, STATUS_TABLE, rows, f"{job_id}_{uuid.uuid4().hex[:8]}")


def run(client: bigquery.Client) -> dict:
    record = {
        "run_id": os.getenv("GITHUB_RUN_ID") or f"local-{uuid.uuid4().hex[:12]}",
        "started_at": datetime.now(timezone.utc).isoformat(),
        "status": "failed",
    }
    try:
        feed = fetch_feed()
        record["rows_received"] = len(feed["data"]["stations"])
        feed_updated_at, rows, errors = parse_feed(feed, datetime.now(timezone.utc))
        record["feed_updated_at"] = feed_updated_at.isoformat()
        record["rows_rejected"] = len(errors)
        record["rows_loaded"] = load_snapshot(client, rows, feed_updated_at)
        record["status"] = "success" if record["rows_loaded"] else "duplicate"
        if errors:
            record["error_message"] = "; ".join(errors[:5])[:1000]
    except Exception as error:
        record["error_message"] = f"{type(error).__name__}: {error}"[:1000]
        raise
    finally:
        record["finished_at"] = datetime.now(timezone.utc).isoformat()
        append_rows(client, RUNS_TABLE, [record], f"citibike_run_{uuid.uuid4().hex}")
        for key, value in record.items():
            print(f"{key:<16} {value}")
    return record


if __name__ == "__main__":
    run(bigquery.Client(project=PROJECT_ID))
