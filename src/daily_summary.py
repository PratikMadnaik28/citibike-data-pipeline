"""Summarize each station's day with PySpark and save it to BigQuery.

Snapshots do not arrive at perfectly even times, so a simple average would be
wrong. Each reading is weighted by how long it lasted: until the next
snapshot, but never more than 30 minutes.

    python src/daily_summary.py            # yesterday and today
    python src/daily_summary.py --days 5   # the last 5 days
"""
import argparse
import tempfile
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pyarrow.parquet as pq
from google.cloud import bigquery
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pipeline import LOCATION, PROJECT_ID, STATUS_TABLE

SUMMARY_TABLE = f"{PROJECT_ID}.citibike.station_daily"
NEW_YORK = ZoneInfo("America/New_York")
MAX_READING_MINUTES = 30

SCHEMA = [
    bigquery.SchemaField("summary_date", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("station_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("snapshots", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("minutes_observed", "FLOAT64", mode="REQUIRED"),
    bigquery.SchemaField("avg_bikes", "FLOAT64"),
    bigquery.SchemaField("min_bikes", "INT64"),
    bigquery.SchemaField("max_bikes", "INT64"),
    bigquery.SchemaField("pct_time_empty", "FLOAT64"),
    bigquery.SchemaField("pct_time_full", "FLOAT64"),
]


def day_limits(day: date, now: datetime) -> tuple[datetime, datetime]:
    """Start and end of a New York day in UTC. Today ends now."""
    start = datetime.combine(day, time.min, NEW_YORK).astimezone(timezone.utc)
    end = datetime.combine(day + timedelta(days=1), time.min, NEW_YORK).astimezone(timezone.utc)
    return start, min(end, now)


def summarize_day(status: DataFrame, end: datetime) -> DataFrame:
    """Return one row per station, weighting each reading by its duration."""
    by_station = Window.partitionBy("station_id").orderBy("feed_updated_at")
    reading_end = F.least(
        F.lead("feed_updated_at").over(by_station),  # least() ignores the null in the last row
        F.col("feed_updated_at") + F.expr(f"INTERVAL {MAX_READING_MINUTES} MINUTES"),
        F.lit(end),
    )
    minutes = (F.unix_micros(reading_end) - F.unix_micros("feed_updated_at")) / 60_000_000

    def share_of_time(condition):
        return F.round(100 * F.sum(F.when(condition, F.col("minutes")).otherwise(0)) / F.sum("minutes"), 1)

    return (
        status.withColumn("minutes", minutes)
        .where("is_installed AND is_renting AND minutes > 0")
        .groupBy("station_id")
        .agg(
            F.count("*").alias("snapshots"),
            F.round(F.sum("minutes"), 1).alias("minutes_observed"),
            F.round(F.sum(F.col("bikes_available") * F.col("minutes")) / F.sum("minutes"), 2).alias("avg_bikes"),
            F.min("bikes_available").alias("min_bikes"),
            F.max("bikes_available").alias("max_bikes"),
            share_of_time(F.col("bikes_available") == 0).alias("pct_time_empty"),
            share_of_time(F.col("docks_available") == 0).alias("pct_time_full"),
        )
    )


def download_day(client: bigquery.Client, start: datetime, end: datetime, path: Path) -> int:
    """Save one day of snapshots as a Parquet file and return the row count."""
    sql = f"""
        SELECT station_id, feed_updated_at, bikes_available, docks_available,
               is_installed, is_renting
        FROM `{STATUS_TABLE}`
        WHERE feed_updated_at >= @start AND feed_updated_at < @end
    """
    config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter("start", "TIMESTAMP", start),
            bigquery.ScalarQueryParameter("end", "TIMESTAMP", end),
        ]
    )
    result = client.query(sql, job_config=config, location=LOCATION).result()
    table = result.to_arrow(create_bqstorage_client=False)
    pq.write_table(table, path)
    return table.num_rows


def save_day(client: bigquery.Client, day: date, rows: list[dict]) -> int:
    """Replace one day in the summary table, so running again is safe."""
    config = bigquery.LoadJobConfig(
        schema=SCHEMA,
        time_partitioning=bigquery.TimePartitioning(field="summary_date"),
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    job = client.load_table_from_json(
        rows, f"{SUMMARY_TABLE}${day:%Y%m%d}", location=LOCATION, job_config=config
    )
    job.result()
    return job.output_rows


def create_spark() -> SparkSession:
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("citibike-daily-summary")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def main() -> None:
    parser = argparse.ArgumentParser(description="Summarize station days with PySpark")
    parser.add_argument("--days", type=int, default=2, help="how many days, ending today")
    days = parser.parse_args().days
    now = datetime.now(timezone.utc)
    today = now.astimezone(NEW_YORK).date()

    client = bigquery.Client(project=PROJECT_ID)
    spark = create_spark()
    try:
        for days_ago in range(days - 1, -1, -1):
            day = today - timedelta(days=days_ago)
            start, end = day_limits(day, now)
            with tempfile.TemporaryDirectory() as folder:
                path = Path(folder) / "status.parquet"
                raw_rows = download_day(client, start, end, path)
                if raw_rows == 0:
                    print(f"{day}  no snapshots")
                    continue
                summary = summarize_day(spark.read.parquet(str(path)), end)
                rows = [{"summary_date": day.isoformat(), **row.asDict()} for row in summary.collect()]
            saved = save_day(client, day, rows)
            hours = max(row["minutes_observed"] for row in rows) / 60
            print(f"{day}  {raw_rows:,} raw rows -> {saved:,} station summaries, {hours:.1f} hours observed")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
