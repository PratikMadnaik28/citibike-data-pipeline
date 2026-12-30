-- How well the pipeline runs (BigQuery Standard SQL)

WITH status AS (
  SELECT feed_updated_at, station_id, collected_at
  FROM `electricity-forecast-518920.citibike.station_status`
),
snapshots AS (
  SELECT feed_updated_at, COUNT(*) AS row_count,
         COUNT(DISTINCT station_id) AS station_count,
         MIN(collected_at) AS collected_at
  FROM status
  GROUP BY feed_updated_at
),
gaps AS (
  SELECT TIMESTAMP_DIFF(feed_updated_at,
           LAG(feed_updated_at) OVER (ORDER BY feed_updated_at), SECOND) / 60 AS gap_minutes
  FROM snapshots
),
runs AS (
  SELECT status, rows_rejected, STARTS_WITH(run_id, 'local-') AS on_mac,
         TIMESTAMP_DIFF(finished_at, started_at, MILLISECOND) / 1000 AS seconds
  FROM `electricity-forecast-518920.citibike.pipeline_runs`
)

SELECT 1 AS n, 'Rows stored' AS measure, (SELECT CAST(SUM(row_count) AS STRING) FROM snapshots) AS value
UNION ALL SELECT 2, 'Snapshots', (SELECT CAST(COUNT(*) AS STRING) FROM snapshots)
UNION ALL SELECT 3, 'Stations', (SELECT CAST(COUNT(DISTINCT station_id) AS STRING) FROM status)
UNION ALL SELECT 4, 'Duplicate rows', (SELECT CAST(SUM(row_count - station_count) AS STRING) FROM snapshots)
UNION ALL SELECT 5, 'First snapshot (New York)', (SELECT FORMAT_TIMESTAMP('%b %d, %H:%M', MIN(feed_updated_at), 'America/New_York') FROM snapshots)
UNION ALL SELECT 6, 'Last snapshot (New York)', (SELECT FORMAT_TIMESTAMP('%b %d, %H:%M', MAX(feed_updated_at), 'America/New_York') FROM snapshots)
UNION ALL SELECT 7, 'Runs in total', (SELECT CAST(COUNT(*) AS STRING) FROM runs)
UNION ALL SELECT 8, 'Runs: success', (SELECT CAST(COUNTIF(status = 'success') AS STRING) FROM runs)
UNION ALL SELECT 9, 'Runs: duplicate skipped', (SELECT CAST(COUNTIF(status = 'duplicate') AS STRING) FROM runs)
UNION ALL SELECT 10, 'Runs: failed', (SELECT CAST(COUNTIF(status = 'failed') AS STRING) FROM runs)
UNION ALL SELECT 11, 'Runs on GitHub', (SELECT CAST(COUNTIF(NOT on_mac) AS STRING) FROM runs)
UNION ALL SELECT 12, 'Runs on Mac', (SELECT CAST(COUNTIF(on_mac) AS STRING) FROM runs)
UNION ALL SELECT 13, 'Rows rejected', (SELECT CAST(SUM(rows_rejected) AS STRING) FROM runs)
UNION ALL SELECT 14, 'Median seconds per run', (SELECT CAST(ROUND(APPROX_QUANTILES(seconds, 2)[OFFSET(1)], 1) AS STRING) FROM runs)
UNION ALL SELECT 15, 'Slowest run in seconds', (SELECT CAST(ROUND(MAX(seconds), 1) AS STRING) FROM runs)
UNION ALL SELECT 16, 'Median minutes between snapshots', (SELECT CAST(ROUND(APPROX_QUANTILES(gap_minutes, 2)[OFFSET(1)], 1) AS STRING) FROM gaps)
UNION ALL SELECT 17, 'Longest gap in minutes', (SELECT CAST(ROUND(MAX(gap_minutes), 0) AS STRING) FROM gaps)
ORDER BY n;
