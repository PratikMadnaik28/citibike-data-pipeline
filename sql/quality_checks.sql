-- Data quality checks on the last 24 hours (BigQuery Standard SQL)
-- Every check counts problems, so 0 is a pass.
-- "error" checks stop the pipeline. "warning" checks are only reported.

WITH recent AS (
  SELECT station_id, feed_updated_at, bikes_available, ebikes_available,
         is_renting, last_reported_at
  FROM `electricity-forecast-518920.citibike.station_status`
  WHERE feed_updated_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
),
snapshots AS (
  SELECT feed_updated_at, COUNT(*) AS row_count
  FROM recent
  GROUP BY feed_updated_at
),
latest AS (
  SELECT * FROM recent
  WHERE feed_updated_at = (SELECT MAX(feed_updated_at) FROM snapshots)
),
stations AS (
  SELECT station_id FROM `electricity-forecast-518920.citibike.stations`
),
successful_runs AS (
  SELECT feed_updated_at, rows_loaded
  FROM `electricity-forecast-518920.citibike.pipeline_runs`
  WHERE status = 'success'
    AND started_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
    AND feed_updated_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
)

SELECT 1 AS check_order, 'Newest snapshot is under 1 hour old' AS check_name, 'error' AS severity,
  (SELECT IF(COUNTIF(feed_updated_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)) > 0, 0, 1)
   FROM snapshots) AS problems
UNION ALL
SELECT 2, 'No station repeats within a snapshot', 'error',
  (SELECT COUNT(*) FROM (
     SELECT station_id FROM recent GROUP BY station_id, feed_updated_at HAVING COUNT(*) > 1) AS repeats)
UNION ALL
SELECT 3, 'Snapshots have at least 90% of stations', 'error',
  (SELECT COUNTIF(row_count < 0.9 * total.station_count)
   FROM snapshots CROSS JOIN (SELECT COUNT(*) AS station_count FROM stations) AS total)
UNION ALL
SELECT 4, 'Stored rows match the run history', 'error',
  (SELECT COUNTIF(COALESCE(s.row_count, 0) != r.rows_loaded)
   FROM successful_runs AS r LEFT JOIN snapshots AS s USING (feed_updated_at))
UNION ALL
SELECT 5, 'Every station has a name and location', 'warning',
  (SELECT COUNT(DISTINCT l.station_id)
   FROM latest AS l LEFT JOIN stations AS s ON l.station_id = s.station_id
   WHERE s.station_id IS NULL)
UNION ALL
SELECT 6, 'E-bikes never exceed total bikes', 'warning',
  (SELECT COUNTIF(ebikes_available > bikes_available) FROM recent)
UNION ALL
SELECT 7, 'Open stations reported in the last 24 hours', 'warning',
  (SELECT COUNTIF(is_renting AND (last_reported_at IS NULL
     OR last_reported_at < TIMESTAMP_SUB(feed_updated_at, INTERVAL 24 HOUR))) FROM latest)
ORDER BY check_order;
