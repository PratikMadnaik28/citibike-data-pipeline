-- Views that turn raw snapshots into answers (BigQuery Standard SQL)

-- The newest snapshot with station names
CREATE OR REPLACE VIEW `electricity-forecast-518920.citibike.current_status` AS
SELECT
  s.name,
  s.region,
  s.latitude,
  s.longitude,
  s.capacity,
  f.bikes_available,
  f.ebikes_available,
  f.docks_available,
  f.bikes_available = 0 AS is_empty,
  f.docks_available = 0 AS is_full,
  f.feed_updated_at
FROM `electricity-forecast-518920.citibike.station_status` AS f
JOIN `electricity-forecast-518920.citibike.stations` AS s USING (station_id)
WHERE f.is_installed AND f.is_renting
  AND f.feed_updated_at = (
    SELECT MAX(feed_updated_at)
    FROM `electricity-forecast-518920.citibike.station_status`
  );

-- How often each station has no bikes or no free docks
CREATE OR REPLACE VIEW `electricity-forecast-518920.citibike.station_reliability` AS
SELECT
  s.name,
  s.region,
  s.capacity,
  COUNT(*) AS snapshots,
  ROUND(AVG(f.bikes_available), 1) AS avg_bikes,
  ROUND(100 * COUNTIF(f.bikes_available = 0) / COUNT(*), 1) AS pct_time_empty,
  ROUND(100 * COUNTIF(f.docks_available = 0) / COUNT(*), 1) AS pct_time_full
FROM `electricity-forecast-518920.citibike.station_status` AS f
JOIN `electricity-forecast-518920.citibike.stations` AS s USING (station_id)
WHERE f.is_installed AND f.is_renting
GROUP BY f.station_id, s.name, s.region, s.capacity;

-- Quick check: empty and full stations by region right now
SELECT
  COALESCE(region, 'Unknown') AS region,
  COUNT(*) AS stations,
  SUM(bikes_available) AS bikes,
  COUNTIF(is_empty) AS empty_stations,
  COUNTIF(is_full) AS full_stations,
  FORMAT_TIMESTAMP('%b %d, %H:%M', MAX(feed_updated_at), 'America/New_York') AS snapshot_new_york
FROM `electricity-forecast-518920.citibike.current_status`
GROUP BY region
ORDER BY stations DESC;
