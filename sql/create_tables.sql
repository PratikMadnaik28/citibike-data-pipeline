-- Tables for the Citi Bike pipeline (BigQuery Standard SQL)

CREATE SCHEMA IF NOT EXISTS `electricity-forecast-518920.citibike`
OPTIONS (location = 'US');

-- One row per station per snapshot of the live feed
CREATE TABLE IF NOT EXISTS `electricity-forecast-518920.citibike.station_status` (
  feed_updated_at TIMESTAMP NOT NULL OPTIONS (description = 'When Citi Bike published this snapshot'),
  collected_at TIMESTAMP NOT NULL OPTIONS (description = 'When the pipeline downloaded it'),
  station_id STRING NOT NULL,
  bikes_available INT64 NOT NULL OPTIONS (description = 'All usable bikes, including e-bikes'),
  ebikes_available INT64 NOT NULL,
  bikes_disabled INT64 NOT NULL,
  docks_available INT64 NOT NULL,
  docks_disabled INT64 NOT NULL,
  scooters_available INT64 OPTIONS (description = 'Not sent for every station'),
  is_installed BOOL NOT NULL,
  is_renting BOOL NOT NULL,
  is_returning BOOL NOT NULL,
  last_reported_at TIMESTAMP OPTIONS (description = 'NULL when the feed sends a placeholder time')
)
PARTITION BY DATE(feed_updated_at)
CLUSTER BY station_id;

-- One row per pipeline run, so failures and rejected rows are visible
CREATE TABLE IF NOT EXISTS `electricity-forecast-518920.citibike.pipeline_runs` (
  run_id STRING NOT NULL,
  started_at TIMESTAMP NOT NULL,
  finished_at TIMESTAMP NOT NULL,
  status STRING NOT NULL OPTIONS (description = 'success, duplicate or failed'),
  feed_updated_at TIMESTAMP,
  rows_received INT64,
  rows_loaded INT64,
  rows_rejected INT64,
  error_message STRING
)
PARTITION BY DATE(started_at);
