-- The stations that ran out of bikes most (BigQuery Standard SQL)
-- Uses the PySpark summaries. Only stations observed for at least 4 hours.

WITH totals AS (
  SELECT station_id,
         SUM(minutes_observed) / 60 AS hours_observed,
         SUM(avg_bikes * minutes_observed) / SUM(minutes_observed) AS avg_bikes,
         SUM(pct_time_empty * minutes_observed) / SUM(minutes_observed) AS pct_empty,
         SUM(pct_time_full * minutes_observed) / SUM(minutes_observed) AS pct_full
  FROM `electricity-forecast-518920.citibike.station_daily`
  GROUP BY station_id
  HAVING SUM(minutes_observed) >= 240
),
ranked AS (
  SELECT s.name, COALESCE(s.region, 'Unknown') AS region, s.capacity, t.*,
         ROW_NUMBER() OVER (ORDER BY t.pct_empty DESC, s.capacity DESC, s.name) AS position
  FROM totals AS t
  JOIN `electricity-forecast-518920.citibike.stations` AS s ON s.station_id = t.station_id
)

SELECT position, name, region, capacity,
       ROUND(hours_observed, 1) AS hours, ROUND(avg_bikes, 1) AS avg_bikes,
       ROUND(pct_empty, 1) AS pct_empty
FROM ranked
WHERE position <= 10
UNION ALL
SELECT 100, 'ALL STATIONS (average)', '', COUNT(*),
       ROUND(AVG(hours_observed), 1), ROUND(AVG(avg_bikes), 1), ROUND(AVG(pct_empty), 1)
FROM ranked
UNION ALL
SELECT 101, 'Stations empty at least 25% of the time', '', COUNTIF(pct_empty >= 25), NULL, NULL,
       ROUND(100 * COUNTIF(pct_empty >= 25) / COUNT(*), 1)
FROM ranked
UNION ALL
SELECT 102, 'Stations full at least 25% of the time', '', COUNTIF(pct_full >= 25), NULL, NULL,
       ROUND(100 * COUNTIF(pct_full >= 25) / COUNT(*), 1)
FROM ranked
ORDER BY position;
