-- 00_dim_stop_dim_date.sql - no parameters
-- Rebuilds dim_stop from the seed file and dim_date from a date range.
-- Runs BEFORE staging, because staging keeps only the stops in dim_stop.
-- Idempotent: full replace in one transaction.

CREATE TEMP TABLE new_stops AS
SELECT stop_id, stop_name, corridor
FROM ref_stops_ext;

ASSERT (SELECT COUNT(*) > 0 AND COUNT(*) = COUNT(DISTINCT stop_id) FROM new_stops)
  AS 'Seed file is empty or has duplicate stop_ids; dim_stop left unchanged';

BEGIN TRANSACTION;

DELETE FROM dim_stop WHERE TRUE;
INSERT INTO dim_stop (stop_id, stop_name, corridor)
SELECT stop_id, stop_name, corridor
FROM new_stops;

DELETE FROM dim_date WHERE TRUE;
INSERT INTO dim_date (date, weekday, is_weekend, iso_year, iso_week, month, year)
SELECT
  d,
  FORMAT_DATE('%A', d),
  EXTRACT(DAYOFWEEK FROM d) IN (1, 7),  -- 1 = Sunday, 7 = Saturday
  EXTRACT(ISOYEAR FROM d),
  EXTRACT(ISOWEEK FROM d),
  EXTRACT(MONTH FROM d),
  EXTRACT(YEAR FROM d)
FROM UNNEST(GENERATE_DATE_ARRAY('2025-01-01', '2027-12-31')) AS d;

COMMIT TRANSACTION;
