-- 04_mart_punctuality.sql - parameter: @day DATE (operating day)
-- fact_stop_event -> mart_punctuality. Same rules as sql/transform_mart.sql:
--   * hour from the scheduled arrival, or the departure where a journey starts
--   * on_time_pct = on_time_trips / trips_with_delay. Across rows, re-aggregate as
--     SUM(on_time_trips) / SUM(trips_with_delay), never as an average of on_time_pct
-- One difference: grouped by line_key, so the same line text run by two operators
-- gives two rows (Postgres: one).
--
-- Idempotent: replaces the day in one transaction.

CREATE TEMP TABLE new_rows AS
SELECT
  betriebstag,
  stop_id,
  MIN(haltestellen_name) AS haltestellen_name,
  linien_text,
  EXTRACT(HOUR FROM COALESCE(ankunftszeit, abfahrtszeit)) AS hour_of_day,
  COUNT(*) AS total_trips,
  COUNTIF(is_on_time AND NOT faellt_aus_tf) AS on_time_trips,
  COUNTIF(is_on_time IS NOT NULL AND NOT faellt_aus_tf) AS trips_with_delay,
  CAST(ROUND(100 * SAFE_DIVIDE(
    COUNTIF(is_on_time AND NOT faellt_aus_tf),
    COUNTIF(is_on_time IS NOT NULL AND NOT faellt_aus_tf)
  ), 2) AS NUMERIC) AS on_time_pct,
  CAST(ROUND(AVG(IF(faellt_aus_tf, NULL, arrival_delay_seconds)), 2) AS NUMERIC)
    AS avg_delay_seconds,
  COUNTIF(faellt_aus_tf) AS cancelled_trips,
  line_key
FROM fact_stop_event
WHERE betriebstag = @day
  AND COALESCE(ankunftszeit, abfahrtszeit) IS NOT NULL
GROUP BY betriebstag, stop_id, line_key, linien_text, hour_of_day;

ASSERT (SELECT COUNT(*) FROM new_rows) > 0
  AS 'fact_stop_event has no rows for this day; mart_punctuality left unchanged';

BEGIN TRANSACTION;

DELETE FROM mart_punctuality WHERE betriebstag = @day;

INSERT INTO mart_punctuality (
  betriebstag, stop_id, haltestellen_name, linien_text, hour_of_day, total_trips,
  on_time_trips, trips_with_delay, on_time_pct, avg_delay_seconds,
  cancelled_trips, loaded_at, line_key
)
SELECT
  betriebstag, stop_id, haltestellen_name, linien_text, hour_of_day, total_trips,
  on_time_trips, trips_with_delay, on_time_pct, avg_delay_seconds,
  cancelled_trips, CURRENT_DATETIME('Europe/Zurich'), line_key
FROM new_rows;

COMMIT TRANSACTION;
