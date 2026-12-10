-- 02_fact_stop_event.sql - parameter: @day DATE (operating day)
-- stg_stop_event -> fact_stop_event. Same rules as sql/transform_fact.sql:
--   * delays only from measured times (status REAL), otherwise NULL
--   * on time = arrival delay < 180 s (SBB definition)
--   * cancelled journeys are kept, because the mart counts them
--   * DATETIME, not TIMESTAMP: the source has Swiss local time without a zone
-- One difference: an impossible time such as 31.02. becomes NULL here (SAFE.),
-- while Postgres aborts the whole day.
--
-- Idempotent: replaces the day in one transaction.

-- The source writes times with or without seconds.
CREATE TEMP FUNCTION swiss_datetime(x STRING) AS (
  COALESCE(
    SAFE.PARSE_DATETIME('%d.%m.%Y %H:%M:%S', x),
    SAFE.PARSE_DATETIME('%d.%m.%Y %H:%M', x)
  )
);

CREATE TEMP TABLE new_rows AS
WITH typed AS (
  SELECT
    * REPLACE (
      swiss_datetime(ankunftszeit) AS ankunftszeit,
      swiss_datetime(an_prognose)  AS an_prognose,
      swiss_datetime(abfahrtszeit) AS abfahrtszeit,
      swiss_datetime(ab_prognose)  AS ab_prognose,
      LOWER(COALESCE(faellt_aus_tf, ''))  = 'true' AS faellt_aus_tf,
      LOWER(COALESCE(zusatzfahrt_tf, '')) = 'true' AS zusatzfahrt_tf
    )
  FROM stg_stop_event
  WHERE betriebstag = @day
),
delays AS (
  SELECT
    *,
    IF(an_prognose_status = 'REAL',
       DATETIME_DIFF(an_prognose, ankunftszeit, SECOND), NULL) AS arrival_delay_seconds,
    IF(ab_prognose_status = 'REAL',
       DATETIME_DIFF(ab_prognose, abfahrtszeit, SECOND), NULL) AS departure_delay_seconds
  FROM typed
)
SELECT
  betriebstag, fahrt_bezeichner, betreiber_abk, produkt_id, linien_text, bpuic,
  stop_id, haltestellen_name, ankunftszeit, an_prognose, an_prognose_status,
  abfahrtszeit, ab_prognose, ab_prognose_status, arrival_delay_seconds,
  departure_delay_seconds,
  arrival_delay_seconds < 180 AS is_on_time,
  faellt_aus_tf, zusatzfahrt_tf,
  -- COALESCE: CONCAT with a NULL would give a NULL key
  TO_HEX(MD5(CONCAT(
    COALESCE(betreiber_abk, ''), '|', COALESCE(produkt_id, ''), '|', COALESCE(linien_text, '')
  ))) AS line_key
FROM delays;

ASSERT (SELECT COUNT(*) FROM new_rows) > 0
  AS 'stg_stop_event has no rows for this day; fact_stop_event left unchanged';

BEGIN TRANSACTION;

DELETE FROM fact_stop_event WHERE betriebstag = @day;

INSERT INTO fact_stop_event (
  betriebstag, fahrt_bezeichner, betreiber_abk, produkt_id, linien_text, bpuic,
  stop_id, haltestellen_name, ankunftszeit, an_prognose, an_prognose_status,
  abfahrtszeit, ab_prognose, ab_prognose_status, arrival_delay_seconds,
  departure_delay_seconds, is_on_time, faellt_aus_tf, zusatzfahrt_tf,
  durchfahrt_tf, loaded_at, line_key
)
SELECT
  betriebstag, fahrt_bezeichner, betreiber_abk, produkt_id, linien_text, bpuic,
  stop_id, haltestellen_name, ankunftszeit, an_prognose, an_prognose_status,
  abfahrtszeit, ab_prognose, ab_prognose_status, arrival_delay_seconds,
  departure_delay_seconds, is_on_time, faellt_aus_tf, zusatzfahrt_tf,
  FALSE, CURRENT_DATETIME('Europe/Zurich'), line_key
FROM new_rows;

COMMIT TRANSACTION;
