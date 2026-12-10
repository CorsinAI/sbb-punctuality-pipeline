-- 01_stg_stop_event.sql - parameter: @day DATE (operating day)
-- Data lake -> stg_stop_event. Keeps only our stops and drops pass-throughs.
--
-- stop_id = first 7 digits of BPUIC (7 digits, or 9 with the track number), the
-- same rule as normalise_bpuic() in src/ingestion/ingest.py.
--
-- Idempotent: replaces the day in one transaction. The lake is read first, into a
-- temp table. If the file is missing, the ASSERT stops the script before anything
-- is deleted.

CREATE TEMP TABLE new_rows AS
WITH raw AS (
  SELECT
    *,
    IF(REGEXP_CONTAINS(TRIM(BPUIC), r'^[0-9]{7,}$'),
       CAST(SUBSTR(TRIM(BPUIC), 1, 7) AS INT64), NULL) AS stop_id
  FROM raw_ist_daten_ext
  WHERE operating_day = @day
)
SELECT
  @day               AS betriebstag,
  BETRIEBSTAG        AS betriebstag_text,
  FAHRT_BEZEICHNER   AS fahrt_bezeichner,
  BETREIBER_ABK      AS betreiber_abk,
  PRODUKT_ID         AS produkt_id,
  LINIEN_TEXT        AS linien_text,
  BPUIC              AS bpuic,
  stop_id,
  HALTESTELLEN_NAME  AS haltestellen_name,
  ANKUNFTSZEIT       AS ankunftszeit,
  AN_PROGNOSE        AS an_prognose,
  AN_PROGNOSE_STATUS AS an_prognose_status,
  ABFAHRTSZEIT       AS abfahrtszeit,
  AB_PROGNOSE        AS ab_prognose,
  AB_PROGNOSE_STATUS AS ab_prognose_status,
  FAELLT_AUS_TF      AS faellt_aus_tf,
  ZUSATZFAHRT_TF     AS zusatzfahrt_tf,
  DURCHFAHRT_TF      AS durchfahrt_tf
FROM raw
WHERE stop_id IN (SELECT stop_id FROM dim_stop)
  AND LOWER(COALESCE(DURCHFAHRT_TF, '')) != 'true';

ASSERT (SELECT COUNT(*) FROM new_rows) > 0
  AS 'No rows for this day and our stops: file missing in the lake, or dim_stop empty';

BEGIN TRANSACTION;

DELETE FROM stg_stop_event WHERE betriebstag = @day;

INSERT INTO stg_stop_event (
  betriebstag, betriebstag_text, fahrt_bezeichner, betreiber_abk, produkt_id,
  linien_text, bpuic, stop_id, haltestellen_name, ankunftszeit, an_prognose,
  an_prognose_status, abfahrtszeit, ab_prognose, ab_prognose_status,
  faellt_aus_tf, zusatzfahrt_tf, durchfahrt_tf, loaded_at
)
SELECT
  betriebstag, betriebstag_text, fahrt_bezeichner, betreiber_abk, produkt_id,
  linien_text, bpuic, stop_id, haltestellen_name, ankunftszeit, an_prognose,
  an_prognose_status, abfahrtszeit, ab_prognose, ab_prognose_status,
  faellt_aus_tf, zusatzfahrt_tf, durchfahrt_tf, CURRENT_DATETIME('Europe/Zurich')
FROM new_rows;

COMMIT TRANSACTION;
