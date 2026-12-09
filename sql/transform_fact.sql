-- transform_fact.sql
-- Grain: (betriebstag, fahrt_bezeichner, stop_id)
-- Transforms staging.raw_stop_event → public.fact_stop_event for one operating day.
--
-- Design decision: we parse the Swiss timestamp formats (DD.MM.YYYY HH:MM or
-- DD.MM.YYYY HH:MM:SS) into proper TIMESTAMP types and compute delay in seconds.
-- Rows with DURCHFAHRT_TF = 'true' are pass-throughs (vehicle did not stop) and
-- are excluded from the fact table because they are not real stop events.
-- Cancellations (FAELLT_AUS_TF = 'true') are KEPT because we need to count them.
--
-- Prediction status: delays (and is_on_time) are computed only when the
-- actual time is a measurement, i.e. AN_/AB_PROGNOSE_STATUS = 'REAL'.
-- 'PROGNOSE' is a forecast that was never confirmed (0.8 percent of rows, avg
-- "delay" 134 s vs 60 s for REAL); 'UNBEKANNT' and NULL have no actual time.
-- (No percent signs in this file: psycopg2 would read them as parameters.)
-- Those rows stay in the fact table with their timestamps and status, but
-- their delay columns are NULL, so they do not count towards punctuality.
--
-- Idempotent: DELETE + INSERT for the given operating day.
-- The %(betriebstag)s parameter is the operating day in DD.MM.YYYY format.

DELETE FROM public.fact_stop_event
WHERE betriebstag = TO_DATE(%(betriebstag)s, 'DD.MM.YYYY');

INSERT INTO public.fact_stop_event (
    betriebstag,
    fahrt_bezeichner,
    betreiber_abk,
    produkt_id,
    linien_text,
    bpuic,
    stop_id,
    haltestellen_name,
    ankunftszeit,
    an_prognose,
    an_prognose_status,
    abfahrtszeit,
    ab_prognose,
    ab_prognose_status,
    arrival_delay_seconds,
    departure_delay_seconds,
    is_on_time,
    faellt_aus_tf,
    zusatzfahrt_tf,
    durchfahrt_tf
)
SELECT
    TO_DATE(r.betriebstag, 'DD.MM.YYYY')                          AS betriebstag,
    r.fahrt_bezeichner,
    r.betreiber_abk,
    r.produkt_id,
    r.linien_text,
    r.bpuic,
    r.stop_id,
    r.haltestellen_name,
    -- Parse arrival times (may be DD.MM.YYYY HH24:MI or DD.MM.YYYY HH24:MI:SS)
    CASE
        WHEN r.ankunftszeit ~ '^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}:\d{2}$'
            THEN TO_TIMESTAMP(r.ankunftszeit, 'DD.MM.YYYY HH24:MI:SS')
        WHEN r.ankunftszeit ~ '^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}$'
            THEN TO_TIMESTAMP(r.ankunftszeit, 'DD.MM.YYYY HH24:MI')
        ELSE NULL
    END                                                             AS ankunftszeit,
    CASE
        WHEN r.an_prognose ~ '^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}:\d{2}$'
            THEN TO_TIMESTAMP(r.an_prognose, 'DD.MM.YYYY HH24:MI:SS')
        WHEN r.an_prognose ~ '^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}$'
            THEN TO_TIMESTAMP(r.an_prognose, 'DD.MM.YYYY HH24:MI')
        ELSE NULL
    END                                                             AS an_prognose,
    r.an_prognose_status,
    CASE
        WHEN r.abfahrtszeit ~ '^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}:\d{2}$'
            THEN TO_TIMESTAMP(r.abfahrtszeit, 'DD.MM.YYYY HH24:MI:SS')
        WHEN r.abfahrtszeit ~ '^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}$'
            THEN TO_TIMESTAMP(r.abfahrtszeit, 'DD.MM.YYYY HH24:MI')
        ELSE NULL
    END                                                             AS abfahrtszeit,
    CASE
        WHEN r.ab_prognose ~ '^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}:\d{2}$'
            THEN TO_TIMESTAMP(r.ab_prognose, 'DD.MM.YYYY HH24:MI:SS')
        WHEN r.ab_prognose ~ '^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}$'
            THEN TO_TIMESTAMP(r.ab_prognose, 'DD.MM.YYYY HH24:MI')
        ELSE NULL
    END                                                             AS ab_prognose,
    r.ab_prognose_status,
    -- Arrival delay in seconds (AN_PROGNOSE - ANKUNFTSZEIT), measured times only
    CASE
        WHEN r.an_prognose_status = 'REAL'
             AND r.an_prognose ~ '^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}'
             AND r.ankunftszeit ~ '^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}'
            THEN EXTRACT(EPOCH FROM (
                CASE
                    WHEN r.an_prognose ~ ':\d{2}$' AND LENGTH(r.an_prognose) = 19
                        THEN TO_TIMESTAMP(r.an_prognose, 'DD.MM.YYYY HH24:MI:SS')
                    ELSE TO_TIMESTAMP(r.an_prognose, 'DD.MM.YYYY HH24:MI')
                END
                -
                CASE
                    WHEN r.ankunftszeit ~ ':\d{2}$' AND LENGTH(r.ankunftszeit) = 19
                        THEN TO_TIMESTAMP(r.ankunftszeit, 'DD.MM.YYYY HH24:MI:SS')
                    ELSE TO_TIMESTAMP(r.ankunftszeit, 'DD.MM.YYYY HH24:MI')
                END
            ))::INTEGER
        ELSE NULL
    END                                                             AS arrival_delay_seconds,
    -- Departure delay in seconds (AB_PROGNOSE - ABFAHRTSZEIT), measured times only
    CASE
        WHEN r.ab_prognose_status = 'REAL'
             AND r.ab_prognose ~ '^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}'
             AND r.abfahrtszeit ~ '^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}'
            THEN EXTRACT(EPOCH FROM (
                CASE
                    WHEN r.ab_prognose ~ ':\d{2}$' AND LENGTH(r.ab_prognose) = 19
                        THEN TO_TIMESTAMP(r.ab_prognose, 'DD.MM.YYYY HH24:MI:SS')
                    ELSE TO_TIMESTAMP(r.ab_prognose, 'DD.MM.YYYY HH24:MI')
                END
                -
                CASE
                    WHEN r.abfahrtszeit ~ ':\d{2}$' AND LENGTH(r.abfahrtszeit) = 19
                        THEN TO_TIMESTAMP(r.abfahrtszeit, 'DD.MM.YYYY HH24:MI:SS')
                    ELSE TO_TIMESTAMP(r.abfahrtszeit, 'DD.MM.YYYY HH24:MI')
                END
            ))::INTEGER
        ELSE NULL
    END                                                             AS departure_delay_seconds,
    -- On-time flag: arrival delay < 180 seconds (3 minutes, SBB definition),
    -- measured times only (same condition as arrival_delay_seconds)
    CASE
        WHEN r.an_prognose_status = 'REAL'
             AND r.an_prognose ~ '^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}'
             AND r.ankunftszeit ~ '^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}'
            THEN (
                EXTRACT(EPOCH FROM (
                    CASE
                        WHEN r.an_prognose ~ ':\d{2}$' AND LENGTH(r.an_prognose) = 19
                            THEN TO_TIMESTAMP(r.an_prognose, 'DD.MM.YYYY HH24:MI:SS')
                        ELSE TO_TIMESTAMP(r.an_prognose, 'DD.MM.YYYY HH24:MI')
                    END
                    -
                    CASE
                        WHEN r.ankunftszeit ~ ':\d{2}$' AND LENGTH(r.ankunftszeit) = 19
                            THEN TO_TIMESTAMP(r.ankunftszeit, 'DD.MM.YYYY HH24:MI:SS')
                        ELSE TO_TIMESTAMP(r.ankunftszeit, 'DD.MM.YYYY HH24:MI')
                    END
                )) < 180
            )
        ELSE NULL
    END                                                             AS is_on_time,
    COALESCE(LOWER(r.faellt_aus_tf) = 'true', FALSE)               AS faellt_aus_tf,
    COALESCE(LOWER(r.zusatzfahrt_tf) = 'true', FALSE)              AS zusatzfahrt_tf,
    FALSE                                                           AS durchfahrt_tf
FROM staging.raw_stop_event r
WHERE r.betriebstag = %(betriebstag)s
  AND LOWER(COALESCE(r.durchfahrt_tf, '')) != 'true';
