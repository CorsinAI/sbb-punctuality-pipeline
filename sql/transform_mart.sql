-- transform_mart.sql
-- Grain: (betriebstag, stop_id, linien_text, hour_of_day)
-- Aggregates public.fact_stop_event → public.mart_punctuality for one operating day.
--
-- Design decision: the hour is derived from COALESCE(ankunftszeit, abfahrtszeit)
-- so that origin stops (which have no arrival time, only a departure) are not
-- dropped. Delay statistics are computed only where a measured arrival time
-- exists (see transform_fact.sql). Cancellations are counted separately and do not contribute to
-- delay averages.
--
-- Idempotent: DELETE + INSERT for the given operating day.

DELETE FROM public.mart_punctuality
WHERE betriebstag = %(betriebstag_date)s;

INSERT INTO public.mart_punctuality (
    betriebstag,
    stop_id,
    haltestellen_name,
    linien_text,
    hour_of_day,
    total_trips,
    on_time_trips,
    trips_with_delay,
    on_time_pct,
    avg_delay_seconds,
    cancelled_trips
)
SELECT
    f.betriebstag,
    f.stop_id,
    -- Pick any stop name (they are all the same for a given stop_id)
    MIN(f.haltestellen_name)                                AS haltestellen_name,
    f.linien_text,
    EXTRACT(HOUR FROM COALESCE(f.ankunftszeit, f.abfahrtszeit))::SMALLINT
                                                            AS hour_of_day,
    COUNT(*)                                                AS total_trips,
    -- On-time: only count non-cancelled trips that have delay info
    COUNT(*) FILTER (WHERE f.is_on_time = TRUE AND f.faellt_aus_tf = FALSE)
                                                            AS on_time_trips,
    -- Denominator for on_time_pct. Stored so dashboards can re-aggregate
    -- percentages across days/stops/lines correctly (origin stops have no
    -- arrival, so total_trips - cancelled_trips would overstate it).
    COUNT(*) FILTER (WHERE f.is_on_time IS NOT NULL AND f.faellt_aus_tf = FALSE)
                                                            AS trips_with_delay,
    -- On-time percentage: among non-cancelled trips with delay data
    CASE
        WHEN COUNT(*) FILTER (WHERE f.is_on_time IS NOT NULL AND f.faellt_aus_tf = FALSE) > 0
        THEN ROUND(
            100.0
            * COUNT(*) FILTER (WHERE f.is_on_time = TRUE AND f.faellt_aus_tf = FALSE)
            / COUNT(*) FILTER (WHERE f.is_on_time IS NOT NULL AND f.faellt_aus_tf = FALSE),
            2
        )
        ELSE NULL
    END                                                     AS on_time_pct,
    -- Average delay: only non-cancelled trips with a computed delay
    ROUND(
        AVG(f.arrival_delay_seconds) FILTER (WHERE f.faellt_aus_tf = FALSE AND f.arrival_delay_seconds IS NOT NULL),
        2
    )                                                       AS avg_delay_seconds,
    COUNT(*) FILTER (WHERE f.faellt_aus_tf = TRUE)          AS cancelled_trips
FROM public.fact_stop_event f
WHERE f.betriebstag = %(betriebstag_date)s
  AND COALESCE(f.ankunftszeit, f.abfahrtszeit) IS NOT NULL
GROUP BY f.betriebstag, f.stop_id, f.linien_text,
         EXTRACT(HOUR FROM COALESCE(f.ankunftszeit, f.abfahrtszeit));
