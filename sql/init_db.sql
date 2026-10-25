-- init_db.sql
-- Runs once on first PostgreSQL start (mounted into /docker-entrypoint-initdb.d/).
-- Creates both databases and the schema for the data warehouse.

-- The default database (POSTGRES_DB = sbb_punctionality) is created automatically.
-- Create the Airflow metadata database on the same instance.
CREATE DATABASE airflow;

-- Now set up the data warehouse schema in sbb_punctionality.
-- (We are already connected to POSTGRES_DB.)

CREATE SCHEMA IF NOT EXISTS staging;

-- ---------------------------------------------------------------------------
-- staging.raw_stop_event
-- Grain: one journey x one stop x one operating day
--        (betriebstag, fahrt_bezeichner, stop_id)
-- Raw filtered landing zone. Types are kept close to CSV strings; parsing
-- happens in the staging-to-fact transformation.
-- ---------------------------------------------------------------------------
CREATE TABLE staging.raw_stop_event (
    betriebstag         TEXT NOT NULL,          -- DD.MM.YYYY
    fahrt_bezeichner    TEXT NOT NULL,
    betreiber_id        TEXT,
    betreiber_abk       TEXT,
    betreiber_name      TEXT,
    produkt_id          TEXT,
    linien_id           TEXT,
    linien_text         TEXT,
    umlauf_id           TEXT,
    verkehrsmittel_text TEXT,
    zusatzfahrt_tf      TEXT,
    faellt_aus_tf       TEXT,
    bpuic               TEXT NOT NULL,          -- original value from CSV
    stop_id             INTEGER NOT NULL,       -- normalised 7-digit stop ID
    haltestellen_name   TEXT,
    ankunftszeit        TEXT,
    an_prognose         TEXT,
    an_prognose_status  TEXT,
    abfahrtszeit        TEXT,
    ab_prognose         TEXT,
    ab_prognose_status  TEXT,
    durchfahrt_tf       TEXT,
    sloid               TEXT,
    loaded_at           TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_raw_stop_event_betriebstag ON staging.raw_stop_event (betriebstag);
CREATE INDEX idx_raw_stop_event_stop_id ON staging.raw_stop_event (stop_id);

-- ---------------------------------------------------------------------------
-- public.fact_stop_event
-- Grain: one journey x one stop x one operating day
--        (betriebstag, fahrt_bezeichner, stop_id)
-- Cleaned and typed. Adds computed delay columns.
-- ---------------------------------------------------------------------------
CREATE TABLE public.fact_stop_event (
    betriebstag             DATE NOT NULL,
    fahrt_bezeichner        TEXT NOT NULL,
    betreiber_abk           TEXT,
    produkt_id              TEXT,
    linien_text             TEXT,
    bpuic                   TEXT NOT NULL,
    stop_id                 INTEGER NOT NULL,
    haltestellen_name       TEXT,
    ankunftszeit            TIMESTAMP,
    an_prognose             TIMESTAMP,
    an_prognose_status      TEXT,
    abfahrtszeit            TIMESTAMP,
    ab_prognose             TIMESTAMP,
    ab_prognose_status      TEXT,
    arrival_delay_seconds   INTEGER,            -- AN_PROGNOSE - ANKUNFTSZEIT in seconds
    departure_delay_seconds INTEGER,            -- AB_PROGNOSE - ABFAHRTSZEIT in seconds
    is_on_time              BOOLEAN,            -- arrival_delay < 180s (SBB definition)
    faellt_aus_tf           BOOLEAN NOT NULL DEFAULT FALSE,
    zusatzfahrt_tf          BOOLEAN NOT NULL DEFAULT FALSE,
    durchfahrt_tf           BOOLEAN NOT NULL DEFAULT FALSE,
    loaded_at               TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_fact_stop_event_betriebstag ON public.fact_stop_event (betriebstag);
CREATE INDEX idx_fact_stop_event_stop_id ON public.fact_stop_event (stop_id);

-- ---------------------------------------------------------------------------
-- public.mart_punctuality
-- Grain: one stop x one line x one hour x one operating day
--        (betriebstag, stop_id, linien_text, hour_of_day)
-- Pre-aggregated for analyst queries.
-- ---------------------------------------------------------------------------
CREATE TABLE public.mart_punctuality (
    betriebstag         DATE NOT NULL,
    stop_id             INTEGER NOT NULL,
    haltestellen_name   TEXT,
    linien_text         TEXT NOT NULL,
    hour_of_day         SMALLINT NOT NULL,      -- 0..23
    total_trips         INTEGER NOT NULL,
    on_time_trips       INTEGER NOT NULL,
    trips_with_delay    INTEGER NOT NULL DEFAULT 0, -- non-cancelled trips with delay data (on_time_pct denominator)
    on_time_pct         NUMERIC(5,2),
    avg_delay_seconds   NUMERIC(10,2),
    cancelled_trips     INTEGER NOT NULL DEFAULT 0,
    loaded_at           TIMESTAMP DEFAULT NOW()
);

CREATE INDEX idx_mart_punctuality_betriebstag ON public.mart_punctuality (betriebstag);
CREATE INDEX idx_mart_punctuality_stop_id ON public.mart_punctuality (stop_id);
