-- dq_schema.sql
-- Tables for data-quality bookkeeping. Idempotent (IF NOT EXISTS): executed by
-- the ingestion script and the DQ runner on every run, so existing Postgres
-- volumes get these tables without `docker compose down -v`.

-- ---------------------------------------------------------------------------
-- staging.ingest_run_log
-- Grain: one operating day (latest ingestion run wins).
-- Written by src/ingestion/ingest.py in the same transaction as the staging
-- load, so the log always describes what is currently in staging.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.ingest_run_log (
    betriebstag      DATE PRIMARY KEY,
    file_name        TEXT NOT NULL,
    file_rows        INTEGER NOT NULL,   -- data lines in the CSV (excl. header)
    bad_lines        INTEGER NOT NULL,   -- wrong field count, quarantined + skipped
    quarantine_path  TEXT,               -- NULL when bad_lines = 0
    malformed_rows   INTEGER NOT NULL,   -- parsed, but BPUIC or BETRIEBSTAG empty
    loaded_rows      INTEGER NOT NULL,   -- rows COPY'd into staging.raw_stop_event
    loaded_at        TIMESTAMP NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------------------
-- public.dq_check_result
-- Grain: one check x one operating day (latest run wins).
-- Written by src/dq/run_checks.py. Queryable from Grafana.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.dq_check_result (
    betriebstag  DATE NOT NULL,
    layer        TEXT NOT NULL,          -- 'fact' or 'mart' (= DAG task that ran it)
    check_name   TEXT NOT NULL,
    value        NUMERIC,                -- NULL when the check was skipped
    status       TEXT NOT NULL CHECK (status IN ('pass', 'warn', 'fail', 'skip')),
    rule         TEXT NOT NULL,          -- human-readable thresholds
    description  TEXT NOT NULL,
    checked_at   TIMESTAMP NOT NULL DEFAULT NOW(),
    PRIMARY KEY (betriebstag, check_name)
);
