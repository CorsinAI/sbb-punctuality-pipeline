# Architecture v0.2

## Changes since v0.1

| What changed | Why |
|---|---|
| Data source: switched from Ist-Daten v1 to **v2** (`ist-daten-v2`) | v1 was discontinued in early 2026. v2 adds foreign stops and SLOID. |
| Added **CKAN API** discovery step before download | Each daily file has a random resource UUID; we cannot construct URLs from a date alone. The API lets us look up the right resource programmatically. |
| Chose **Apache Airflow** (LocalExecutor) as orchestrator | Industry-standard, team familiarity, well-documented backfill CLI (`airflow dags backfill`). Trade-off: heavier Docker footprint than Dagster, but wider community support and a known quantity for the oral defence. |
| Added **BPUIC normalisation** layer | v2 BPUIC values can be 7-digit, 9-digit (7 + 2 track digits), or SLOID format. We normalise to 7-digit `stop_id` before filtering. |
| Replaced dim tables with a simpler **staging → fact → mart** flow | For the midterm, dimensions (stop, line) are denormalised into the fact table. This avoids extra complexity; dimensions can be split out for the final milestone if needed. |
| Made the flow **staging → fact → mart** explicit (3-step DAG) | Clearer lineage, easier debugging: each step is idempotent and can be rerun independently. |

## Flow

```mermaid
flowchart LR
    subgraph Generation
        A[opentransportdata.swiss<br/>Ist-Daten v2 CSV, daily]
    end

    subgraph Ingestion
        B[CKAN API: discover URL]
        C[Download + verify MD5/size]
        D[Validate header columns]
        E[Chunk-read, normalise BPUIC,<br/>filter by stop list]
        F[COPY into staging]
    end

    subgraph Storage
        G[(data/raw/<br/>landing folder)]
        H[(PostgreSQL<br/>staging.raw_stop_event)]
        I[(PostgreSQL<br/>fact_stop_event)]
        J[(PostgreSQL<br/>mart_punctuality)]
    end

    subgraph Transformation
        K[Parse timestamps,<br/>compute delays]
        L[Aggregate by<br/>stop × line × hour × day]
    end

    subgraph Serving
        M[Analyst SQL queries]
    end

    A --> B --> C --> G
    C --> D --> E --> F --> H
    H --> K --> I
    I --> L --> J
    J --> M

    O[Airflow<br/>daily 06:00 CET<br/>previous day] -.-> B
    O -.-> K
    O -.-> L

    classDef local fill:#e8f4ea,stroke:#4a7c59
    class G,H,I,J local
```

## Table grains

| Table | Grain | Description |
|---|---|---|
| `staging.raw_stop_event` | `(betriebstag, fahrt_bezeichner, stop_id)` | Raw filtered landing zone, text types |
| `public.fact_stop_event` | `(betriebstag, fahrt_bezeichner, stop_id)` | Cleaned, typed, with computed delays |
| `public.mart_punctuality` | `(betriebstag, stop_id, linien_text, hour_of_day)` | Pre-aggregated for analyst queries |

## Design decisions

**Incremental daily batch.** We load one operating day per run, not the full
history. This matches how the source publishes data (one day at a time) and
keeps daily runs fast. History is backfilled separately.

**Idempotency.** Every step (staging load, fact transform, mart transform)
uses DELETE + INSERT for the operating day inside a transaction. Re-running
a date replaces that day's data without creating duplicates.

**COPY-based loading.** Raw CSV rows are loaded via PostgreSQL `COPY`
(chunked in-memory buffers) instead of row-by-row INSERT. This is ~10x
faster for the ~10-50k rows per day after filtering.

**Filter early.** The full daily CSV is ~620 MB / millions of rows covering
all of Switzerland. We filter to our 25-stop Central Switzerland list during
ingestion, before loading. This reduces staging volume by ~99%.

**Orchestrator: Airflow with LocalExecutor.** Airflow is heavier than
Dagster or Prefect (separate webserver + scheduler containers), but it is
the industry standard, has a well-documented backfill CLI, and both team
members can explain it. LocalExecutor avoids the need for Celery/Redis.

**Schedule: 06:00 Europe/Zurich.** The source publishes yesterday's file at
~05:10. Running at 06:00 gives a 50-minute buffer. If the file is not yet
available, Airflow retries 3 times with a 10-minute delay.

## Open questions (final milestone)

- Archive download for dates outside the CKAN ~7-week rolling window.
- GCS data lake for raw files (Terraform).
- BigQuery as warehouse (partitioning by `betriebstag`, clustering by
  `stop_id`).
- Split out dim_stop and dim_line from the denormalised fact table.
