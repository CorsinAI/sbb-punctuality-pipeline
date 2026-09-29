# Architecture v0.1

## Flow

```mermaid
flowchart LR
    subgraph Generation
        A[opentransportdata.swiss<br/>Ist-Daten CSV, daily]
    end

    subgraph Ingestion
        B[Download daily file]
        C[Filter to stop list<br/>by BPUIC]
    end

    subgraph Storage
        D[(Local landing folder)]
        E[(GCS data lake<br/>raw, untouched)]
        F[(PostgreSQL<br/>midterm)]
        G[(BigQuery<br/>final)]
    end

    subgraph Transformation
        H[fact_stop_event]
        I[dim_stop / dim_line]
        J[mart_punctuality]
    end

    subgraph Serving
        K[Analyst queries]
    end

    A --> B --> D --> E
    D --> C --> F
    E --> C --> G
    F --> H
    G --> H
    H --> I --> J
    J --> K

    O[Orchestrator<br/>daily incremental batch] -.-> B
    O -.-> C
    O -.-> H
    O -.-> J

    classDef local fill:#e8f4ea,stroke:#4a7c59
    classDef cloud fill:#e8eef7,stroke:#3a5a9c
    class D,F local
    class E,G cloud
```

- **Local path** (midterm): landing folder → PostgreSQL, run via Docker
  Compose, orchestrated locally.
- **Cloud path** (final): GCS data lake → BigQuery, provisioned via
  Terraform.
- The orchestrator spans the whole pipeline (ingestion through
  transformation) in both paths; see [Orchestrator](#orchestrator) below.

## Design decisions

**Incremental vs. full load.** We load one operating day per run
(incremental), not the full history on every run. History is backfilled
separately from the monthly archives. This matches how the source publishes
data (one day at a time) and keeps daily runs fast and cheap.

**Idempotency.** A rerun of a given operating day replaces that day's data
rather than appending to it. This lets us safely retry failed or late loads
without creating duplicates, and lets us reprocess a day if we later find a
bug in a transformation.

**Storage choice by workload.** Raw files are kept untouched in a data lake
(local folder, then GCS) because they are the immutable source of truth and
we may need to reprocess them later with different filters or logic.
Curated, filtered, and aggregated tables live in a queryable warehouse
(PostgreSQL for the midterm, BigQuery for the final) because that workload
needs fast SQL access, not raw file storage.

## Orchestrator

**To be decided.** Options to compare before the midterm:

- **Apache Airflow** — mature, widely used, steeper setup.
- **Dagster** — asset-based model, fits our fact/dim/mart structure well.
- **Prefect** — lighter-weight, Python-native.
- **Cron + custom scripts** — simplest, but weaker built-in retry/backfill
  support.

Decision criteria: ease of local Docker Compose setup, built-in support for
reruns and backfills (required per the midterm rubric), and team familiarity.

## Open questions

- TODO: which orchestrator do we pick, and why (see above)?
- TODO: exact stop list (which `BPUIC` values define "Central Switzerland"
  routes of interest)?
- TODO: how do we handle `AN_PROGNOSE_STATUS` / `AB_PROGNOSE_STATUS` values
  that indicate an unreliable or missing prediction?
- TODO: partitioning and clustering strategy for BigQuery (final milestone).
- TODO: what data-quality checks do we run, and where (raw layer vs.
  curated layer)?
