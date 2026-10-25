# On Time? — Swiss Public Transport Punctuality Pipeline

**Team [On Time]** — [Corsin Hidber], [Sven Rudbog]
Module: DENG HS26, HSLU

## Overview

"On Time?" is a batch data pipeline that turns Switzerland's public-transport
"Ist-Daten" (actual arrival/departure data) into curated tables an analyst can
query to answer punctuality questions for commuters in Central Switzerland.

## Problem and user

Commuters travelling into Lucerne (e.g. from Sursee, Zug, or Olten) want to
know which connections are actually reliable, not just which ones are
scheduled fastest. The direct user of this data product is an **analyst**
who queries curated tables and answers questions such as:

- Which departure time gives the most reliable connection on a given route?
- At which stops and hours do delays and cancellations cluster?
- How is punctuality trending over time?

See [docs/use_case.md](docs/use_case.md) for the full problem statement.

## Data source

We use the **Ist-Daten v2** feed published by
[opentransportdata.swiss](https://opentransportdata.swiss). One CSV per
operating day, semicolon-delimited, UTF-8 encoded. ~620 MB / millions of rows
per day covering all Swiss public transport. We filter to 25 Central
Switzerland stops during ingestion.

- Daily files: discovered via the CKAN API at `data.opentransportdata.swiss`
- Historical backfill: monthly ZIP archives at `archive.opentransportdata.swiss`
  (not yet implemented)
- Licence: [opentransportdata.swiss terms of use](https://opentransportdata.swiss/en/terms-of-use/)

See [docs/data_source.md](docs/data_source.md) for full schema and details.

## Architecture v0.2

The pipeline runs as a daily batch in Docker Compose:

```
CKAN API → Download CSV → Validate → Filter by stop list → COPY to staging
  → Transform to fact_stop_event (parse timestamps, compute delays)
  → Aggregate to mart_punctuality (stop × line × hour × day)
```

Orchestrated by **Apache Airflow** (LocalExecutor), scheduled at **06:00
Europe/Zurich** daily, processing the **previous day's** data.

See [docs/architecture.md](docs/architecture.md) for the diagram, table
grains, and design decisions.

### Operating-day mapping

The daily run at 06:00 on day D processes day **D-1**. In Airflow terms, the
`data_interval_start` is D-1, which is the operating day whose file was
published at ~05:10 on day D. This means:

- A run on 2026-10-20 at 06:00 processes the file for 2026-10-19.
- A backfill for `--start-date 2026-10-18 --end-date 2026-10-19` processes
  both 2026-10-18 and 2026-10-19.

### Table grains

| Table | Grain | Description |
|---|---|---|
| `staging.raw_stop_event` | `(betriebstag, fahrt_bezeichner, stop_id)` | Raw filtered data, text types |
| `public.fact_stop_event` | `(betriebstag, fahrt_bezeichner, stop_id)` | Cleaned, typed, with delay columns |
| `public.mart_punctuality` | `(betriebstag, stop_id, linien_text, hour_of_day)` | Pre-aggregated for analyst queries |

## Prerequisites

- **Docker** and **Docker Compose** (v2)
- Docker Desktop: allocate at least **4 GB RAM** (Settings → Resources)
- A free **CKAN API token** from [opentransportdata.swiss](https://opentransportdata.swiss)

## Setup

```bash
# 1. Clone the repo
git clone <repo-url>
cd sbb-punctuality-pipeline

# 2. Create .env from the example and fill in your CKAN token
cp .env.example .env
# Edit .env: set CKAN_API_TOKEN=<your-token>

# 3. Start all services
docker compose up -d --build

# 4. Wait for Airflow to initialise (~30-60s), then open the UI
#    Airflow: http://localhost:8080  (admin / admin)
#    Grafana: http://localhost:3000  (admin / admin, Postgres datasource preconfigured)
```

If a host port is already in use, override it in `.env` with
`POSTGRES_HOST_PORT`, `AIRFLOW_HOST_PORT` or `GRAFANA_HOST_PORT`.

## Execution

### Run for a specific operating day

To process a specific operating day (e.g. 2026-10-23), use `airflow dags test`
with the scheduled run time of the *following* day (06:00 Europe/Zurich). A
manual run processes the interval that ends at that time, i.e. the previous day:

```bash
# Process operating day 2026-10-23
docker compose exec airflow-scheduler \
  airflow dags test ingest_daily 2026-10-24T06:00:00+02:00
```

Always pass the full time `T06:00:00+02:00` (`+01:00` in winter time). A bare
date such as `2026-10-24` is not aligned with the schedule, and Airflow then
falls back one more interval (it would process 2026-10-22).

### Backfill a date range

To process operating days 2026-10-18 and 2026-10-19:

```bash
docker compose exec airflow-scheduler \
  airflow dags backfill \
    --start-date 2026-10-18T06:00:00+02:00 \
    --end-date 2026-10-19T06:00:00+02:00 \
    ingest_daily
```

Unlike `dags test`, the backfill creates regular scheduled runs: one per day
in `[start_date, end_date]` (both inclusive), and each run processes the day of
its own logical date (`data_interval_start`). Add `--dry-run` to list the runs
without executing them.

## Verification

Connect to PostgreSQL to run these queries:

```bash
docker compose exec postgres psql -U sbb -d sbb_punctionality
```

### 1. Row count per operating day

```sql
SELECT betriebstag, COUNT(*) AS rows
FROM public.fact_stop_event
GROUP BY betriebstag
ORDER BY betriebstag;
```

### 2. Duplicate check on fact grain (must return 0 rows)

```sql
SELECT betriebstag, fahrt_bezeichner, stop_id, COUNT(*)
FROM public.fact_stop_event
GROUP BY betriebstag, fahrt_bezeichner, stop_id
HAVING COUNT(*) > 1
LIMIT 10;
```

### 3. Sample from the mart

```sql
SELECT
    betriebstag,
    haltestellen_name,
    linien_text,
    hour_of_day,
    total_trips,
    on_time_pct,
    avg_delay_seconds,
    cancelled_trips
FROM public.mart_punctuality
WHERE haltestellen_name ILIKE '%Luzern%'
  AND hour_of_day BETWEEN 7 AND 9
ORDER BY betriebstag, linien_text, hour_of_day
LIMIT 20;
```

## Repo structure

```
.
├── README.md
├── docker-compose.yml          # PostgreSQL + Airflow (webserver, scheduler)
├── Dockerfile                  # Airflow image with Python dependencies
├── requirements.txt
├── .env.example                # Environment variable template
├── dags/
│   └── ingest_daily.py         # Airflow DAG: download → staging → fact → mart
├── src/
│   └── ingestion/
│       └── ingest.py           # Batch ingestion script (CKAN discovery, download,
│                               #   BPUIC normalisation, chunked COPY load)
├── sql/
│   ├── init_db.sql             # DDL: creates databases, schemas, tables
│   ├── transform_fact.sql      # staging → fact_stop_event
│   └── transform_mart.sql      # fact → mart_punctuality
├── seeds/
│   └── stops_central_ch.csv    # 25 Central Switzerland stops (stop_id, name, corridor)
├── docs/
│   ├── use_case.md
│   ├── data_source.md
│   ├── architecture.md         # Architecture v0.2 diagram + decisions
│   └── backlog.md
├── data/                       # Local landing zone (git-ignored)
│   └── raw/                    # Downloaded CSV files
├── infra/
│   └── terraform/              # (final milestone)
└── tests/                      # (future)
```

## Known limitations

- **CKAN rolling window**: only the last ~7 weeks of daily files are available
  via the CKAN API. Older dates require the monthly ZIP archive at
  `archive.opentransportdata.swiss`, which is not yet implemented.
- **Raw file size**: each daily CSV is ~600-700 MB on disk. A 3-day backfill
  needs ~2 GB of free disk space in `data/raw/`.
- **Malformed rows**: the 2026-10-12 file has broken rows (missing line
  breaks). The ingestion script counts and logs malformed rows but does not
  load them. Do not use this date for initial testing.
- **No archive backfill yet**: the ingestion script only supports dates in the
  CKAN rolling window. Monthly archive support is planned for the final
  milestone.
- **Dimensions denormalised**: stop and line attributes are stored directly in
  the fact table. Separate dim_stop / dim_line tables are deferred to the
  final milestone.
- **Single-node only**: Airflow runs with LocalExecutor (no distributed
  workers). Sufficient for our volume after filtering (~5k rows/day).

## Team and roles

| Person   | Leads                          |
|----------|---------------------------------|
| [Name 1] | Ingestion, orchestration        |
| [Name 2] | Storage, data modelling         |

## Licence

Data: [opentransportdata.swiss terms of use](https://opentransportdata.swiss/en/terms-of-use/)
