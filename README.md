# On Time? — Swiss Public Transport Punctuality Pipeline

**Team [On Time]** — [], []
Module: 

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
CKAN API → Download CSV → Validate → Quarantine bad lines → Filter by stop list
  → COPY to staging
  → Transform to fact_stop_event (parse timestamps, compute delays)
  → DQ checks on staging + fact (a failure stops the run here)
  → Aggregate to mart_punctuality (stop × line × hour × day)
  → DQ checks on the mart
  → (optional, GCP) raw CSV → GCS bucket, fact + mart → BigQuery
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
| `staging.ingest_run_log` | `(betriebstag)` | File lines, quarantined bad lines and loaded rows per ingestion |
| `public.dq_check_result` | `(betriebstag, check_name)` | Result of every data-quality check |

### Data quality

Two DAG tasks run SQL checks (`src/dq/run_checks.py`) for each operating day:

- `dq_fact` (after `transform_fact`, before `transform_mart`): bad-line share,
  volume vs. the previous 7 days, missing stops, duplicates, invalid timestamps
  and delays, staging/fact consistency.
- `dq_mart` (after `transform_mart`): mart totals match the fact table, value
  ranges, freshness.

Each check returns `pass`, `warn`, `fail` or `skip`. A `fail` fails the
Airflow run; because `dq_fact` runs before the mart, bad data does not reach
the mart or Grafana. CSV lines with a wrong field count are not loaded but
saved to `data/quarantine/<date>_bad_lines.csv`. Details and thresholds:
[docs/architecture.md](docs/architecture.md#data-quality).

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

## Cloud setup (GCP, Terraform)

The cloud resources (GCS bucket for raw files, BigQuery dataset with
partitioned and clustered tables, service account for Airflow) are defined in
[infra/terraform/](infra/terraform/). The local stack above runs without them.

Requirements: a GCP project with billing enabled (the free trial works),
[Terraform](https://developer.hashicorp.com/terraform/install) ≥ 1.5 and the
[gcloud CLI](https://cloud.google.com/sdk/docs/install).

```bash
# 1. Log in (Terraform uses these application-default credentials)
gcloud auth login
gcloud auth application-default login

# 2. Configure and create the resources
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars   # set project_id
terraform init
terraform plan
terraform apply

# 3. Create a key for the pipeline service account (secrets/ is git-ignored).
#    Not done in Terraform: the key would end up in plain text in the state.
gcloud iam service-accounts keys create ../../secrets/gcp-key.json \
  --iam-account="$(terraform output -raw pipeline_service_account)"
terraform output   # values for step 4
```

```bash
# 4. Switch on the cloud tasks: in .env (repo root) set
#      GCP_ENABLED=true
#      GCP_PROJECT_ID=<project_id>
#      GCS_BUCKET=<bucket_name from terraform output>
#      BQ_DATASET=sbb_punctuality
#    then recreate the Airflow containers so they pick up the new values:
cd ../..
docker compose up -d
```

With `GCP_ENABLED=false` (the default) the tasks `upload_raw_gcs` and
`load_bigquery` show as *skipped* and the pipeline runs locally as before.

Verify in BigQuery that both tables are partitioned by `betriebstag` and
clustered by `stop_id, linien_text`:

```bash
bq show --format=prettyjson <project_id>:sbb_punctuality.fact_stop_event \
  | grep -A4 -E '"timePartitioning"|"clustering"'
```

After a DAG run with the cloud path enabled, check the loaded day and the raw
file (replace the date):

```bash
bq query --use_legacy_sql=false \
  'SELECT betriebstag, COUNT(*) AS rows FROM sbb_punctuality.fact_stop_event
   WHERE betriebstag = "2026-12-07" GROUP BY betriebstag'
gcloud storage ls "gs://<bucket_name>/raw/ist-daten/betriebstag=2026-12-07/"
```

To remove everything again: set `allow_destroy = true` in `terraform.tfvars`,
run `terraform apply`, then `terraform destroy`.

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

### 3. Data-quality results for the latest day

```sql
SELECT layer, check_name, status, value, rule
FROM public.dq_check_result
WHERE betriebstag = (SELECT MAX(betriebstag) FROM public.dq_check_result)
ORDER BY layer, check_name;
```

All checks should be `pass` (a `warn` on `freshness_days` is expected when the
newest loaded day is older than 2 days). To rerun the checks for one day
without re-ingesting:

```bash
docker compose exec airflow-scheduler \
  python /opt/airflow/src/dq/run_checks.py --date 2026-10-23 --layer fact
```

### 4. Ingestion log (bad lines per file)

```sql
SELECT betriebstag, file_rows, bad_lines, malformed_rows, loaded_rows, quarantine_path
FROM staging.ingest_run_log
ORDER BY betriebstag;
```

### 5. Sample from the mart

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

### Unit tests

The tests need no Docker, database or network (Python ≥ 3.11):

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
python -m pytest tests
```

They cover BPUIC normalisation, header validation, the bad-line quarantine
(including that its line numbers make pandas skip exactly the bad lines), the
DQ threshold logic and check catalogue, and the GCP export helpers (including
that every BigQuery column exists in the Postgres table it is loaded from).

## Repo structure

```
.
├── README.md
├── docker-compose.yml          # PostgreSQL + Airflow (webserver, scheduler)
├── Dockerfile                  # Airflow image with Python dependencies
├── requirements.txt
├── requirements-dev.txt        # + pytest, for the unit tests
├── .env.example                # Environment variable template
├── dags/
│   └── ingest_daily.py         # Airflow DAG: download → staging → fact → DQ → mart → DQ
├── src/
│   ├── ingestion/
│   │   └── ingest.py           # Batch ingestion script (CKAN discovery, download,
│   │                           #   bad-line quarantine, BPUIC normalisation, COPY load)
│   ├── dq/
│   │   └── run_checks.py       # Data-quality checks (fact and mart layer)
│   └── cloud/
│       └── gcp_export.py       # Raw file → GCS, fact/mart → BigQuery (if GCP_ENABLED)
├── sql/
│   ├── init_db.sql             # DDL: creates databases, schemas, tables
│   ├── dq_schema.sql           # DDL: ingest_run_log, dq_check_result (idempotent)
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
│   ├── raw/                    # Downloaded CSV files
│   └── quarantine/             # CSV lines with a wrong field count, per day
├── secrets/                    # gcp-key.json goes here (git-ignored, mounted read-only)
├── infra/
│   └── terraform/              # GCS bucket, BigQuery dataset + tables, service account
│       └── schemas/            # BigQuery table schemas (JSON)
└── tests/                      # pytest unit tests (ingestion, DQ, GCP export)
```

## Known limitations

- **CKAN rolling window**: only the last ~7 weeks of daily files are available
  via the CKAN API. Older dates require the monthly ZIP archive at
  `archive.opentransportdata.swiss`, which is not yet implemented.
- **Raw file size**: each daily CSV is ~600-700 MB on disk. A 3-day backfill
  needs ~2 GB of free disk space in `data/raw/`.
- **Malformed rows**: the 2026-10-12 file has broken rows (missing line
  breaks). These lines are quarantined and not loaded; if they exceed 0.1 % of
  the file, the `dq_fact` check `bad_line_pct` fails the run. Do not use this
  date for initial testing.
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
