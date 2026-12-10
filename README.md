# On Time? Swiss Public Transport Punctuality Pipeline

**Team 13 "On Time"**: Corsin Hidber, Sven Rudbog
Module: Data Engineering (DENG), HS26, HSLU

A daily batch pipeline that turns Switzerland's public "Ist-Daten" (actual arrival and
departure times) into tables that show how punctual trains in Central Switzerland are.

## Problem and user

Commuters to Lucerne (from Sursee, Zug or Olten) can see today's delays, but not which
connections are reliable over time. The direct user is an **analyst** who queries the
final tables to answer:

1. Which lines are most and least punctual at a stop?
2. Which hour of the day is the most reliable for a route?
3. At which stops and hours do delays and cancellations cluster?
4. How does punctuality change over time?

More in [docs/use_case.md](docs/use_case.md).

## Data source

**Ist-Daten v2** from [opentransportdata.swiss](https://opentransportdata.swiss): one CSV
per operating day, ~650 MB and ~2.5 million rows for the whole country. We keep 25 stops
in Central Switzerland, ~5,000 rows per day. Details: [docs/data_source.md](docs/data_source.md).

## Architecture

There are two pipelines. Both run daily at 06:00 (Europe/Zurich) in Apache Airflow and
process the **previous day**.

| DAG | Purpose | Path |
|---|---|---|
| **`cloud_daily`** | **production** | source → Google Cloud Storage → BigQuery |
| `ingest_daily` | local development, no cloud account needed | source → local file → PostgreSQL |

```mermaid
flowchart LR
    SRC[opentransportdata.swiss<br/>daily CSV] -- stream --> LAKE[(GCS data lake<br/>raw CSV)]
    LAKE -- external table --> STG[(stg_stop_event)]
    STG --> FACT[(fact_stop_event)]
    FACT --> DQF{{quality checks}}
    DQF --> MART[(mart_punctuality)]
    MART --> DQM{{quality checks}}
    MART --> U[Analyst: SQL]
    DIM[(dim_stop, dim_line, dim_date)] --- FACT
```

The CSV is streamed directly from the source into the data lake; nothing is stored on the
local disk. All transformations are SQL in BigQuery. If a check fails on the fact table,
the run stops and the mart keeps its previous content.

Diagrams, reasons for each decision and how the design evolved:
[docs/architecture.md](docs/architecture.md).

### BigQuery tables

| Table | Role | One row = |
|---|---|---|
| `raw_ist_daten_ext` | external table over the lake | one line of a source CSV |
| `ref_stops_ext` | external table over the stop list | one stop |
| `stg_stop_event` | staging | one journey × stop × operating day, values as text |
| `fact_stop_event` | **fact** | one journey × stop × operating day, with delays |
| `dim_stop` | **dimension** | one stop |
| `dim_line` | **dimension** | one operator + product + line |
| `dim_date` | **dimension** | one calendar day |
| `mart_punctuality` | aggregate | one stop × line × hour × operating day |
| `dq_check_result` | quality log | one check × operating day |

### Why these transformations

| Step | What it does | Why the use case needs it |
|---|---|---|
| Staging | keeps our 25 stops, removes trains that pass without stopping | 99.8 % of the source is irrelevant for Central Switzerland, and nobody can board a passing train |
| Fact | turns text into times, calculates delays from measured times only | a forecast that was never confirmed would distort the punctuality |
| Fact | keeps cancelled trains and marks them | a cancelled train matters to commuters, but has no delay |
| Dimensions | gives each operator + product + line its own key | different operators use the same line text, for example IR35 |
| Mart | counts per stop, line, hour and day | the analyst asks by stop, line and time of day, without joining the raw data |

"On time" means less than 3 minutes late on arrival (SBB definition), counted only for
measured times.

## Setup

You need:

- **Docker** with Compose v2 and at least 4 GB of memory for Docker
- a free **API token** from [opentransportdata.swiss](https://opentransportdata.swiss)
- for the cloud path: your own **Google Cloud project with billing** (the free trial
  works), the [gcloud CLI](https://cloud.google.com/sdk/docs/install) and
  [Terraform](https://developer.hashicorp.com/terraform/install) 1.5 or newer

**Permissions:** the person who runs Terraform needs the role *Owner* on the Google Cloud
project. Airflow uses its own service account, which Terraform creates with only three
roles: write files in this bucket, write tables in this dataset, and run BigQuery jobs.

### 1. Get the code and create `.env`

```bash
git clone https://github.com/CorsinAI/sbb-punctuality-pipeline.git
cd sbb-punctuality-pipeline
cp .env.example .env
```

Set `CKAN_API_TOKEN` in `.env`. To try only the local pipeline, skip to step 3.

### 2. Create the cloud resources

```bash
gcloud auth login
gcloud auth application-default login

cd infra/terraform
cp terraform.tfvars.example terraform.tfvars    # set project_id
terraform init
terraform apply                                 # expected: 20 to add, 0 to change, 0 to destroy
terraform output
cd ../..
```

Create the key that Airflow uses (`secrets/` is ignored by git). Take the account name
from the output `pipeline_service_account`:

```bash
gcloud iam service-accounts keys create secrets/gcp-key.json --iam-account=<pipeline_service_account>
```

Then set in `.env`:

```
GCP_ENABLED=true
GCP_PROJECT_ID=<your project id>
GCS_BUCKET=<output bucket_name>
BQ_DATASET=sbb_punctuality
```

### 3. Start the services

```bash
docker compose up -d --build
```

After about a minute:

| Service | Address | Login |
|---|---|---|
| Airflow | http://localhost:8080 | admin / admin |
| Grafana (local path only) | http://localhost:3000 | admin / admin |

These are fixed default logins for a local installation. Run the project only on your own
computer, not on a server that others can reach.

If a port is taken, set `AIRFLOW_HOST_PORT`, `GRAFANA_HOST_PORT` or `POSTGRES_HOST_PORT`
in `.env`.

## Run the cloud pipeline

The source offers only the last ~7 weeks, so replace the example dates if necessary.
Use `+01:00` in winter and `+02:00` in summer.

**One day.** Pass 06:00 of the *following* day. This processes 9 December and takes 3 to 8
minutes, mostly for the transfer:

```bash
docker compose exec airflow-scheduler airflow dags test cloud_daily 2026-12-10T06:00:00+01:00
```

**Several days.** A backfill processes the day of its *own* date, end included. This
processes 7, 8 and 9 December:

```bash
docker compose exec airflow-scheduler airflow dags backfill --start-date 2026-12-07T06:00:00+01:00 --end-date 2026-12-09T06:00:00+01:00 cloud_daily
```

**Every day.** Switch `cloud_daily` on in the Airflow UI. It immediately processes
yesterday, then runs daily at 06:00.

Every run replaces its day completely, so any day can be run again safely.

## Verify the cloud pipeline

Run the queries in the [BigQuery console](https://console.cloud.google.com/bigquery). The
expected values are for 7 to 9 December 2026; our own output is in
[docs/evidence/](docs/evidence/).

**1. The raw files are in the lake.** Expected: one CSV per day, plus `header_only.csv`,
which has no data and only lets Terraform create the external table.

```bash
gcloud storage ls "gs://<bucket_name>/raw/ist-daten/**"
```

**2. Rows per day.** Expected: 4976, 5009 and 4965.

```sql
SELECT betriebstag, COUNT(*) AS n
FROM sbb_punctuality.fact_stop_event
WHERE betriebstag BETWEEN '2026-12-07' AND '2026-12-09'
GROUP BY betriebstag
ORDER BY betriebstag;
```

**3. No duplicates.** Expected: no rows.

```sql
SELECT betriebstag, fahrt_bezeichner, stop_id, COUNT(*) AS n
FROM sbb_punctuality.fact_stop_event
WHERE betriebstag BETWEEN '2026-12-07' AND '2026-12-09'
GROUP BY betriebstag, fahrt_bezeichner, stop_id
HAVING COUNT(*) > 1;
```

**4. Quality checks.** Expected: one row, `fact_rows_vs_median_pct` with status `skip`. It
compares with earlier days, and the first loaded day has none.

```sql
SELECT betriebstag, check_name, status, value, rule
FROM sbb_punctuality.dq_check_result
WHERE betriebstag BETWEEN '2026-12-07' AND '2026-12-09'
  AND status != 'pass';
```

**5. Safe rerun.** Run one day again and repeat queries 2 and 3. Expected: the same results.

## Example questions

**Which lines are least punctual at Luzern between 07:00 and 09:00?** Expected first row:
IR75 with 66.7 %.

```sql
SELECT
  linien_text,
  SUM(trips_with_delay) AS arrivals,
  ROUND(100 * SUM(on_time_trips) / SUM(trips_with_delay), 1) AS on_time_pct
FROM sbb_punctuality.mart_punctuality
WHERE betriebstag BETWEEN '2026-12-07' AND '2026-12-09'
  AND stop_id = 8505000
  AND hour_of_day IN (7, 8)
GROUP BY line_key, linien_text
HAVING arrivals >= 5
ORDER BY on_time_pct
LIMIT 5;
```

**Which departure hour is the most reliable from Sursee to Luzern?** The mart counts arrivals
per stop in all directions. For one route, the query joins the fact table with itself: `dep`
is the train at Sursee, `arr` the same train at Luzern. Expected for hour 7: 15 trains,
93.3 %, none cancelled.

```sql
SELECT
  EXTRACT(HOUR FROM dep.abfahrtszeit) AS departure_hour,
  COUNTIF(arr.is_on_time IS NOT NULL) AS measured_trains,
  ROUND(100 * SAFE_DIVIDE(COUNTIF(arr.is_on_time), COUNTIF(arr.is_on_time IS NOT NULL)), 1) AS on_time_pct,
  COUNTIF(dep.faellt_aus_tf OR arr.faellt_aus_tf) AS cancelled
FROM sbb_punctuality.fact_stop_event AS dep
JOIN sbb_punctuality.fact_stop_event AS arr USING (betriebstag, fahrt_bezeichner)
WHERE dep.betriebstag BETWEEN '2026-12-07' AND '2026-12-09'
  AND arr.betriebstag BETWEEN '2026-12-07' AND '2026-12-09'
  AND dep.stop_id = 8502007      -- Sursee
  AND arr.stop_id = 8505000      -- Luzern
  AND dep.abfahrtszeit < arr.ankunftszeit
GROUP BY departure_hour
ORDER BY departure_hour;
```

Three days give at most 15 trains per hour, so one late train changes the result by about
7 percentage points. Over 17 days (23 November to 9 December), hour 7 has only 81.0 %
(84 trains) and hour 14 is the best busy hour with 100 % (82 trains). For a real
recommendation, load more days.

**On which corridor and at which hour do cancellations cluster?**

```sql
SELECT s.corridor, m.hour_of_day, SUM(m.cancelled_trips) AS cancelled
FROM sbb_punctuality.mart_punctuality AS m
JOIN sbb_punctuality.dim_stop AS s USING (stop_id)
WHERE m.betriebstag BETWEEN '2026-12-07' AND '2026-12-09'
GROUP BY s.corridor, m.hour_of_day
ORDER BY cancelled DESC
LIMIT 5;
```

**How does punctuality change from day to day?** Expected: 93.9, 93.6 and 84.3 %.

```sql
SELECT m.betriebstag, d.weekday,
  ROUND(100 * SUM(m.on_time_trips) / SUM(m.trips_with_delay), 1) AS on_time_pct
FROM sbb_punctuality.mart_punctuality AS m
JOIN sbb_punctuality.dim_date AS d ON d.date = m.betriebstag
WHERE m.betriebstag BETWEEN '2026-12-07' AND '2026-12-09'
GROUP BY m.betriebstag, d.weekday
ORDER BY m.betriebstag;
```

**How does punctuality change from week to week?** This needs the days from 23 November to
6 December, about 4 to 5 minutes per day to load:

```bash
docker compose exec airflow-scheduler airflow dags backfill --start-date 2026-11-23T06:00:00+01:00 --end-date 2026-12-06T06:00:00+01:00 cloud_daily
```

Expected: 91.0 % for the week of 23 November and 92.1 % for the week of 30 November.

```sql
SELECT
  DATE_TRUNC(betriebstag, WEEK(MONDAY)) AS week_start,
  COUNT(DISTINCT betriebstag) AS days,
  ROUND(100 * SUM(on_time_trips) / SUM(trips_with_delay), 1) AS on_time_pct,
  SUM(cancelled_trips) AS cancelled
FROM sbb_punctuality.mart_punctuality
WHERE betriebstag BETWEEN '2026-11-23' AND '2026-12-06'
GROUP BY week_start
ORDER BY week_start;
```

Combine percentages as `SUM(on_time_trips) / SUM(trips_with_delay)`, as above. An average
of `on_time_pct` would give a line with one train the same weight as a line with twenty.

## Local pipeline (PostgreSQL)

This needs only steps 1 and 3 of the setup. It keeps the raw CSV in `data/raw/` (~650 MB
per day).

```bash
# one day: pass 06:00 of the following day (processes 9 December)
docker compose exec airflow-scheduler airflow dags test ingest_daily 2026-12-10T06:00:00+01:00

# check the result
docker compose exec postgres psql -U sbb -d sbb_punctionality -c "SELECT betriebstag, COUNT(*) FROM fact_stop_event GROUP BY 1 ORDER BY 1"
docker compose exec postgres psql -U sbb -d sbb_punctionality -c "SELECT check_name, status, value FROM dq_check_result WHERE betriebstag = '2026-12-09'"
```

Expected for 9 December: 4965 rows, the same as in BigQuery, and no check with status
`fail`. Lines with a wrong number of fields are saved to `data/quarantine/`.

## Unit tests

They need no Docker, cloud account or network (Python 3.11 or newer):

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
python -m pytest tests
```

They cover the ingestion (local and cloud, including failed downloads and changed
headers), the quality-check logic, the failure alert, and that the BigQuery SQL fits the
Terraform schemas.

## If something goes wrong

| Symptom | Reason and fix |
|---|---|
| `Date … not found in CKAN window` | The day is older than ~7 weeks or not published yet (published at ~05:10 the next day). |
| All `cloud_daily` tasks are skipped | `GCP_ENABLED` is not `true`. Change `.env`, then run `docker compose up -d`. |
| `airflow-init` fails with `Permission denied: /opt/airflow/logs/…` | `AIRFLOW_UID` does not match an existing log volume. Set it to the value used before (default `50000`). |
| `ingest_daily` fails with `column "trips_with_delay" … does not exist` | The local database is from an older version of this project. `docker compose down -v` deletes it (**including all local data**), and `docker compose up -d` creates a new one. BigQuery is not affected. |
| A run failed and nobody noticed | Set `ALERT_WEBHOOK_URL` in `.env` to a Slack or Google Chat webhook, then run `docker compose up -d`. A task that fails after its last retry sends a message. |
| A `dq_…` task is red | A quality check failed. Its name and value are in the task log and in `dq_check_result`. |

## Remove the cloud resources

This deletes all loaded data. Set `allow_destroy = true` in `terraform.tfvars`, then:

```bash
cd infra/terraform
terraform apply
terraform destroy
```

## Known limitations

- Only days within the source's ~7-week window can be loaded. The monthly archive back to
  2016 is not implemented.
- Each daily cloud run reads the full CSV twice (~1.3 GB in BigQuery), because a CSV
  external table cannot skip rows or columns. Converting it to Parquet would reduce this.
- Above 1000 lines with a wrong number of fields, the cloud run fails on purpose.
- Times are Swiss local time without a time zone. A journey that crosses the clock change
  can show a delay that is one hour off.
- Grafana is connected to PostgreSQL only, not to BigQuery, and no dashboard is included.
- The mart has no direction; questions about one route need the fact table (see *Example
  questions*).
- Cancelled trains do not lower the on-time share, because they have no measured arrival.
  They are counted in `cancelled_trips`.
- The Terraform state is a local file, so only one person can manage the cloud resources.
- We loaded 17 days (23 November to 9 December 2026). That is enough to compare weeks, not
  months.
- The daily 06:00 start has not been observed yet. Our runs were started by hand or as
  backfills.
- Airflow runs on one machine and uses a service-account key file. In a real production
  setup, Workload Identity would be safer.

## Repository

```
dags/               cloud_daily.py (production), ingest_daily.py (local), alerts.py
src/cloud/          stream to GCS, run BigQuery SQL, BigQuery quality checks
src/ingestion/      local ingestion; also finds the download address for the cloud path
src/dq/             PostgreSQL quality checks
sql/bigquery/       cloud transformations, in the order they run
sql/                PostgreSQL tables and transformations
infra/terraform/    bucket, BigQuery tables, service account
seeds/              list of the 25 stops
grafana/            Grafana connection to PostgreSQL
tests/              unit tests
docs/               use case, data source, architecture, backlog, evidence
```

## Team

| Person | Git author names | Focus |
|---|---|---|
| Corsin Hidber | `Corsin`, `drunkPotato` | Docker setup, Airflow, PostgreSQL schema, local ingestion and transformations, cloud pipeline (GCS and BigQuery) |
| Sven Rudbog | `Nex-cell` | Terraform base with partitioning and clustering, data-quality checks, measurement rules, documentation |

## Licence and source

Data source: **[opentransportdata.swiss](https://opentransportdata.swiss)**
([terms of use](https://opentransportdata.swiss/en/terms-of-use/)). The punctuality figures
are our own analysis of this data.
