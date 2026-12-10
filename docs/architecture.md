# Architecture v1.0 (final)

There are two pipelines: **`cloud_daily`** (production, source → GCS → BigQuery) and
**`ingest_daily`** (local development, source → PostgreSQL). The local one is the midterm
version and still works without a cloud account.

## Evolution

| | v0.1 (pitch) | v0.2 (midterm) | v1.0 (final) |
|---|---|---|---|
| Source | Ist-Daten v1 | v2, found through the CKAN API | unchanged |
| Landing | local folder, then GCS (planned) | local folder | streamed directly to GCS |
| Transformation | PostgreSQL, later BigQuery (planned) | SQL in PostgreSQL | SQL in BigQuery, reading from the lake |
| Model | fact, `dim_stop`, `dim_line`, mart (planned) | fact + mart, no dimensions | fact, `dim_stop`, `dim_line`, `dim_date`, mart |
| Quality checks | – | – | before and after the mart, results stored |
| Infrastructure | Docker Compose, Terraform (planned) | Docker Compose | plus Terraform for Google Cloud |

Why v1.0 changed:

- **No local file in production.** The run no longer depends on the disk of one machine.
- **Transformations in BigQuery.** A first cloud version copied finished PostgreSQL tables
  to BigQuery. Then the raw file in the lake was only a backup. Now BigQuery builds every
  table from the lake.
- **Dimensions.** The line text alone does not identify a line (see `dim_line`).
- **Folder name `operating_day=`** instead of `betriebstag=`, which clashes with a CSV
  column in BigQuery.

### Detailed changes after v0.1

| What changed | Why |
|---|---|
| Data source: switched from Ist-Daten v1 to **v2** (`ist-daten-v2`) | v1 was discontinued in early 2026. v2 adds foreign stops and SLOID. |
| Added **CKAN API** discovery step before download | Each daily file has a random resource UUID; we cannot construct URLs from a date alone. The API lets us look up the right resource programmatically. |
| Chose **Apache Airflow** (LocalExecutor) as orchestrator | Industry-standard, team familiarity, well-documented backfill CLI (`airflow dags backfill`). Trade-off: heavier Docker footprint than Dagster, but wider community support and a known quantity for the oral defence. |
| Added **BPUIC normalisation** layer | v2 BPUIC values can be 7-digit, 9-digit (7 + 2 track digits), or SLOID format. We normalise to 7-digit `stop_id` before filtering. |
| Replaced dim tables with a simpler **staging → fact → mart** flow | For the midterm, dimensions (stop, line) are denormalised into the fact table. This avoids extra complexity; dimensions can be split out for the final milestone if needed. |
| Made the flow **staging → fact → mart** explicit (3-step DAG) | Clearer lineage, easier debugging: each step is idempotent and can be rerun independently. |
| Added **`trips_with_delay`** to `mart_punctuality` as the `on_time_pct` denominator | The first version divided by all non-cancelled trips. See *Lessons learned*. |
| Added **Grafana** as a serving layer (provisioned Postgres datasource) | Lets the commuter use case be explored visually; credentials come from `.env`, not from tracked files. |
| Added **data-quality checks** (`dq_fact`, `dq_mart`) and a **bad-line quarantine** (final milestone) | Malformed source lines were dropped silently, and nothing checked the loaded data. See *Data quality*. |
| Delays and on-time flag only from **measured (`REAL`) times** (final milestone) | `PROGNOSE` values are unconfirmed forecasts (0.8 % of rows, avg. 134 s vs. 60 s measured). See `data_source.md`, *Prediction status*. |
| Added **Terraform** for a GCS bucket, a BigQuery dataset with partitioned and clustered tables, and a pipeline service account (final milestone) | Cloud path required for the final milestone. See *Cloud resources*. |

## Cloud pipeline (`cloud_daily`)

```mermaid
flowchart LR
    SRC[opentransportdata.swiss<br/>daily CSV, ~650 MB] -- ingest_to_gcs --> LAKE[(GCS<br/>raw/ist-daten/operating_day=…)]
    LAKE --> EXT[raw_ist_daten_ext<br/>external table]
    SEED[(GCS ref/stops_central_ch.csv)] -- bq_dims_static --> DS[(dim_stop)]
    EXT -- bq_stage --> STG[(stg_stop_event)]
    DS --> STG
    STG -- bq_fact --> FACT[(fact_stop_event)]
    FACT --> DQF{{dq_fact}}
    DQF -- bq_dim_line --> DL[(dim_line)]
    DL -- bq_mart --> MART[(mart_punctuality)]
    MART --> DQM{{dq_mart}}
```

### BigQuery tables and grain

| Table | Role | One row = |
|---|---|---|
| `raw_ist_daten_ext` | external table over the lake | one line of a source CSV, all of Switzerland |
| `ref_stops_ext` | external table over the stop list | one stop of `seeds/stops_central_ch.csv` |
| `stg_stop_event` | staging | one journey × stop × operating day; our 25 stops, values as text |
| `fact_stop_event` | fact | one journey × stop × operating day; typed, with delays and flags |
| `dim_stop` | dimension | one stop |
| `dim_line` | dimension | one operator + product + line |
| `dim_date` | dimension | one calendar day (2025–2027) |
| `mart_punctuality` | aggregate | one stop × line × hour × operating day |
| `dq_check_result` | quality log | one check × operating day |

**The mart has no direction.** It counts arrivals per stop, so at Sursee it mixes trains from
Lucerne and from Olten. For one route, join the fact table with itself on the journey: one
row is the departure stop, the other the arrival stop (query in the README, *Example
questions*). We kept it out of the mart because 25 stops give many possible pairs, and most
questions are about a single stop.

**Cancelled trains do not lower `on_time_pct`.** They have no arrival time, so they are
counted separately in `cancelled_trips`. Read both columns together: a line can be punctual
and still unreliable.

Joins: `stop_id` → `dim_stop`, `line_key` → `dim_line`, `betriebstag` → `dim_date.date`.

`dim_line` needs a key made of three columns because the line text is not unique:
IR35 runs under three operator/product combinations at our stops. `line_key` is
the MD5 of `operator|product|line`.

### Cloud design decisions

- **Streaming instead of a local file.** The CSV goes from the source to GCS in
  chunks. It is first written to `_tmp/`. Only when size and MD5 match the source
  does it get its final name, so a broken download is never visible.
- **ELT instead of ETL.** The untouched file is loaded first and transformed with SQL
  in BigQuery. A changed rule can be applied to old days without downloading again.
- **Incremental, not full.** Each run replaces exactly one operating day
  (`DELETE` + `INSERT` in one transaction). If the input is missing, an `ASSERT`
  stops the script before anything is deleted.
- **Folder `operating_day=`, not `betriebstag=`.** The CSV has a column
  `BETRIEBSTAG`, and BigQuery column names are case-insensitive.
- **All raw columns are text.** Typing happens with `SAFE.` functions, so one odd
  value becomes NULL (and is counted by a check) instead of failing the day.
- **Decimals for averages.** With floating-point numbers, an average of exactly
  123.375 was rounded differently in two runs. `NUMERIC` makes reruns identical.
- **Bad lines.** BigQuery skips lines with a wrong field count without reporting how
  many. `ingest_to_gcs.py` therefore counts them while streaming and saves them to
  `quarantine/`; `dq_fact` checks the share and compares the row counts.
- **Partitioning and clustering, measured** (`evidence/04_bytes_scanned.txt`):

  | Query: Luzern, per line | 1 day | 3 days |
  |---|---|---|
  | `fact_stop_event` | 0.13 MB | 0.40 MB |
  | `raw_ist_daten_ext` | 660 MB | 1,970 MB |

  The bytes grow with the number of days, so partition pruning works. BigQuery bills
  at least 10 MB per query, so at this size clustering by stop saves nothing yet.

## Local pipeline (`ingest_daily`)

```mermaid
flowchart LR
    subgraph Generation
        A[opentransportdata.swiss<br/>Ist-Daten v2 CSV, daily]
    end

    subgraph Ingestion
        B[CKAN API: discover URL]
        C[Download + verify MD5/size]
        D[Validate header columns]
        Q[Scan field counts,<br/>quarantine bad lines]
        E[Chunk-read, normalise BPUIC,<br/>filter by stop list]
        F[COPY into staging<br/>+ ingest_run_log]
    end

    subgraph Storage
        G[(data/raw/<br/>landing folder)]
        R[(data/quarantine/)]
        H[(PostgreSQL<br/>staging.raw_stop_event)]
        I[(PostgreSQL<br/>fact_stop_event)]
        J[(PostgreSQL<br/>mart_punctuality)]
    end

    subgraph Transformation
        K[Parse timestamps,<br/>compute delays]
        L[Aggregate by<br/>stop × line × hour × day]
        DQF{{dq_fact:<br/>gate before mart}}
        DQM{{dq_mart}}
        S[(dq_check_result)]
    end

    subgraph Serving
    M[Analyst SQL queries]
    N[Grafana<br/>connected, no dashboard included]
    end

    A --> B --> C --> G
    C --> D --> Q --> E --> F --> H
    Q --> R
    H --> K --> I
    I --> DQF --> L --> J
    J --> DQM
    DQF --> S
    DQM --> S
    J --> M
    J --> N
    S --> N

    O[Airflow<br/>daily 06:00 Europe/Zurich<br/>previous day] -.-> B
    O -.-> K
    O -.-> DQF
    O -.-> L
    O -.-> DQM

    classDef local fill:#e8f4ea,stroke:#4a7c59
    class G,H,I,J,R,S local
```

### PostgreSQL tables

| Table | Grain | Description |
|---|---|---|
| `staging.raw_stop_event` | `(betriebstag, fahrt_bezeichner, stop_id)` | Raw filtered landing zone, text types |
| `public.fact_stop_event` | `(betriebstag, fahrt_bezeichner, stop_id)` | Cleaned, typed, with computed delays |
| `public.mart_punctuality` | `(betriebstag, stop_id, linien_text, hour_of_day)` | Pre-aggregated for analyst queries |
| `staging.ingest_run_log` | `(betriebstag)` | File lines, quarantined bad lines, loaded rows of the latest ingestion |
| `public.dq_check_result` | `(betriebstag, check_name)` | Value and pass/warn/fail/skip status of every DQ check |

## Design decisions

### Both pipelines

**Incremental daily batch.** We load one operating day per run, not the full
history. This matches how the source publishes data (one day at a time) and
keeps daily runs fast. History is backfilled separately.

**Idempotency.** Every step (staging load, fact transform, mart transform)
uses DELETE + INSERT for the operating day inside a transaction. Re-running
a date replaces that day's data without creating duplicates.

### Local pipeline only

The cloud pipeline loads the complete file first and filters in BigQuery, see *Cloud design
decisions*.

**COPY-based loading.** Raw CSV rows are loaded via PostgreSQL `COPY`
(chunked in-memory buffers) instead of row-by-row INSERT. This is ~10x
faster for the ~5k rows per day that remain after filtering.

**Filter early.** The full daily CSV is ~620 MB / ~2.5 million rows covering
all of Switzerland. We filter to our 25-stop Central Switzerland list during
ingestion, before loading, which keeps ~5k rows per day (~0.2 %). This
reduces staging volume by more than 99 %.

### Orchestration

**Orchestrator: Airflow with LocalExecutor.** Airflow is heavier than
Dagster or Prefect (separate webserver + scheduler containers), but it is
the industry standard, has a well-documented backfill CLI, and both team
members can explain it. LocalExecutor avoids the need for Celery/Redis.

**Schedule: 06:00 Europe/Zurich.** The source publishes yesterday's file at
~05:10. Running at 06:00 gives a 50-minute buffer. If the file is not yet
available, Airflow retries 3 times: `cloud_daily` after about 10, 20 and 40 minutes,
`ingest_daily` every 10 minutes.

**Alerting.** When a task has failed for good (after its last retry), `dags/alerts.py` writes
a message to the log and, if `ALERT_WEBHOOK_URL` is set in `.env`, sends it to a Slack or
Google Chat webhook. The webhook is optional, so the project runs without another account.

## Data quality

Both pipelines use the same logic: a check is one SQL query that returns one number, which
is compared with warn and fail limits. A failed check on the fact table stops the run before
the mart is rebuilt.

### Cloud checks (`src/cloud/bq_dq.py`)

15 checks; the results are stored in the BigQuery table `dq_check_result`.

| Check | Task | What it measures | Limits |
|---|---|---|---|
| `bad_line_pct` | `dq_fact` | % of CSV lines with a wrong field count (quarantined, not loaded) | fail > 0.1, warn > 0 |
| `lake_row_diff_pct` | `dq_fact` | Difference between good lines counted at ingestion and rows BigQuery reads, in % | fail > 0.1, warn > 0 |
| `staging_rows` | `dq_fact` | Rows in staging (normally ~5k per day) | fail < 1000 |
| `missing_stops` | `dq_fact` | Stops of dim_stop without a single event | warn > 0 |
| `wrong_operating_day` | `dq_fact` | Staging rows whose BETRIEBSTAG differs from the folder's day | fail > 0 |
| `unparseable_timestamp_pct` | `dq_fact` | % of staging rows with a time that cannot be parsed | fail > 2, warn > 0.5 |
| `fact_vs_staging_row_diff` | `dq_fact` | Fact rows minus staging rows | fail if != 0 |
| `duplicate_grain_rows` | `dq_fact` | Surplus rows on the grain (betriebstag, fahrt_bezeichner, stop_id) | fail > 0 |
| `null_key_rows` | `dq_fact` | Fact rows with an empty key or line text | fail > 0 |
| `implausible_delay_pct` | `dq_fact` | % of non-cancelled fact rows with a delay below -10 min or above 4 h | fail > 1, warn > 0 |
| `measured_arrival_pct` | `dq_fact` | % of non-cancelled arrivals with a measured (REAL) time | warn < 85 |
| `fact_rows_vs_median_pct` | `dq_fact` | Fact rows as % of the median of the last 7 loaded days (within 4 weeks) | fail < 40, fail > 160, warn < 70, warn > 130 |
| `mart_vs_fact_trip_diff` | `dq_mart` | SUM(total_trips) minus fact rows with a scheduled time | fail if != 0 |
| `mart_invalid_rows` | `dq_mart` | Mart rows with a percentage outside 0..100 or inconsistent counts | fail > 0 |
| `fact_without_dim_line` | `dq_mart` | Fact rows whose line_key is not in dim_line | fail > 0 |

### Local checks (`src/dq/run_checks.py`)

**Bad-line quarantine (ingestion).** pandas' C parser silently drops lines
with too many fields and pads lines with too few with NULLs; its warning
output does not even list every dropped line. A pre-scan with Python's `csv`
module now finds every line whose field count differs from the header, writes
it to `data/quarantine/<date>_bad_lines.csv` and tells pandas to skip exactly
those lines. pandas then runs with `on_bad_lines="error"`, so a line the scan
missed fails the run instead of disappearing. The counts (file lines, bad
lines, loaded rows) go to `staging.ingest_run_log`.

**Checks.** Each check is one SQL query that returns a
number, compared with warn/fail thresholds. Two DAG tasks run them:

| Task | Runs after | Checks |
|---|---|---|
| `dq_fact` | `transform_fact` | ingest log present; bad-line share (warn > 0 %, fail > 0.1 %); staging volume (fail < 1000 rows); seed stops missing (warn > 0, fail > 5); fact volume vs. median of previous 7 days (warn < 60 % or > 150 %, fail < 30 %); fact rows = non-pass-through staging rows; duplicate grain `(betriebstag, fahrt_bezeichner, stop_id)`; unparseable timestamps; rows without any schedule time; schedule outside the operating day; delays outside −15 min…+6 h; `is_on_time` consistent with the delay; share of measured (`REAL`) arrivals (warn < 85 %); cancellation share (warn only) |
| `dq_mart` | `transform_mart` | mart `SUM(total_trips)` = fact rows with a schedule time; mart not empty; percentages and counts in range; freshness (warn if newest day > 2 days old) |

- **fail** → task exits non-zero, the run is marked failed. Because `dq_fact`
  sits *between* fact and mart, a failed check stops bad data from reaching
  the mart.
- **warn** → logged and stored; the run continues.
- **skip** → the check returned NULL, e.g. no 7-day history during the first
  days of a backfill.

Results are written to `public.dq_check_result` for every run (also failed
ones), so they can be queried later. DQ tasks have `retries=0`: a failed
check is deterministic, retrying would only delay the alert.

**Thresholds are relative where possible.** One odd row in ~5k per day should
not stop the pipeline, a systematic problem (e.g. > 1 % of rows) should.
Freshness only warns, because during a backfill of old days the newest loaded
day is legitimately in the past.

**Why plain SQL and no framework (Great Expectations, Soda)?** 18 checks on
one database do not justify another dependency, the checks are easy to read
in the oral defence, and the SQL ports to BigQuery with few changes.

**Verified** on a throwaway Postgres 16 with the real DDL and transforms and
synthetic data: clean data passes all checks; injected faults (0.2 % bad lines,
6 % duplicated rows, a day at 32 % of normal volume, an unparseable timestamp)
produce the expected fail/fail/warn/warn.

**Known gap.** A timestamp in the right format but with an impossible value
(e.g. `31.02.2026 25:99`) makes `transform_fact` itself fail before the
checks run. The run still fails loudly, but the error is a Postgres error
instead of a DQ result.

## Lessons learned

**The CKAN API only serves a rolling ~7-week window.** Older daily files
disappear from `package_show`, so a backfill beyond that window needs the
monthly archive files instead. Loading the archive is not implemented (see the README,
*Known limitations*).

**An API token is required.** The CKAN endpoint rejects anonymous requests;
the token is read from `CKAN_API_TOKEN` in `.env`.

**Source files are not always clean.** The file for 2026-10-12 contains
malformed rows. pandas dropped them without a reliable count, so we added a
quarantine for bad lines and row-level DQ checks (see *Data quality*).

**Not every stop has a usable BPUIC.** Rows that only carry a SLOID cannot be
normalised to a 7-digit `stop_id` and are currently skipped.

**Choosing the right denominator matters.** On-time status is defined by the
arrival delay, but trains *starting* at a stop have no arrival there. Dividing
on-time trips by all non-cancelled trips counted those departures as "not on
time": Luzern (a terminus) showed 57 % instead of ~96 %. The mart now stores
`trips_with_delay` (trips that have arrival delay data), so the percentage is
correct and dashboards can re-aggregate it as
`SUM(on_time_trips) / SUM(trips_with_delay)` across hours and lines instead of
averaging percentages.

**Airflow's logical date needs care.** The run at 06:00 on day D processes
day D-1. A manual `airflow dags test` with a bare date (e.g. `2026-10-24`) is
not aligned with the schedule, so Airflow falls back one more interval and
processes D-2. Passing the aligned timestamp (`2026-10-24T06:00:00+02:00`)
fixes this. Backfills, by contrast, process the day of their own logical date.

**Schema changes need a fresh volume to test.** `init_db.sql` only runs on an
empty Postgres volume. We verified the schema by starting a second Compose
project (`docker compose -p <name> up`) with fresh volumes, which simulates a
clean clone without destroying the local data.

## Cloud resources

All cloud resources are defined in Terraform (`infra/terraform/`):

| Resource | Purpose |
|---|---|
| GCS bucket `<project>-sbb-raw` | Data lake: the untouched daily CSV, `raw/ist-daten/operating_day=YYYY-MM-DD/` |
| BigQuery dataset `sbb_punctuality` | Warehouse with the tables listed above |
| Service account `sbb-pipeline` | Used by Airflow; least privilege (see below) |

**Location `europe-west6` (Zurich)** for bucket and dataset. The data stays
in Switzerland, and BigQuery can only load from a bucket in a compatible
location.

**Partitioning by `betriebstag` (DAY).** Every run writes exactly one
operating day, and every analyst question covers a date range. With daily
partitions:
- a rerun deletes and inserts only the rows of one partition,
- queries only scan (and pay for) the days they filter on.

`fact_stop_event` has `require_partition_filter = true`, so a query without a
date filter is rejected instead of scanning the full history.

**Clustering by `stop_id`, then `linien_text`.** The typical query is "this
stop (and line) over a period" (e.g. Luzern, S1, mornings in November).
Clustering sorts the data inside each partition by these columns, so BigQuery
reads only the blocks of the requested stop. `stop_id` comes first because
every question starts from a stop; the line narrows it further.

*Trade-off:* with ~5k rows per day each partition is only about 1 MB.
Google's BigQuery guidance prefers clustering alone when partitions would be
very small, and the performance gain at our size is negligible. We partition
anyway because the main reason here is not speed: one partition per
operating day matches how the pipeline writes (replace one day per run), and
it enables the partition-filter guard. Daily partitions also stay far below
BigQuery's limit of 10,000 partitions per table (~27 years). If the volume
stayed this small long term, monthly partitions would be the alternative.

**Times as `DATETIME`, not `TIMESTAMP`.** The source gives Swiss local time
without a timezone. A BigQuery `TIMESTAMP` is UTC, so the values would be
shifted by 1–2 hours; `DATETIME` keeps them as they are.

**Raw files age into cheaper storage.** Lifecycle rules move objects to
Nearline after 30 days and to Archive after 365 days (~650 MB per day,
~20 GB per month). They are not deleted: the raw file is the source of truth
for reprocessing.

**Least-privilege service account.** `storage.objectAdmin` on the bucket only,
`bigquery.dataEditor` on the dataset only, `bigquery.jobUser` on the project
(BigQuery jobs are project-level). Its key is created with `gcloud`, not with
Terraform, because a Terraform-created key would be stored in plain text in
the state file.

## Possible next steps

- Load days outside the source's ~7-week window from the monthly archive.
- Convert the raw CSV to Parquet, so BigQuery reads only the needed columns.
- Connect Grafana to BigQuery and add a dashboard.
- Add a mart per route (departure stop, arrival stop, hour), so the route question needs no
  self-join.
- Keep the Terraform state in a bucket instead of on one computer.
