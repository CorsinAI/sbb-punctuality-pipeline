# Cloud ELT path: notes for the README and architecture doc

The production path is the DAG `cloud_daily`: source → GCS → BigQuery. It stores
nothing on the local disk and does not use Postgres. `ingest_daily` (Postgres)
remains the local development path.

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

## Tables and grain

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

Joins: `stop_id` → `dim_stop`, `line_key` → `dim_line`, `betriebstag` → `dim_date.date`.

`dim_line` needs a key made of three columns because the line text is not unique:
IR35 runs under three operator/product combinations at our stops. `line_key` is
the MD5 of `operator|product|line`.

## Design decisions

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

## Run

```bash
# one operating day: pass 06:00 of the following day (+01:00 winter, +02:00 summer)
docker compose exec airflow-scheduler airflow dags test cloud_daily 2026-12-10T06:00:00+01:00

# several days: a backfill processes the day of its own date, end included
docker compose exec airflow-scheduler airflow dags backfill \
  --start-date 2026-12-07T06:00:00+01:00 --end-date 2026-12-09T06:00:00+01:00 cloud_daily
```

For the daily schedule, switch `cloud_daily` on in the Airflow UI. With
`GCP_ENABLED=false` all its tasks are skipped.

## Verify

Replace `<project>` and `<bucket>` (see `terraform output`).

| Check | Expected |
|---|---|
| `gcloud storage ls "gs://<bucket>/raw/ist-daten/**"` | one CSV per loaded day, plus `operating_day=2000-01-01/header_only.csv` (no data; lets Terraform create the external table on an empty lake) |
| `bq ls <project>:sbb_punctuality` | the 9 tables above |

```sql
-- Rows per day. Expected: 2026-12-07 4976, 2026-12-08 5009, 2026-12-09 4965
SELECT betriebstag, COUNT(*) AS n FROM sbb_punctuality.fact_stop_event
WHERE betriebstag BETWEEN '2026-12-07' AND '2026-12-09' GROUP BY 1 ORDER BY 1;

-- Duplicates on the grain. Expected: no rows
SELECT betriebstag, fahrt_bezeichner, stop_id FROM sbb_punctuality.fact_stop_event
WHERE betriebstag >= '2026-12-01' GROUP BY 1, 2, 3 HAVING COUNT(*) > 1;

-- Quality checks. Expected: only pass, and skip for fact_rows_vs_median_pct on the first day
SELECT betriebstag, check_name, status, value FROM sbb_punctuality.dq_check_result
WHERE status != 'pass';

-- Use case: least punctual lines at Luzern, 07:00-08:59. Expected first row: IR75, 66.7 %
SELECT linien_text, SUM(trips_with_delay) AS arrivals,
       ROUND(100 * SUM(on_time_trips) / SUM(trips_with_delay), 1) AS on_time_pct
FROM sbb_punctuality.mart_punctuality
WHERE betriebstag BETWEEN '2026-12-07' AND '2026-12-09'
  AND stop_id = 8505000 AND hour_of_day IN (7, 8)
GROUP BY line_key, linien_text HAVING arrivals >= 5
ORDER BY on_time_pct LIMIT 5;
```

Verified on 10 December 2026 (`docs/evidence/`):

- Backfill of three days: 27 of 27 tasks succeeded on the first attempt. A day took up
  to 8 minutes, mostly the transfer, so a 06:00 start fits the 08:00 target.
- A full rerun of 2026-12-09 left counts and content identical.
- 2026-12-09 was also processed with the Postgres transformations: all 4965 fact rows
  matched, and so did the trip counts of all 1924 stop × line × hour groups.

## Limitations

- Only days in the source's ~7-week window; the monthly archive is not implemented.
- Each daily run reads the ~650 MB CSV twice (staging and one quality check), because a
  CSV external table cannot skip columns or rows. Converting it to Parquet would help.
- Above 1000 bad lines in a file, queries on the external table fail on purpose.
- Times are Swiss local time without a zone. A journey that crosses the clock change can
  show a delay that is one hour off.
- The mart has a few more rows than the Postgres version, because it separates
  operators that share a line text (2026-12-09: 1935 instead of 1924).
- Grafana reads Postgres only.
- Airflow runs on one machine and uses a service-account key file; Workload Identity
  would be safer.

## Needed when merging

1. Remove `upload_raw_gcs` and `load_bigquery` from `dags/ingest_daily.py`, and delete
   `src/cloud/gcp_export.py` and `tests/test_gcp_export.py`. With `GCP_ENABLED=true`,
   the first writes `betriebstag=` folders into the lake, which can break the external
   table. The second fails, because Postgres has no `line_key`; the test
   `test_bigquery_schemas_match_postgres_tables` fails for the same reason. **Until
   then, keep `ingest_daily` paused.**
2. `.env.example` suggests `AIRFLOW_UID=1000`. That is right for Linux. On Windows, with
   an existing log volume, Airflow only starts with `50000`.
