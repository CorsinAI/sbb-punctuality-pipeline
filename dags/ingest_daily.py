"""
Airflow DAG: ingest_daily

Runs the daily Ist-Daten ingestion pipeline:
  1. download_and_load — download the CSV for the operating day, filter to
     the Central Switzerland stop list, load into staging.raw_stop_event.
     Lines with a wrong field count are quarantined to data/quarantine/.
  2. transform_fact — parse timestamps, compute delays, load fact_stop_event.
  3. dq_fact — data-quality checks on ingest log, staging and fact. A failed
     check fails the run, so bad data never reaches the mart.
  4. transform_mart — aggregate into mart_punctuality.
  5. dq_mart — reconcile mart with fact, value ranges, freshness.
  DQ results are stored in public.dq_check_result (src/dq/run_checks.py).

Cloud path (src/cloud/gcp_export.py), skipped unless GCP_ENABLED=true:
  - upload_raw_gcs — raw CSV → GCS data lake (parallel to the transforms).
  - load_bigquery — fact + mart of the day → BigQuery partition, after
    dq_mart, so only checked data reaches the warehouse.

Schedule: 06:00 Europe/Zurich daily.
Operating-day mapping: the run at 06:00 on day D processes day D-1
(= data_interval_start). This matches the source: the file for day D
is published at ~05:10 on day D+1.

catchup=False: backfills are triggered manually. Pass schedule-aligned
timestamps; each backfill run processes the day of its logical date, so this
loads operating days 2026-10-18 and 2026-10-19 (end date inclusive):
    airflow dags backfill -s 2026-10-18T06:00:00+02:00 \
        -e 2026-10-19T06:00:00+02:00 ingest_daily

Design decision: Airflow over Dagster/Prefect because it is the industry
standard the team is familiar with. LocalExecutor keeps Docker footprint
manageable (no Celery/Redis). The trade-off is a heavier setup than Dagster
but better-known backfill CLI and wider community support.
"""

import os
from pathlib import Path

import pendulum
import psycopg2
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

local_tz = pendulum.timezone("Europe/Zurich")

SQL_DIR = Path("/opt/airflow/sql")

default_args = {
    "owner": "sbb-team",
    "retries": 3,
    "retry_delay": pendulum.duration(minutes=10),
}


def _get_conn():
    """Build a psycopg2 connection from environment variables."""
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def _run_transform_fact(*, data_interval_start, **kwargs):
    """Execute transform_fact.sql for one operating day."""
    # data_interval_start is a pendulum DateTime for the previous day
    date_ddmmyyyy = data_interval_start.format("DD.MM.YYYY")
    sql = (SQL_DIR / "transform_fact.sql").read_text()

    conn = _get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(sql, {"betriebstag": date_ddmmyyyy})
                print(f"transform_fact complete for {date_ddmmyyyy}, rows inserted: {cur.rowcount}")
    finally:
        conn.close()


def _run_transform_mart(*, data_interval_start, **kwargs):
    """Execute transform_mart.sql for one operating day."""
    date_iso = data_interval_start.format("YYYY-MM-DD")
    sql = (SQL_DIR / "transform_mart.sql").read_text()

    conn = _get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(sql, {"betriebstag_date": date_iso})
                print(f"transform_mart complete for {date_iso}, rows inserted: {cur.rowcount}")
    finally:
        conn.close()


with DAG(
    dag_id="ingest_daily",
    description="Daily Ist-Daten ingestion: staging -> fact -> mart",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 10, 17, tz=local_tz),
    catchup=False,
    default_args=default_args,
    tags=["ingestion", "ist-daten"],
) as dag:

    # Task 1: Download CSV, filter by stop list, load into staging
    download_and_load = BashOperator(
        task_id="download_and_load",
        bash_command=(
            "python /opt/airflow/src/ingestion/ingest.py "
            "--date {{ data_interval_start.format('YYYY-MM-DD') }} "
            "--seeds /opt/airflow/seeds/stops_central_ch.csv "
            "--data-dir /opt/airflow/data/raw"
        ),
    )

    # Task 2: staging.raw_stop_event -> public.fact_stop_event
    transform_fact = PythonOperator(
        task_id="transform_fact",
        python_callable=_run_transform_fact,
    )

    # Task 3: public.fact_stop_event -> public.mart_punctuality
    transform_mart = PythonOperator(
        task_id="transform_mart",
        python_callable=_run_transform_mart,
    )

    # DQ tasks: no retries — a failed check is deterministic, retrying only
    # delays the alert. Fix the data/code, then clear the task to rerun.
    dq_command = (
        "python /opt/airflow/src/dq/run_checks.py "
        "--date {{ data_interval_start.format('YYYY-MM-DD') }} "
        "--seeds /opt/airflow/seeds/stops_central_ch.csv "
        "--layer "
    )
    dq_fact = BashOperator(task_id="dq_fact", bash_command=dq_command + "fact", retries=0)
    dq_mart = BashOperator(task_id="dq_mart", bash_command=dq_command + "mart", retries=0)

    # Cloud path. Exit code 99 (GCP_ENABLED not true) marks the task as
    # skipped — BashOperator's default skip_on_exit_code.
    cloud_command = (
        "python /opt/airflow/src/cloud/gcp_export.py "
        "--date {{ data_interval_start.format('YYYY-MM-DD') }} "
        "--step "
    )
    upload_raw_gcs = BashOperator(task_id="upload_raw_gcs", bash_command=cloud_command + "raw")
    load_bigquery = BashOperator(task_id="load_bigquery", bash_command=cloud_command + "warehouse")

    download_and_load >> transform_fact >> dq_fact >> transform_mart >> dq_mart >> load_bigquery
    download_and_load >> upload_raw_gcs
