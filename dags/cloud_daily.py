"""
Airflow DAG: cloud_daily (production path: source → GCS → BigQuery)

  1. gcp_enabled    skips the run unless GCP_ENABLED=true in .env
  2. ingest_to_gcs  streams the day's CSV from the source into the data lake
  3. bq_dims_static dim_stop, dim_date (staging filters by dim_stop)
  4. bq_stage       lake → stg_stop_event
  5. bq_fact        stg_stop_event → fact_stop_event
  6. dq_fact        checks; a failure stops the run before the mart is rebuilt
  7. bq_dim_line    new lines → dim_line
  8. bq_mart        fact_stop_event → mart_punctuality
  9. dq_mart        checks

Schedule: 06:00 Europe/Zurich. The run on day D processes operating day D-1
(= data_interval_start), whose file is published at ~05:10 on day D.

Backfill: each run processes the day of its logical date, end date inclusive. This
loads the operating days 2026-12-07 to 2026-12-09 (+01:00 = winter time):
    airflow dags backfill -s 2026-12-07T06:00:00+01:00 \
        -e 2026-12-09T06:00:00+01:00 cloud_daily

Every task replaces exactly one operating day, so reruns are safe.
max_active_runs=1: parallel runs would write to the same tables, and BigQuery
aborts conflicting transactions.
"""

import os

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import ShortCircuitOperator

from alerts import notify_failure

local_tz = pendulum.timezone("Europe/Zurich")

DATE_ARG = "--date {{ data_interval_start.in_timezone('Europe/Zurich').format('YYYY-MM-DD') }}"


def _gcp_enabled() -> bool:
    return os.environ.get("GCP_ENABLED", "false").strip().lower() in ("1", "true", "yes")


def _sql_task(task_id: str, sql_file: str) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"python /opt/airflow/src/cloud/bq_run.py {DATE_ARG} "
                     f"--sql /opt/airflow/sql/bigquery/{sql_file}",
    )


def _dq_task(layer: str) -> BashOperator:
    # No retries: a failed check is deterministic, a retry only delays the alert.
    return BashOperator(
        task_id=f"dq_{layer}",
        bash_command=f"python /opt/airflow/src/cloud/bq_dq.py {DATE_ARG} --layer {layer}",
        retries=0,
    )


with DAG(
    dag_id="cloud_daily",
    description="Cloud path: source -> GCS -> BigQuery (staging, fact, dims, mart)",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2026, 10, 17, tz=local_tz),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "sbb-team",
        "retries": 2,
        "retry_delay": pendulum.duration(minutes=2),
        "on_failure_callback": notify_failure,  # after the last retry
    },
    tags=["cloud", "ist-daten"],
) as dag:

    gcp_enabled = ShortCircuitOperator(task_id="gcp_enabled", python_callable=_gcp_enabled)

    # The file may be published late: wait about 10, 20, 40 minutes.
    ingest_to_gcs = BashOperator(
        task_id="ingest_to_gcs",
        bash_command=f"python /opt/airflow/src/cloud/ingest_to_gcs.py {DATE_ARG}",
        retries=3,
        retry_delay=pendulum.duration(minutes=10),
        retry_exponential_backoff=True,
    )

    (
        gcp_enabled
        >> ingest_to_gcs
        >> _sql_task("bq_dims_static", "00_dim_stop_dim_date.sql")
        >> _sql_task("bq_stage", "01_stg_stop_event.sql")
        >> _sql_task("bq_fact", "02_fact_stop_event.sql")
        >> _dq_task("fact")
        >> _sql_task("bq_dim_line", "03_dim_line.sql")
        >> _sql_task("bq_mart", "04_mart_punctuality.sql")
        >> _dq_task("mart")
    )
