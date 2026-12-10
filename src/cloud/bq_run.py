"""
Run one SQL script of sql/bigquery/ in BigQuery.

Usage:
    python bq_run.py --sql /opt/airflow/sql/bigquery/02_fact_stop_event.sql --date 2026-12-07

The scripts use table names without a dataset; the dataset ($BQ_DATASET) is set
as the job's default, so no text is replaced in the SQL. The operating day is the
query parameter @day. Any error (including a failed ASSERT) raises, so the Airflow
task fails; an open transaction is rolled back by BigQuery.
"""

import argparse
import logging
import os
import sys
from datetime import date
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)


def get_client():
    """BigQuery client with the warehouse as default dataset and location."""
    from google.cloud import bigquery

    project = os.environ.get("GCP_PROJECT_ID", "").strip()
    if not project:
        raise RuntimeError("GCP_PROJECT_ID is not set (see .env.example)")
    dataset = f"{project}.{os.environ.get('BQ_DATASET', '').strip() or 'sbb_punctuality'}"
    location = bigquery.Client(project=project).get_dataset(dataset).location
    return bigquery.Client(
        project=project,
        location=location,
        default_query_job_config=bigquery.QueryJobConfig(default_dataset=dataset),
    )


def run_script(client, sql: str, day: date):
    from google.cloud import bigquery

    params = [bigquery.ScalarQueryParameter("day", "DATE", day)] if "@day" in sql else []
    job = client.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=params))
    job.result()
    return job


def main() -> int:
    parser = argparse.ArgumentParser(description="Run a BigQuery SQL script for one operating day")
    parser.add_argument("--sql", required=True, type=Path, help="Path to the .sql file")
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="Operating day (YYYY-MM-DD)")
    args = parser.parse_args()

    job = run_script(get_client(), args.sql.read_text(encoding="utf-8"), args.date)
    log.info("%s done for %s: job %s, %.1f MB processed", args.sql.name, args.date,
             job.job_id, (job.total_bytes_processed or 0) / 1e6)
    return 0


if __name__ == "__main__":
    sys.exit(main())
