"""
Cloud path: raw file → GCS, curated tables → BigQuery, for one operating day.

Usage:
    python gcp_export.py --date 2026-12-07 --step raw
    python gcp_export.py --date 2026-12-07 --step warehouse

Steps (= DAG tasks):
- raw (upload_raw_gcs): uploads data/raw/<date>_istdaten.csv to
  gs://$GCS_BUCKET/raw/ist-daten/betriebstag=<date>/<date>_istdaten.csv.
  Skipped if the object already exists with the same MD5.
- warehouse (load_bigquery): reads the day's rows of fact_stop_event and
  mart_punctuality from Postgres and loads them into the BigQuery partition
  table$YYYYMMDD with WRITE_TRUNCATE, then checks the row count in BigQuery.

Switched off unless GCP_ENABLED=true: the script then exits with code 99,
which Airflow's BashOperator reports as "skipped" (not failed), so the local
stack keeps working without a cloud account.

Configuration (environment, from .env):
    GCP_ENABLED, GCP_PROJECT_ID, GCS_BUCKET, BQ_DATASET,
    GOOGLE_APPLICATION_CREDENTIALS (path to the service-account key)

Design decisions:
- Postgres stays the processing database (transformations + DQ checks);
  BigQuery receives the already checked result. load_bigquery runs after
  dq_mart, so data that failed a check never reaches the warehouse.
- Idempotency: WRITE_TRUNCATE on the partition decorator replaces exactly one
  operating day; reruns and backfills never create duplicates.
- Schema: taken from the existing BigQuery table (defined in Terraform), so
  infra/terraform/schemas/ is the single source of truth.
- Load via newline-delimited JSON (load_table_from_json): ~5k rows per day,
  no pyarrow dependency and no temporary files needed.
"""

import argparse
import base64
import hashlib
import logging
import os
import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import psycopg2
import psycopg2.extras

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

EXIT_SKIPPED = 99  # BashOperator default skip_on_exit_code

# Postgres table → BigQuery table (same name). Columns come from the BigQuery
# schema; Postgres must have all of them.
TABLES = ["fact_stop_event", "mart_punctuality"]


def gcp_enabled() -> bool:
    return os.environ.get("GCP_ENABLED", "false").strip().lower() in ("1", "true", "yes")


def require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is not set (see .env.example)")
    return value


def raw_object_name(day: date) -> str:
    """GCS object path of the raw file (Hive-style folder per operating day)."""
    return f"raw/ist-daten/betriebstag={day.isoformat()}/{day.isoformat()}_istdaten.csv"


def file_md5_b64(path: Path) -> str:
    """MD5 of a file, base64-encoded like GCS's blob.md5_hash."""
    md5 = hashlib.md5()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(8 * 1024 * 1024), b""):
            md5.update(chunk)
    return base64.b64encode(md5.digest()).decode()


def to_json_value(value):
    """Convert a Postgres value to something BigQuery's JSON load accepts."""
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")  # DATETIME, no timezone
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)  # NUMERIC as string keeps exact precision
    return value


def upload_raw(day: date, data_dir: Path) -> None:
    from google.cloud import storage

    bucket_name = require_env("GCS_BUCKET")
    local = data_dir / f"{day.isoformat()}_istdaten.csv"
    if not local.exists():
        raise FileNotFoundError(f"Raw file not found: {local} (run download_and_load first)")

    client = storage.Client(project=require_env("GCP_PROJECT_ID"))
    blob = client.bucket(bucket_name).blob(raw_object_name(day))
    uri = f"gs://{bucket_name}/{blob.name}"

    local_md5 = file_md5_b64(local)
    if blob.exists():
        blob.reload()
        if blob.md5_hash == local_md5:
            log.info("%s already up to date (same MD5), skipping upload", uri)
            return

    log.info("Uploading %s (%d MB) → %s", local, local.stat().st_size // 2**20, uri)
    blob.chunk_size = 32 * 1024 * 1024  # resumable upload in 32 MB chunks
    blob.upload_from_filename(str(local), content_type="text/csv", timeout=600)
    blob.reload()
    if blob.md5_hash != local_md5:
        raise RuntimeError(f"MD5 mismatch after upload of {uri}")
    log.info("Upload complete, MD5 verified")


def fetch_rows(conn, table: str, columns: list[str], day: date) -> list[dict]:
    cols = ", ".join(columns)
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(f"SELECT {cols} FROM public.{table} WHERE betriebstag = %s", (day,))
        return [{k: to_json_value(v) for k, v in row.items()} for row in cur.fetchall()]


def load_warehouse(day: date, pg_conn) -> None:
    from google.cloud import bigquery

    project = require_env("GCP_PROJECT_ID")
    dataset = os.environ.get("BQ_DATASET", "").strip() or "sbb_punctuality"
    client = bigquery.Client(project=project)

    for table in TABLES:
        table_id = f"{project}.{dataset}.{table}"
        bq_table = client.get_table(table_id)
        columns = [field.name for field in bq_table.schema]
        rows = fetch_rows(pg_conn, table, columns, day)
        if not rows:
            raise RuntimeError(f"No rows in Postgres {table} for {day}; nothing to load")

        partition = f"{table_id}${day.strftime('%Y%m%d')}"
        job_config = bigquery.LoadJobConfig(
            schema=bq_table.schema,
            source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        log.info("Loading %d rows into %s", len(rows), partition)
        client.load_table_from_json(rows, partition, job_config=job_config).result()

        # Verify: the partition holds exactly the rows we sent.
        query = f"SELECT COUNT(*) AS n FROM `{table_id}` WHERE betriebstag = @day"
        params = [bigquery.ScalarQueryParameter("day", "DATE", day)]
        n = next(iter(client.query(
            query, job_config=bigquery.QueryJobConfig(query_parameters=params)
        ).result())).n
        if n != len(rows):
            raise RuntimeError(f"{table}: BigQuery has {n} rows for {day}, Postgres {len(rows)}")
        log.info("%s: %d rows verified in BigQuery", table, n)


def build_pg_conn():
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Export one operating day to GCS / BigQuery")
    parser.add_argument("--date", required=True, help="Operating day (YYYY-MM-DD)")
    parser.add_argument("--step", required=True, choices=["raw", "warehouse"])
    parser.add_argument("--data-dir", default="/opt/airflow/data/raw",
                        help="Directory with the downloaded raw CSV files")
    args = parser.parse_args()

    if not gcp_enabled():
        log.info("GCP_ENABLED is not true: skipping cloud step '%s'", args.step)
        return EXIT_SKIPPED

    day = date.fromisoformat(args.date)
    if args.step == "raw":
        upload_raw(day, Path(args.data_dir))
    else:
        conn = build_pg_conn()
        try:
            load_warehouse(day, conn)
        finally:
            conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
