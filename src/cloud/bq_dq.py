"""
Data-quality checks on the BigQuery tables for one operating day.

Usage:
    python bq_dq.py --date 2026-12-07 --layer fact
    python bq_dq.py --date 2026-12-07 --layer mart

Same principle as the Postgres checks: each check is one query returning one
number, compared with warn/fail thresholds (class Check from src/dq/run_checks.py).
A fail ends with exit code 1, which stops the DAG: after a failed fact layer the
mart is not rebuilt. NULL or no row means skip. Results go to dq_check_result.

Counts of lines in the source file come from the metadata that ingest_to_gcs.py
stores on the raw object: BigQuery does not report how many bad lines it skipped.
"""

import argparse
import logging
import os
import re
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dq"))
from bq_run import get_client  # noqa: E402
from ingest_to_gcs import raw_object_name, require_env  # noqa: E402
from run_checks import Check  # noqa: E402

log = logging.getLogger(__name__)

# Query parameters: @day, and for the lake checks @file_rows and @bad_lines.
_FACT = "FROM fact_stop_event WHERE betriebstag = @day"
_STG = "FROM stg_stop_event WHERE betriebstag = @day"


def _bad_time(col: str) -> str:
    return (f"(COALESCE({col}, '') != ''"
            f" AND SAFE.PARSE_DATETIME('%d.%m.%Y %H:%M:%S', {col}) IS NULL"
            f" AND SAFE.PARSE_DATETIME('%d.%m.%Y %H:%M', {col}) IS NULL)")


CHECKS = [
    # ---- lake -------------------------------------------------------------
    Check(
        name="bad_line_pct", layer="fact",
        description="% of CSV lines with a wrong field count (quarantined, not loaded).",
        sql="SELECT 100 * SAFE_DIVIDE(@bad_lines, @file_rows)",
        warn_above=0, fail_above=0.1,
    ),
    Check(
        name="lake_row_diff_pct", layer="fact",
        description="Difference between good lines counted at ingestion and rows BigQuery reads, in %.",
        sql="""
            SELECT 100 * SAFE_DIVIDE(ABS(@file_rows - @bad_lines - COUNT(*)), @file_rows)
            FROM raw_ist_daten_ext WHERE operating_day = @day
        """,
        warn_above=0, fail_above=0.1,
    ),
    # ---- staging ------------------------------------------------------------
    Check(
        name="staging_rows", layer="fact",
        description="Rows in staging (normally ~5k per day).",
        sql=f"SELECT COUNT(*) {_STG}",
        fail_below=1000,
    ),
    Check(
        name="missing_stops", layer="fact",
        description="Stops of dim_stop without a single event.",
        sql=f"SELECT (SELECT COUNT(*) FROM dim_stop) - COUNT(DISTINCT stop_id) {_STG}",
        warn_above=0,
    ),
    Check(
        name="wrong_operating_day", layer="fact",
        description="Staging rows whose BETRIEBSTAG differs from the folder's day (must be 0).",
        sql=f"SELECT COUNTIF(betriebstag_text IS DISTINCT FROM FORMAT_DATE('%d.%m.%Y', betriebstag)) {_STG}",
        fail_above=0,
    ),
    Check(
        name="unparseable_timestamp_pct", layer="fact",
        description="% of staging rows with a time that cannot be parsed.",
        sql="SELECT 100 * SAFE_DIVIDE(COUNTIF("
            + " OR ".join(map(_bad_time, ("ankunftszeit", "an_prognose", "abfahrtszeit", "ab_prognose")))
            + f"), COUNT(*)) {_STG}",
        warn_above=0.5, fail_above=2,
    ),
    # ---- fact -----------------------------------------------------------------
    Check(
        name="fact_vs_staging_row_diff", layer="fact",
        description="Fact rows minus staging rows (must be 0).",
        sql=f"SELECT (SELECT COUNT(*) {_FACT}) - (SELECT COUNT(*) {_STG})",
        fail_above=0, fail_below=0,
    ),
    Check(
        name="duplicate_grain_rows", layer="fact",
        description="Surplus rows on the grain (betriebstag, fahrt_bezeichner, stop_id) (must be 0).",
        sql=f"""
            SELECT COALESCE(SUM(n - 1), 0)
            FROM (SELECT COUNT(*) AS n {_FACT} GROUP BY fahrt_bezeichner, stop_id)
        """,
        fail_above=0,
    ),
    Check(
        name="null_key_rows", layer="fact",
        description="Fact rows with an empty key or line text (must be 0).",
        sql=f"""
            SELECT COUNTIF(COALESCE(fahrt_bezeichner, '') = '' OR stop_id IS NULL
                           OR line_key IS NULL OR linien_text IS NULL) {_FACT}
        """,
        fail_above=0,
    ),
    Check(
        name="implausible_delay_pct", layer="fact",
        description="% of non-cancelled fact rows with a delay below -10 min or above 4 h.",
        sql=f"""
            SELECT 100 * SAFE_DIVIDE(COUNTIF(NOT faellt_aus_tf AND (
                       arrival_delay_seconds   NOT BETWEEN -600 AND 14400
                    OR departure_delay_seconds NOT BETWEEN -600 AND 14400)), COUNT(*)) {_FACT}
        """,
        warn_above=0, fail_above=1,
    ),
    Check(
        name="measured_arrival_pct", layer="fact",
        description="% of non-cancelled arrivals with a measured (REAL) time.",
        sql=f"""
            SELECT 100 * SAFE_DIVIDE(COUNTIF(an_prognose_status = 'REAL'), COUNT(*)) {_FACT}
              AND ankunftszeit IS NOT NULL AND NOT faellt_aus_tf
        """,
        warn_below=85,
    ),
    Check(
        name="fact_rows_vs_median_pct", layer="fact",
        description="Fact rows as % of the median of the last 7 loaded days (within 4 weeks).",
        sql=f"""
            WITH hist AS (
                SELECT betriebstag, COUNT(*) AS n
                FROM fact_stop_event
                WHERE betriebstag BETWEEN DATE_SUB(@day, INTERVAL 28 DAY) AND DATE_SUB(@day, INTERVAL 1 DAY)
                GROUP BY betriebstag
                ORDER BY betriebstag DESC
                LIMIT 7
            )
            SELECT 100 * SAFE_DIVIDE((SELECT COUNT(*) {_FACT}), PERCENTILE_CONT(n, 0.5) OVER ())
            FROM hist
            LIMIT 1
        """,
        warn_below=70, warn_above=130, fail_below=40, fail_above=160,
    ),
    # ---- mart -------------------------------------------------------------------
    Check(
        name="mart_vs_fact_trip_diff", layer="mart",
        description="SUM(total_trips) minus fact rows with a scheduled time (must be 0).",
        sql=f"""
            SELECT (SELECT COALESCE(SUM(total_trips), 0) FROM mart_punctuality WHERE betriebstag = @day)
                 - (SELECT COUNT(*) {_FACT} AND COALESCE(ankunftszeit, abfahrtszeit) IS NOT NULL)
        """,
        fail_above=0, fail_below=0,
    ),
    Check(
        name="mart_invalid_rows", layer="mart",
        description="Mart rows with a percentage outside 0..100 or inconsistent counts (must be 0).",
        sql="""
            SELECT COUNTIF(on_time_pct NOT BETWEEN 0 AND 100
                           OR on_time_trips > trips_with_delay
                           OR trips_with_delay + cancelled_trips > total_trips)
            FROM mart_punctuality WHERE betriebstag = @day
        """,
        fail_above=0,
    ),
    Check(
        name="fact_without_dim_line", layer="mart",
        description="Fact rows whose line_key is not in dim_line (must be 0).",
        sql=f"""
            SELECT COUNT(*) {_FACT}
              AND NOT EXISTS (SELECT 1 FROM dim_line AS d WHERE d.line_key = fact_stop_event.line_key)
        """,
        fail_above=0,
    ),
]

SAVE_SQL = """
BEGIN TRANSACTION;
DELETE FROM dq_check_result WHERE betriebstag = @day AND layer = @layer;
INSERT INTO dq_check_result
  (betriebstag, layer, check_name, value, status, rule, description, checked_at)
SELECT @day, @layer, check_name, value, status, rule, description, CURRENT_DATETIME('Europe/Zurich')
FROM UNNEST(@results);
COMMIT TRANSACTION;
"""


def lake_counts(day: date) -> dict:
    """file_rows and bad_lines of the raw object, as counted at ingestion."""
    from google.cloud import storage

    bucket = storage.Client(project=require_env("GCP_PROJECT_ID")).bucket(require_env("GCS_BUCKET"))
    blob = bucket.get_blob(raw_object_name(day))
    if blob is None:
        raise RuntimeError(f"No raw file in the lake for {day} (run ingest_to_gcs first)")
    return {key: int(blob.metadata[key]) for key in ("file_rows", "bad_lines")}


def run_checks(client, day: date, layer: str, counts: dict) -> list[dict]:
    """Run all checks of a layer, store the results, return them."""
    from google.cloud import bigquery as bq

    values = {"day": day, **counts}
    results = []
    for check in (c for c in CHECKS if c.layer == layer):
        params = [
            bq.ScalarQueryParameter(name, "DATE" if name == "day" else "INT64", values[name])
            for name in sorted(set(re.findall(r"@(\w+)", check.sql)))
        ]
        job = client.query(check.sql, job_config=bq.QueryJobConfig(query_parameters=params))
        row = next(iter(job.result()), None)
        value = float(row[0]) if row is not None and row[0] is not None else None
        results.append({"check": check, "value": value, "status": check.evaluate(value)})

    structs = [
        bq.StructQueryParameter(
            None,
            bq.ScalarQueryParameter("check_name", "STRING", r["check"].name),
            bq.ScalarQueryParameter("value", "FLOAT64", r["value"]),
            bq.ScalarQueryParameter("status", "STRING", r["status"]),
            bq.ScalarQueryParameter("rule", "STRING", r["check"].rule()),
            bq.ScalarQueryParameter("description", "STRING", r["check"].description),
        )
        for r in results
    ]
    client.query(SAVE_SQL, job_config=bq.QueryJobConfig(query_parameters=[
        bq.ScalarQueryParameter("day", "DATE", day),
        bq.ScalarQueryParameter("layer", "STRING", layer),
        bq.ArrayQueryParameter("results", "STRUCT", structs),
    ])).result()
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description="Run BigQuery data-quality checks for one operating day")
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="Operating day (YYYY-MM-DD)")
    parser.add_argument("--layer", required=True, choices=["fact", "mart"])
    args = parser.parse_args()

    counts = lake_counts(args.date) if args.layer == "fact" else {}
    results = run_checks(get_client(), args.date, args.layer, counts)

    levels = {"warn": logging.WARNING, "fail": logging.ERROR}
    for r in results:
        value = "NULL" if r["value"] is None else f"{r['value']:g}"
        log.log(levels.get(r["status"], logging.INFO), "%-4s %-26s value=%-10s (%s)",
                r["status"].upper(), r["check"].name, value, r["check"].rule())

    failed = [r["check"].name for r in results if r["status"] == "fail"]
    if failed:
        log.error("DQ layer '%s' FAILED for %s: %s", args.layer, args.date, ", ".join(failed))
        return 1
    log.info("DQ layer '%s' passed for %s (%d checks)", args.layer, args.date, len(results))
    return 0


if __name__ == "__main__":
    sys.exit(main())
