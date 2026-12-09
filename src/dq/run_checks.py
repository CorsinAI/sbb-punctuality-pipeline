"""
Data-quality checks for one operating day.

Usage:
    python run_checks.py --date 2026-10-20 --layer fact
    python run_checks.py --date 2026-10-20 --layer mart

Layers (= the DAG task that runs them):
- fact: runs after transform_fact and gates transform_mart. Checks the
  ingestion log, staging and the fact table: completeness, volume against
  recent history, unique grain, row-level validity, internal consistency.
- mart: runs after transform_mart. Reconciles the mart with the fact table,
  checks value ranges and freshness.

Each check is one SQL query returning a single number. The number is compared
with warn/fail thresholds:
- fail → the task exits with code 1, so the Airflow run is marked failed and
  (for the fact layer) bad data never reaches the mart.
- warn → logged and stored, the run continues.
- skip → the query returned NULL (e.g. no history yet for a relative check).

All results are written to public.dq_check_result (DELETE + INSERT per day
and layer), so they are stored even when the run fails and can be shown in
Grafana.

Design decisions:
- Plain SQL instead of a framework (Great Expectations, Soda): ~15 checks
  against one Postgres database do not justify another dependency, and the
  SQL is easy to read and to port to BigQuery.
- Relative thresholds (percentages) for row-level problems: a single odd row
  in ~5k should not stop the pipeline, but a systematic problem should.
- Freshness only warns: during a backfill of old days the newest loaded day
  is legitimately far in the past.
"""

import argparse
import logging
import os
import sys
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from pathlib import Path

import psycopg2

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

DQ_SCHEMA_SQL = Path(__file__).resolve().parents[2] / "sql" / "dq_schema.sql"
DEFAULT_SEEDS = "/opt/airflow/seeds/stops_central_ch.csv"

# Regex for the two timestamp formats in the source (see transform_fact.sql)
TS_REGEX = r"^\d{2}\.\d{2}\.\d{4} \d{2}:\d{2}(:\d{2})?$"


@dataclass(frozen=True)
class Check:
    name: str
    layer: str
    description: str
    sql: str
    fail_above: float | None = None
    fail_below: float | None = None
    warn_above: float | None = None
    warn_below: float | None = None

    def evaluate(self, value: float | None) -> str:
        """Return 'pass', 'warn', 'fail' or 'skip' for a check value."""
        if value is None:
            return "skip"
        if (self.fail_above is not None and value > self.fail_above) or (
            self.fail_below is not None and value < self.fail_below
        ):
            return "fail"
        if (self.warn_above is not None and value > self.warn_above) or (
            self.warn_below is not None and value < self.warn_below
        ):
            return "warn"
        return "pass"

    def rule(self) -> str:
        """Human-readable thresholds, stored next to the result."""
        parts = []
        if self.fail_below is not None and self.fail_below == self.fail_above:
            return f"fail if != {self.fail_below:g}"
        if self.fail_below is not None:
            parts.append(f"fail < {self.fail_below:g}")
        if self.fail_above is not None:
            parts.append(f"fail > {self.fail_above:g}")
        if self.warn_below is not None:
            parts.append(f"warn < {self.warn_below:g}")
        if self.warn_above is not None:
            parts.append(f"warn > {self.warn_above:g}")
        return ", ".join(parts)


# Query parameters:
#   %(day)s             operating day as DATE (fact/mart tables, ingest log)
#   %(day_text)s        operating day as DD.MM.YYYY (staging.raw_stop_event)
#   %(expected_stops)s  number of stops in the seed file
# Every query returns exactly one row with one numeric column (or NULL = skip).

# Fact rows of the day, used by several percentage checks.
_FACT_ROWS = "(SELECT NULLIF(COUNT(*), 0) FROM public.fact_stop_event WHERE betriebstag = %(day)s)"

CHECKS: list[Check] = [
    # ---- completeness & volume ------------------------------------------
    Check(
        name="ingest_log_present",
        layer="fact",
        description="The ingestion wrote a run-log row for the day.",
        sql="SELECT COUNT(*) FROM staging.ingest_run_log WHERE betriebstag = %(day)s",
        fail_below=1,
    ),
    Check(
        name="bad_line_pct",
        layer="fact",
        description="Share of CSV lines with a wrong field count (quarantined, not loaded).",
        sql="""
            SELECT 100.0 * bad_lines / NULLIF(file_rows, 0)
            FROM staging.ingest_run_log WHERE betriebstag = %(day)s
        """,
        warn_above=0,
        fail_above=0.1,
    ),
    Check(
        name="staging_rows",
        layer="fact",
        description="Rows loaded into staging for our stops (normally ~5k per day).",
        sql="SELECT COUNT(*) FROM staging.raw_stop_event WHERE betriebstag = %(day_text)s",
        fail_below=1000,
    ),
    Check(
        name="missing_stops",
        layer="fact",
        description="Seed stops without a single event in staging.",
        sql="""
            SELECT %(expected_stops)s - COUNT(DISTINCT stop_id)
            FROM staging.raw_stop_event WHERE betriebstag = %(day_text)s
        """,
        warn_above=0,
        fail_above=5,
    ),
    Check(
        name="fact_rows_vs_7d_median_pct",
        layer="fact",
        description="Fact rows of the day as % of the median of the previous 7 loaded days.",
        sql="""
            WITH hist AS (
                SELECT betriebstag, COUNT(*) AS n
                FROM public.fact_stop_event
                WHERE betriebstag BETWEEN %(day)s - 7 AND %(day)s - 1
                GROUP BY betriebstag
            )
            SELECT 100.0 * (SELECT COUNT(*) FROM public.fact_stop_event WHERE betriebstag = %(day)s)
                   / NULLIF(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY n), 0)
            FROM hist
        """,
        fail_below=30,
        warn_below=60,
        warn_above=150,
    ),
    # ---- staging -> fact consistency ------------------------------------
    Check(
        name="fact_vs_staging_row_diff",
        layer="fact",
        description="Fact rows minus staging rows that are not pass-throughs (must be 0).",
        sql="""
            SELECT (SELECT COUNT(*) FROM public.fact_stop_event WHERE betriebstag = %(day)s)
                 - (SELECT COUNT(*) FROM staging.raw_stop_event
                    WHERE betriebstag = %(day_text)s
                      AND LOWER(COALESCE(durchfahrt_tf, '')) != 'true')
        """,
        fail_above=0,
        fail_below=0,
    ),
    # ---- unique grain -----------------------------------------------------
    Check(
        name="duplicate_grain_pct",
        layer="fact",
        description="% of fact rows that duplicate the grain (betriebstag, fahrt_bezeichner, stop_id).",
        sql=f"""
            SELECT 100.0 * COALESCE(SUM(n - 1), 0) / {_FACT_ROWS}
            FROM (
                SELECT COUNT(*) AS n
                FROM public.fact_stop_event
                WHERE betriebstag = %(day)s
                GROUP BY fahrt_bezeichner, stop_id
                HAVING COUNT(*) > 1
            ) d
        """,
        warn_above=0,
        fail_above=1,
    ),
    # ---- row-level validity -----------------------------------------------
    Check(
        name="unparseable_timestamp_pct",
        layer="fact",
        description="% of staging rows with a non-empty time field in an unknown format.",
        sql=f"""
            SELECT 100.0 * COUNT(*) FILTER (WHERE
                       (COALESCE(ankunftszeit, '') != '' AND ankunftszeit !~ '{TS_REGEX}')
                    OR (COALESCE(an_prognose,  '') != '' AND an_prognose  !~ '{TS_REGEX}')
                    OR (COALESCE(abfahrtszeit, '') != '' AND abfahrtszeit !~ '{TS_REGEX}')
                    OR (COALESCE(ab_prognose,  '') != '' AND ab_prognose  !~ '{TS_REGEX}'))
                   / NULLIF(COUNT(*), 0)
            FROM staging.raw_stop_event WHERE betriebstag = %(day_text)s
        """,
        warn_above=0,
        fail_above=1,
    ),
    Check(
        name="no_schedule_time_pct",
        layer="fact",
        description="% of fact rows with neither a scheduled arrival nor departure.",
        sql=f"""
            SELECT 100.0 * COUNT(*) FILTER (WHERE ankunftszeit IS NULL AND abfahrtszeit IS NULL)
                   / {_FACT_ROWS}
            FROM public.fact_stop_event WHERE betriebstag = %(day)s
        """,
        warn_above=0,
        fail_above=1,
    ),
    Check(
        name="schedule_outside_day_pct",
        layer="fact",
        description="% of fact rows scheduled outside the operating day (or the night after it).",
        sql=f"""
            SELECT 100.0 * COUNT(*) FILTER (
                       WHERE COALESCE(ankunftszeit, abfahrtszeit)::DATE
                             NOT BETWEEN %(day)s AND %(day)s + 1)
                   / {_FACT_ROWS}
            FROM public.fact_stop_event WHERE betriebstag = %(day)s
        """,
        warn_above=0,
        fail_above=1,
    ),
    Check(
        name="implausible_delay_pct",
        layer="fact",
        description="% of non-cancelled fact rows with a delay below -15 min or above +6 h.",
        sql=f"""
            SELECT 100.0 * COUNT(*) FILTER (WHERE NOT faellt_aus_tf AND (
                       arrival_delay_seconds   NOT BETWEEN -900 AND 21600
                    OR departure_delay_seconds NOT BETWEEN -900 AND 21600))
                   / {_FACT_ROWS}
            FROM public.fact_stop_event WHERE betriebstag = %(day)s
        """,
        warn_above=0,
        fail_above=1,
    ),
    Check(
        name="on_time_flag_mismatch",
        layer="fact",
        description="Fact rows where is_on_time disagrees with arrival_delay_seconds < 180 (must be 0).",
        sql="""
            SELECT COUNT(*) FROM public.fact_stop_event
            WHERE betriebstag = %(day)s
              AND is_on_time IS DISTINCT FROM (arrival_delay_seconds < 180)
        """,
        fail_above=0,
    ),
    Check(
        name="measured_arrival_pct",
        layer="fact",
        description="% of non-cancelled arrivals with a measured (REAL) time, i.e. that count towards punctuality.",
        sql="""
            SELECT 100.0 * COUNT(*) FILTER (WHERE an_prognose_status = 'REAL')
                   / NULLIF(COUNT(*), 0)
            FROM public.fact_stop_event
            WHERE betriebstag = %(day)s AND ankunftszeit IS NOT NULL AND NOT faellt_aus_tf
        """,
        warn_below=85,
    ),
    Check(
        name="cancelled_pct",
        layer="fact",
        description="% of fact rows that are cancellations (high values can be real disruptions).",
        sql=f"""
            SELECT 100.0 * COUNT(*) FILTER (WHERE faellt_aus_tf) / {_FACT_ROWS}
            FROM public.fact_stop_event WHERE betriebstag = %(day)s
        """,
        warn_above=10,
    ),
    # ---- mart ---------------------------------------------------------------
    Check(
        name="mart_vs_fact_trip_diff",
        layer="mart",
        description="SUM(total_trips) in the mart minus fact rows with a schedule time (must be 0).",
        sql="""
            SELECT (SELECT COALESCE(SUM(total_trips), 0) FROM public.mart_punctuality
                    WHERE betriebstag = %(day)s)
                 - (SELECT COUNT(*) FROM public.fact_stop_event
                    WHERE betriebstag = %(day)s
                      AND COALESCE(ankunftszeit, abfahrtszeit) IS NOT NULL)
        """,
        fail_above=0,
        fail_below=0,
    ),
    Check(
        name="mart_rows",
        layer="mart",
        description="Mart rows for the day.",
        sql="SELECT COUNT(*) FROM public.mart_punctuality WHERE betriebstag = %(day)s",
        fail_below=1,
    ),
    Check(
        name="mart_invalid_rows",
        layer="mart",
        description="Mart rows with out-of-range or inconsistent counts/percentages (must be 0).",
        sql="""
            SELECT COUNT(*) FROM public.mart_punctuality
            WHERE betriebstag = %(day)s
              AND (   hour_of_day NOT BETWEEN 0 AND 23
                   OR on_time_pct NOT BETWEEN 0 AND 100
                   OR on_time_trips > trips_with_delay
                   OR trips_with_delay + cancelled_trips > total_trips)
        """,
        fail_above=0,
    ),
    Check(
        name="freshness_days",
        layer="mart",
        description="Days between today and the newest operating day in the mart.",
        sql="SELECT CURRENT_DATE - MAX(betriebstag) FROM public.mart_punctuality",
        warn_above=2,
    ),
]


def count_seed_stops(seeds_path: str) -> int:
    """Number of stops in the seed CSV (header excluded, blank lines ignored)."""
    with open(seeds_path, encoding="utf-8") as f:
        return sum(1 for line in f if line.strip()) - 1


def run_checks(conn, day: date, layer: str, expected_stops: int) -> list[dict]:
    """Run all checks of a layer, store the results, return them."""
    params = {
        "day": day,
        "day_text": day.strftime("%d.%m.%Y"),
        "expected_stops": expected_stops,
    }
    results = []
    with conn:
        with conn.cursor() as cur:
            cur.execute(DQ_SCHEMA_SQL.read_text())
            for check in (c for c in CHECKS if c.layer == layer):
                cur.execute(check.sql, params)
                row = cur.fetchone()  # no row (e.g. no ingest log yet) → skip
                raw = row[0] if row else None
                value = float(raw) if isinstance(raw, (int, float, Decimal)) else None
                results.append({
                    "check": check,
                    "value": value,
                    "status": check.evaluate(value),
                })

            cur.execute(
                "DELETE FROM public.dq_check_result WHERE betriebstag = %s AND layer = %s",
                (day, layer),
            )
            for r in results:
                cur.execute(
                    """
                    INSERT INTO public.dq_check_result
                        (betriebstag, layer, check_name, value, status, rule, description)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    """,
                    (day, layer, r["check"].name, r["value"], r["status"],
                     r["check"].rule(), r["check"].description),
                )
    return results


def build_conn():
    """Build a psycopg2 connection from environment variables."""
    return psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ.get("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Run data-quality checks for one operating day")
    parser.add_argument("--date", required=True, help="Operating day (YYYY-MM-DD)")
    parser.add_argument("--layer", required=True, choices=sorted({c.layer for c in CHECKS}))
    parser.add_argument("--seeds", default=DEFAULT_SEEDS, help="Seed CSV with the stop list")
    args = parser.parse_args()

    day = date.fromisoformat(args.date)
    conn = build_conn()
    try:
        results = run_checks(conn, day, args.layer, count_seed_stops(args.seeds))
    finally:
        conn.close()

    log_level = {"pass": logging.INFO, "skip": logging.INFO,
                 "warn": logging.WARNING, "fail": logging.ERROR}
    for r in results:
        value = "NULL" if r["value"] is None else f"{r['value']:g}"
        log.log(log_level[r["status"]], "%-4s %-28s value=%-10s (%s)",
                r["status"].upper(), r["check"].name, value, r["check"].rule())

    failed = [r["check"].name for r in results if r["status"] == "fail"]
    if failed:
        log.error("DQ layer '%s' FAILED for %s: %s", args.layer, day, ", ".join(failed))
        return 1
    log.info("DQ layer '%s' passed for %s (%d checks)", args.layer, day, len(results))
    return 0


if __name__ == "__main__":
    sys.exit(main())
