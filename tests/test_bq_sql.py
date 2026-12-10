"""Checks on sql/bigquery/*.sql that need no BigQuery."""
import json
import re
from pathlib import Path

import pytest

import bq_dq
import ingest_to_gcs

REPO = Path(__file__).resolve().parents[1]
SQL = REPO / "sql" / "bigquery"
SCHEMAS = REPO / "infra" / "terraform" / "schemas"
DAILY = {
    "01_stg_stop_event.sql": "stg_stop_event",
    "02_fact_stop_event.sql": "fact_stop_event",
    "04_mart_punctuality.sql": "mart_punctuality",
}


@pytest.mark.parametrize("file, table", DAILY.items())
def test_day_is_replaced_in_one_transaction_after_the_guard(file, table):
    sql = (SQL / file).read_text(encoding="utf-8")
    steps = ["ASSERT (", "BEGIN TRANSACTION;", f"DELETE FROM {table} WHERE betriebstag = @day;",
             f"INSERT INTO {table} (", "COMMIT TRANSACTION;"]
    positions = [sql.index(s) for s in steps]
    assert positions == sorted(positions)


def test_external_table_columns_match_the_source_header():
    """CSV columns are mapped by position, so the order matters."""
    schema = json.loads((SCHEMAS / "raw_ist_daten.json").read_text(encoding="utf-8"))
    assert [c["name"] for c in schema] == ingest_to_gcs.LAKE_COLUMNS


@pytest.mark.parametrize("file", sorted(SQL.glob("*.sql")), ids=lambda f: f.name)
def test_inserted_columns_are_the_terraform_columns(file):
    """Every INSERT fills exactly the columns that Terraform defines."""
    for table, cols in re.findall(r"INSERT INTO (\w+) \((.*?)\)", file.read_text(encoding="utf-8"), re.S):
        schema = json.loads((SCHEMAS / f"{table}.json").read_text(encoding="utf-8"))
        assert {c.strip() for c in cols.split(",")} == {c["name"] for c in schema}, table


def test_dq_checks_are_well_formed():
    names = [c.name for c in bq_dq.CHECKS]
    assert len(names) == len(set(names))
    for c in bq_dq.CHECKS:
        assert c.layer in {"fact", "mart"} and c.rule(), c.name
        assert set(re.findall(r"@(\w+)", c.sql)) <= {"day", "file_rows", "bad_lines"}, c.name
