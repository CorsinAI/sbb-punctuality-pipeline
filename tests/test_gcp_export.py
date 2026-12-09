"""Unit tests for src/cloud/gcp_export.py (no GCP access needed)."""
import base64
import hashlib
import json
import sys
from datetime import date, datetime
from decimal import Decimal

import pytest

import gcp_export


def test_disabled_exits_with_skip_code(monkeypatch):
    monkeypatch.delenv("GCP_ENABLED", raising=False)
    monkeypatch.setattr(sys, "argv", ["gcp_export.py", "--date", "2026-12-07", "--step", "raw"])
    assert gcp_export.main() == 99  # BashOperator shows exit 99 as "skipped"


@pytest.mark.parametrize("value, enabled", [("true", True), ("TRUE", True), ("1", True),
                                            ("false", False), ("", False), ("no", False)])
def test_gcp_enabled(monkeypatch, value, enabled):
    monkeypatch.setenv("GCP_ENABLED", value)
    assert gcp_export.gcp_enabled() is enabled


def test_raw_object_name_is_hive_style_per_day():
    assert gcp_export.raw_object_name(date(2026, 12, 7)) == (
        "raw/ist-daten/betriebstag=2026-12-07/2026-12-07_istdaten.csv"
    )


def test_to_json_value_matches_bigquery_types():
    assert gcp_export.to_json_value(datetime(2026, 12, 7, 7, 5, 30)) == "2026-12-07 07:05:30"
    assert gcp_export.to_json_value(date(2026, 12, 7)) == "2026-12-07"
    assert gcp_export.to_json_value(Decimal("96.25")) == "96.25"
    for v in (None, True, 42, "S1"):
        assert gcp_export.to_json_value(v) == v
    json.dumps([gcp_export.to_json_value(v) for v in (datetime.now(), Decimal("1.5"))])


def test_file_md5_matches_gcs_format(tmp_path):
    f = tmp_path / "f.csv"
    f.write_bytes(b"A;B\n1;2\n")
    expected = base64.b64encode(hashlib.md5(b"A;B\n1;2\n").digest()).decode()
    assert gcp_export.file_md5_b64(f) == expected


def test_require_env_reports_missing_variable(monkeypatch):
    monkeypatch.delenv("GCS_BUCKET", raising=False)
    with pytest.raises(RuntimeError, match="GCS_BUCKET"):
        gcp_export.require_env("GCS_BUCKET")


def test_bigquery_schemas_match_postgres_tables():
    """Every BigQuery column must exist in the Postgres table it is loaded from."""
    import re
    from pathlib import Path

    repo = Path(__file__).resolve().parents[1]
    ddl = (repo / "sql" / "init_db.sql").read_text()
    for table in gcp_export.TABLES:
        block = re.search(rf"CREATE TABLE public\.{table} \((.*?)\n\);", ddl, re.S).group(1)
        pg_cols = {line.split()[0] for line in block.splitlines() if line.strip()}
        schema = json.loads((repo / "infra/terraform/schemas" / f"{table}.json").read_text())
        missing = {f["name"] for f in schema} - pg_cols
        assert not missing, f"{table}: not in Postgres: {missing}"
