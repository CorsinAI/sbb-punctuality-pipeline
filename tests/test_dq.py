"""Unit tests for src/dq/run_checks.py (threshold logic, check definitions)."""
import re

import pytest

import run_checks
from run_checks import Check

CHECK = Check(
    name="t", layer="fact", description="d", sql="SELECT 1",
    fail_below=30, warn_below=60, warn_above=150,
)


@pytest.mark.parametrize(
    "value, status",
    [
        (None, "skip"),
        (10, "fail"),      # below fail_below
        (30, "warn"),      # boundary: not < 30, but < 60
        (59.9, "warn"),
        (60, "pass"),      # boundary: thresholds are strict
        (100, "pass"),
        (150, "pass"),
        (151, "warn"),
    ],
)
def test_evaluate(value, status):
    assert CHECK.evaluate(value) == status


def test_fail_wins_over_warn():
    check = Check(name="t", layer="fact", description="d", sql="", warn_above=0, fail_above=1)
    assert check.evaluate(0.5) == "warn"
    assert check.evaluate(2) == "fail"


def test_exact_match_check():
    check = Check(name="t", layer="fact", description="d", sql="", fail_above=0, fail_below=0)
    assert check.rule() == "fail if != 0"
    assert [check.evaluate(v) for v in (-1, 0, 1)] == ["fail", "pass", "fail"]


def test_rule_text():
    assert CHECK.rule() == "fail < 30, warn < 60, warn > 150"


# ---------------------------------------------------------------------------
# The check catalogue itself
# ---------------------------------------------------------------------------
def test_check_names_are_unique():
    names = [c.name for c in run_checks.CHECKS]
    assert len(names) == len(set(names))


def test_every_check_has_a_threshold_and_a_known_layer():
    for c in run_checks.CHECKS:
        assert c.layer in {"fact", "mart"}, c.name
        assert c.rule(), f"{c.name} has no threshold"


def test_checks_only_use_known_query_parameters():
    allowed = {"day", "day_text", "expected_stops"}
    for c in run_checks.CHECKS:
        used = set(re.findall(r"%\((\w+)\)s", c.sql))
        assert used <= allowed, f"{c.name} uses {used - allowed}"


@pytest.mark.parametrize("sql_file", ["transform_fact.sql", "transform_mart.sql"])
def test_sql_files_have_no_stray_percent_signs(sql_file):
    """psycopg2 reads every % as a parameter; a stray one (even in a comment)
    makes the whole statement fail at runtime."""
    from pathlib import Path

    sql = (Path(__file__).resolve().parents[1] / "sql" / sql_file).read_text()
    assert "%" not in re.sub(r"%\(\w+\)s", "", sql)


def test_check_sql_has_no_stray_percent_signs():
    for c in run_checks.CHECKS:
        assert "%" not in re.sub(r"%\(\w+\)s", "", c.sql), c.name


def test_fact_layer_checks_the_grain_and_mart_reconciles():
    by_layer = {c.name: c.layer for c in run_checks.CHECKS}
    assert by_layer["duplicate_grain_pct"] == "fact"
    assert by_layer["mart_vs_fact_trip_diff"] == "mart"


def test_count_seed_stops(tmp_path):
    f = tmp_path / "seeds.csv"
    f.write_text("stop_id,stop_name,corridor\n1,a,x\n2,b,x\n\n")
    assert run_checks.count_seed_stops(str(f)) == 2
