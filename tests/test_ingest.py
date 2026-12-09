"""Unit tests for src/ingestion/ingest.py (no network, no database)."""
from pathlib import Path

import pandas as pd
import pytest

import ingest

HEADER = ingest.EXPECTED_COLUMNS + ["SLOID"]
GOOD = ";".join(["x"] * len(HEADER))


def write_csv(path: Path, lines: list[str], bom: bool = True) -> Path:
    text = ("﻿" if bom else "") + "\n".join(lines) + "\n"
    path.write_text(text, encoding="utf-8")
    return path


# ---------------------------------------------------------------------------
# normalise_bpuic
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "raw, expected",
    [
        ("8505000", 8505000),        # standard 7-digit BPUIC (Luzern)
        (" 8505000 ", 8505000),      # surrounding whitespace
        ("850500012", 8505000),      # 9 digits = 7 + 2 track digits
        ("85050001", 8505000),       # 8 digits: first 7
        ("850500", None),            # too short
        ("ch:1:sloid:5000", None),   # SLOID format, not a number
        ("", None),
        ("   ", None),
        (None, None),
    ],
)
def test_normalise_bpuic(raw, expected):
    assert ingest.normalise_bpuic(raw) == expected


# ---------------------------------------------------------------------------
# validate_header
# ---------------------------------------------------------------------------
def test_validate_header_accepts_expected_columns_with_bom(tmp_path):
    f = write_csv(tmp_path / "f.csv", [";".join(HEADER), GOOD])
    assert ingest.validate_header(f) == HEADER


def test_validate_header_accepts_file_without_optional_sloid(tmp_path):
    f = write_csv(tmp_path / "f.csv", [";".join(ingest.EXPECTED_COLUMNS)])
    assert ingest.validate_header(f) == ingest.EXPECTED_COLUMNS


def test_validate_header_rejects_missing_column(tmp_path):
    cols = [c for c in HEADER if c != "AN_PROGNOSE"]
    f = write_csv(tmp_path / "f.csv", [";".join(cols)])
    with pytest.raises(RuntimeError, match="AN_PROGNOSE"):
        ingest.validate_header(f)


# ---------------------------------------------------------------------------
# scan_bad_lines (quarantine)
# ---------------------------------------------------------------------------
def test_scan_bad_lines_finds_too_many_and_too_few_fields(tmp_path):
    lines = [
        ";".join(HEADER),   # line 0
        GOOD,               # 1
        GOOD + ";extra",    # 2: too many fields
        GOOD,               # 3
        "x;x;x",            # 4: too few fields
        "",                 # 5: blank, ignored
        GOOD,               # 6
    ]
    f = write_csv(tmp_path / "f.csv", lines)
    q = tmp_path / "quarantine" / "bad.csv"

    skip, data_lines = ingest.scan_bad_lines(f, q)

    assert skip == {2, 4}
    assert data_lines == 5          # blank line not counted
    quarantined = pd.read_csv(q, sep=";")
    assert list(quarantined["line_index"]) == [2, 4]
    assert list(quarantined["field_count"]) == [len(HEADER) + 1, 3]


def test_scan_bad_lines_removes_stale_quarantine_file(tmp_path):
    q = tmp_path / "bad.csv"
    q.write_text("old content")
    f = write_csv(tmp_path / "f.csv", [";".join(HEADER), GOOD, GOOD])

    skip, data_lines = ingest.scan_bad_lines(f, q)

    assert skip == set() and data_lines == 2
    assert not q.exists()


def test_scan_line_numbers_match_pandas_skiprows(tmp_path):
    """The scan's line numbers must make pandas skip exactly the bad lines,
    otherwise on_bad_lines='error' would fail the real ingestion."""
    lines = [";".join(HEADER), GOOD, GOOD + ";extra", "", GOOD, "x;x"]
    f = write_csv(tmp_path / "f.csv", lines)

    skip, _ = ingest.scan_bad_lines(f, tmp_path / "bad.csv")
    chunks = pd.read_csv(
        f, sep=";", encoding="utf-8-sig", dtype=str, chunksize=2,
        skiprows=skip or None, on_bad_lines="error",
    )

    assert sum(len(c) for c in chunks) == 2


# ---------------------------------------------------------------------------
# load_stop_ids
# ---------------------------------------------------------------------------
def test_seed_file_has_25_unique_seven_digit_stops():
    seeds = Path(__file__).resolve().parents[1] / "seeds" / "stops_central_ch.csv"
    stop_ids = ingest.load_stop_ids(str(seeds))
    assert len(stop_ids) == 25
    assert all(1_000_000 <= s <= 9_999_999 for s in stop_ids)


def test_load_stop_ids_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        ingest.load_stop_ids(str(tmp_path / "nope.csv"))
