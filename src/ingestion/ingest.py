"""
Daily batch ingestion for Ist-Daten v2.

Downloads one operating day's CSV from the CKAN API, filters to the Central
Switzerland stop list, and loads into staging.raw_stop_event in PostgreSQL.

Usage:
    python ingest.py --date 2026-10-19

Design decisions:
- CKAN API discovery: each daily file has a random resource UUID, so we call
  package_show to find the resource whose name matches the requested date.
  Alternative considered: hard-coding URLs — rejected because UUIDs change.
- Chunked streaming: files are ~620 MB. We read in 50 000-row chunks and
  filter each chunk in memory before loading, so peak memory is ~50 k rows.
- BPUIC normalisation: v2 files may contain 7-digit, 9-digit (7+2 track
  digits), or SLOID-format values in the BPUIC column. We derive a 7-digit
  stop_id for filtering. Rows whose BPUIC cannot be normalised are skipped
  and counted.
- COPY-based load: uses psycopg2 copy_expert for bulk insert (~10x faster
  than row-by-row INSERT).
- Idempotency: delete + insert for the operating day in a single transaction.
- Bad-line quarantine: pandas' C parser silently drops lines with too many
  fields (on_bad_lines="warn" does not report all of them) and NaN-pads lines
  with too few. A csv-module pre-scan finds every line whose field count differs
  from the header, writes it to data/quarantine/<date>_bad_lines.csv and passes
  the line numbers to pandas as skiprows. pandas then runs with
  on_bad_lines="error", so any line the scan missed fails loudly instead of
  disappearing. Counts go to staging.ingest_run_log for the DQ checks.
"""

import argparse
import csv
import hashlib
import io
import logging
import os
import sys
from pathlib import Path

import pandas as pd
import psycopg2
import requests

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Expected CSV columns (Ist-Daten v2, as of Oct 2025 with SLOID column)
# ---------------------------------------------------------------------------
EXPECTED_COLUMNS = [
    "BETRIEBSTAG", "FAHRT_BEZEICHNER", "BETREIBER_ID", "BETREIBER_ABK",
    "BETREIBER_NAME", "PRODUKT_ID", "LINIEN_ID", "LINIEN_TEXT", "UMLAUF_ID",
    "VERKEHRSMITTEL_TEXT", "ZUSATZFAHRT_TF", "FAELLT_AUS_TF", "BPUIC",
    "HALTESTELLEN_NAME", "ANKUNFTSZEIT", "AN_PROGNOSE", "AN_PROGNOSE_STATUS",
    "ABFAHRTSZEIT", "AB_PROGNOSE", "AB_PROGNOSE_STATUS", "DURCHFAHRT_TF",
]
# SLOID was added Oct 2025 — may or may not be present
OPTIONAL_COLUMNS = ["SLOID"]

CHUNK_SIZE = 50_000

# DDL for staging.ingest_run_log (and the DQ result table); idempotent.
DQ_SCHEMA_SQL = Path(__file__).resolve().parents[2] / "sql" / "dq_schema.sql"


def load_stop_ids(seeds_path: str) -> set[int]:
    """Load the set of 7-digit stop IDs from the seed CSV."""
    path = Path(seeds_path)
    if not path.exists():
        raise FileNotFoundError(f"Seed file not found: {path}")
    df = pd.read_csv(path)
    stop_ids = set(df["stop_id"].astype(int).tolist())
    log.info("Loaded %d stop IDs from seed file", len(stop_ids))
    return stop_ids


def normalise_bpuic(raw_value: str) -> int | None:
    """
    Normalise a BPUIC value to a 7-digit stop ID.

    Rules:
    - 7-digit numeric → use as-is (standard BPUIC)
    - 9-digit numeric → take first 7 digits (strip 2-digit track suffix)
    - Other (SLOID strings like 'ch:1:sloid:...') → return None (handled via
      SLOID column separately)
    """
    if not raw_value or not isinstance(raw_value, str):
        return None
    cleaned = raw_value.strip()
    if not cleaned:
        return None
    # Try numeric interpretation
    if cleaned.isdigit():
        if len(cleaned) == 7:
            return int(cleaned)
        if len(cleaned) >= 9:
            return int(cleaned[:7])
        # Other lengths (e.g. 8 digits) — try first 7
        if len(cleaned) > 7:
            return int(cleaned[:7])
        # Fewer than 7 digits — cannot normalise
        return None
    # Non-numeric (SLOID format) — cannot normalise from BPUIC alone
    return None


def discover_resource_url(date_str: str, api_url: str, api_token: str) -> dict:
    """
    Call the CKAN API to find the resource for the given operating day.

    Returns a dict with keys: url, hash, size, name.
    Raises RuntimeError if the date is not found in the CKAN window.
    """
    log.info("Discovering resource URL for date %s via CKAN API", date_str)
    resp = requests.get(
        f"{api_url}/package_show",
        params={"id": "ist-daten-v2"},
        headers={"Authorization": f"Bearer {api_token}"},
        timeout=30,
    )
    resp.raise_for_status()
    data = resp.json()
    if not data.get("success"):
        raise RuntimeError(f"CKAN API returned success=false: {data}")

    resources = data["result"]["resources"]
    # Resource name is a dict like {"de": "...", "en": "YYYY-MM-DD_IstDaten.csv", ...}
    target_name = f"{date_str}_IstDaten.csv"
    target_name_lower = target_name.lower()

    for res in resources:
        name = res.get("name", "")
        # name can be a dict (multilingual) or a plain string
        if isinstance(name, dict):
            name_str = name.get("en", "") or name.get("de", "") or ""
        else:
            name_str = str(name)

        if name_str.lower() == target_name_lower:
            url = res.get("url") or res.get("download_url")
            if not url:
                raise RuntimeError(f"Resource found but has no URL: {res}")
            return {
                "url": url,
                "hash": res.get("hash", ""),
                "size": res.get("size", 0),
                "name": name_str,
            }

    available = []
    for res in resources:
        name = res.get("name", "")
        if isinstance(name, dict):
            available.append(name.get("en", str(name)))
        else:
            available.append(str(name))
    raise RuntimeError(
        f"Date {date_str} not found in CKAN window. "
        f"Available resources ({len(resources)}): {available[:5]}...{available[-5:]}"
    )


def download_file(url: str, dest: Path, expected_hash: str, expected_size: int) -> None:
    """
    Download the CSV file, verify MD5 hash and size.

    On mismatch: delete the file and raise an error so the orchestrator retries.
    """
    log.info("Downloading %s → %s", url, dest)
    dest.parent.mkdir(parents=True, exist_ok=True)

    md5 = hashlib.md5()
    actual_size = 0

    with requests.get(url, stream=True, timeout=300) as resp:
        resp.raise_for_status()
        with open(dest, "wb") as f:
            for chunk in resp.iter_content(chunk_size=8 * 1024 * 1024):
                f.write(chunk)
                md5.update(chunk)
                actual_size += len(chunk)

    actual_hash = md5.hexdigest()
    log.info("Downloaded %d bytes, MD5=%s", actual_size, actual_hash)

    # Verify size (if CKAN provides it and it is non-zero)
    if expected_size and actual_size != int(expected_size):
        dest.unlink(missing_ok=True)
        raise RuntimeError(
            f"Size mismatch: expected {expected_size}, got {actual_size}. "
            "File deleted; orchestrator should retry."
        )

    # Verify hash (if CKAN provides it and it is non-empty)
    if expected_hash and expected_hash.lower() != actual_hash.lower():
        dest.unlink(missing_ok=True)
        raise RuntimeError(
            f"MD5 mismatch: expected {expected_hash}, got {actual_hash}. "
            "File deleted; orchestrator should retry."
        )

    log.info("File integrity verified.")


def validate_header(file_path: Path) -> list[str]:
    """
    Read the first line and check that all expected columns are present.

    Returns the actual column list. Raises RuntimeError on schema change.
    """
    with open(file_path, "r", encoding="utf-8") as f:
        reader = csv.reader(f, delimiter=";")
        header = next(reader)

    # Strip BOM and whitespace
    header = [col.strip().lstrip("\ufeff") for col in header]

    missing = [c for c in EXPECTED_COLUMNS if c not in header]
    if missing:
        raise RuntimeError(
            f"Schema change detected! Missing columns: {missing}. "
            f"Got: {header}"
        )

    log.info("Header validated: %d columns, all expected columns present", len(header))
    return header


def scan_bad_lines(file_path: Path, quarantine_path: Path) -> tuple[set[int], int]:
    """
    Find data lines whose field count differs from the header's.

    Writes them to quarantine_path (line number, field count, content) so they
    can be inspected later; removes a stale quarantine file when there are none,
    so reruns stay idempotent.

    Returns (0-indexed physical line numbers to skip, number of data lines).
    The 0-indexed numbering matches pandas' skiprows (header = line 0).
    Blank lines are ignored, as pandas ignores them.
    """
    bad: list[tuple[int, int, str]] = []
    data_lines = 0
    with open(file_path, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f, delimiter=";")
        n_fields = len(next(reader))
        for row in reader:
            if not row:
                continue
            data_lines += 1
            if len(row) != n_fields:
                bad.append((reader.line_num - 1, len(row), ";".join(row)))

    if bad:
        quarantine_path.parent.mkdir(parents=True, exist_ok=True)
        with open(quarantine_path, "w", encoding="utf-8", newline="") as q:
            writer = csv.writer(q, delimiter=";")
            writer.writerow(["line_index", "field_count", "raw_line"])
            writer.writerows(bad)
        log.warning(
            "Quarantined %d bad lines (expected %d fields) → %s",
            len(bad), n_fields, quarantine_path,
        )
    else:
        quarantine_path.unlink(missing_ok=True)
        log.info("No bad lines found (%d data lines scanned)", data_lines)

    return {line for line, _, _ in bad}, data_lines


def process_and_load(
    file_path: Path,
    date_str: str,
    stop_ids: set[int],
    db_conn_str: str,
    skip_lines: set[int] | None = None,
    run_log: dict | None = None,
) -> dict:
    """
    Stream-read the CSV in chunks, normalise BPUIC, filter to our stop list,
    and COPY into staging.raw_stop_event.

    skip_lines: 0-indexed physical lines to skip (from scan_bad_lines).
    run_log: if given (keys file_name, file_rows, bad_lines, quarantine_path),
    a row is upserted into staging.ingest_run_log in the same transaction.

    Returns stats dict with counts.
    """
    # Columns to load into staging (same order as the CREATE TABLE)
    staging_columns = [
        "betriebstag", "fahrt_bezeichner", "betreiber_id", "betreiber_abk",
        "betreiber_name", "produkt_id", "linien_id", "linien_text", "umlauf_id",
        "verkehrsmittel_text", "zusatzfahrt_tf", "faellt_aus_tf", "bpuic",
        "stop_id", "haltestellen_name", "ankunftszeit", "an_prognose",
        "an_prognose_status", "abfahrtszeit", "ab_prognose",
        "ab_prognose_status", "durchfahrt_tf", "sloid",
    ]

    stats = {
        "total_rows": 0,
        "matched_7digit": 0,
        "matched_9digit": 0,
        "unmatched": 0,
        "malformed_rows": 0,
        "loaded_rows": 0,
    }

    conn = psycopg2.connect(db_conn_str)
    try:
        with conn:
            with conn.cursor() as cur:
                # Delete existing data for this operating day (idempotent)
                cur.execute(
                    "DELETE FROM staging.raw_stop_event WHERE betriebstag = %s",
                    (date_str,),
                )
                deleted = cur.rowcount
                if deleted > 0:
                    log.info("Deleted %d existing rows for %s (idempotent rerun)", deleted, date_str)

                # Stream-read and load in chunks
                reader = pd.read_csv(
                    file_path,
                    sep=";",
                    encoding="utf-8-sig",
                    dtype=str,
                    chunksize=CHUNK_SIZE,
                    skiprows=skip_lines or None,
                    on_bad_lines="error",
                )

                for chunk_idx, chunk in enumerate(reader):
                    # Strip BOM from first column name if present
                    chunk.columns = [c.strip().lstrip("\ufeff") for c in chunk.columns]

                    stats["total_rows"] += len(chunk)

                    # Count malformed rows (rows where critical columns are NaN)
                    malformed_mask = chunk["BPUIC"].isna() | chunk["BETRIEBSTAG"].isna()
                    n_malformed = malformed_mask.sum()
                    stats["malformed_rows"] += int(n_malformed)
                    if n_malformed > 0:
                        chunk = chunk[~malformed_mask].copy()

                    # Normalise BPUIC → stop_id
                    chunk["stop_id"] = chunk["BPUIC"].apply(normalise_bpuic)

                    # Track match types before filtering
                    has_stop_id = chunk["stop_id"].notna()
                    is_7digit = chunk["BPUIC"].str.len() == 7
                    is_9digit = chunk["BPUIC"].str.len() == 9

                    # Filter to our stop list
                    matched = chunk[has_stop_id & chunk["stop_id"].isin(stop_ids)].copy()

                    if len(matched) > 0:
                        n_7 = int((matched["BPUIC"].str.len() == 7).sum())
                        n_9 = int((matched["BPUIC"].str.len() == 9).sum())
                        stats["matched_7digit"] += n_7
                        stats["matched_9digit"] += n_9

                    stats["unmatched"] += len(chunk) - len(matched)

                    if len(matched) == 0:
                        continue

                    # Prepare for COPY: build a TSV buffer
                    matched["stop_id"] = matched["stop_id"].astype(int)

                    # Map CSV columns to staging columns
                    copy_df = pd.DataFrame()
                    copy_df["betriebstag"] = matched["BETRIEBSTAG"]
                    copy_df["fahrt_bezeichner"] = matched["FAHRT_BEZEICHNER"]
                    copy_df["betreiber_id"] = matched.get("BETREIBER_ID", "")
                    copy_df["betreiber_abk"] = matched.get("BETREIBER_ABK", "")
                    copy_df["betreiber_name"] = matched.get("BETREIBER_NAME", "")
                    copy_df["produkt_id"] = matched.get("PRODUKT_ID", "")
                    copy_df["linien_id"] = matched.get("LINIEN_ID", "")
                    copy_df["linien_text"] = matched.get("LINIEN_TEXT", "")
                    copy_df["umlauf_id"] = matched.get("UMLAUF_ID", "")
                    copy_df["verkehrsmittel_text"] = matched.get("VERKEHRSMITTEL_TEXT", "")
                    copy_df["zusatzfahrt_tf"] = matched.get("ZUSATZFAHRT_TF", "")
                    copy_df["faellt_aus_tf"] = matched.get("FAELLT_AUS_TF", "")
                    copy_df["bpuic"] = matched["BPUIC"]
                    copy_df["stop_id"] = matched["stop_id"]
                    copy_df["haltestellen_name"] = matched.get("HALTESTELLEN_NAME", "")
                    copy_df["ankunftszeit"] = matched.get("ANKUNFTSZEIT", "")
                    copy_df["an_prognose"] = matched.get("AN_PROGNOSE", "")
                    copy_df["an_prognose_status"] = matched.get("AN_PROGNOSE_STATUS", "")
                    copy_df["abfahrtszeit"] = matched.get("ABFAHRTSZEIT", "")
                    copy_df["ab_prognose"] = matched.get("AB_PROGNOSE", "")
                    copy_df["ab_prognose_status"] = matched.get("AB_PROGNOSE_STATUS", "")
                    copy_df["durchfahrt_tf"] = matched.get("DURCHFAHRT_TF", "")
                    copy_df["sloid"] = matched.get("SLOID", "")

                    # Replace NaN with empty string, strip tabs/newlines from fields
                    copy_df = copy_df.fillna("")
                    for col in copy_df.columns:
                        if col != "stop_id":
                            copy_df[col] = copy_df[col].str.replace(r"[\t\n\r\\]", " ", regex=True)

                    # Write to in-memory buffer as tab-separated for COPY
                    buf = io.StringIO()
                    copy_df.to_csv(buf, sep="\t", header=False, index=False, quoting=csv.QUOTE_NONE, escapechar="\\")
                    buf.seek(0)

                    cols_str = ", ".join(staging_columns)
                    copy_sql = f"COPY staging.raw_stop_event ({cols_str}) FROM STDIN WITH (FORMAT text, DELIMITER E'\\t', NULL '')"
                    cur.copy_expert(copy_sql, buf)
                    stats["loaded_rows"] += len(matched)

                    if (chunk_idx + 1) % 10 == 0:
                        log.info(
                            "Processed %d chunks, %d total rows, %d loaded so far",
                            chunk_idx + 1, stats["total_rows"], stats["loaded_rows"],
                        )

                if run_log is not None:
                    cur.execute(DQ_SCHEMA_SQL.read_text())
                    cur.execute(
                        """
                        INSERT INTO staging.ingest_run_log (
                            betriebstag, file_name, file_rows, bad_lines,
                            quarantine_path, malformed_rows, loaded_rows, loaded_at
                        )
                        VALUES (TO_DATE(%(day)s, 'DD.MM.YYYY'), %(file_name)s, %(file_rows)s,
                                %(bad_lines)s, %(quarantine_path)s, %(malformed_rows)s,
                                %(loaded_rows)s, NOW())
                        ON CONFLICT (betriebstag) DO UPDATE SET
                            file_name       = EXCLUDED.file_name,
                            file_rows       = EXCLUDED.file_rows,
                            bad_lines       = EXCLUDED.bad_lines,
                            quarantine_path = EXCLUDED.quarantine_path,
                            malformed_rows  = EXCLUDED.malformed_rows,
                            loaded_rows     = EXCLUDED.loaded_rows,
                            loaded_at       = EXCLUDED.loaded_at
                        """,
                        {
                            **run_log,
                            "day": date_str,
                            "malformed_rows": stats["malformed_rows"],
                            "loaded_rows": stats["loaded_rows"],
                        },
                    )

        conn.commit()
    finally:
        conn.close()

    return stats


def build_conn_str() -> str:
    """Build PostgreSQL connection string from environment variables."""
    return (
        f"host={os.environ['POSTGRES_HOST']} "
        f"port={os.environ.get('POSTGRES_PORT', '5432')} "
        f"dbname={os.environ['POSTGRES_DB']} "
        f"user={os.environ['POSTGRES_USER']} "
        f"password={os.environ['POSTGRES_PASSWORD']}"
    )


def main():
    parser = argparse.ArgumentParser(description="Ingest one day of Ist-Daten v2")
    parser.add_argument("--date", required=True, help="Operating day to ingest (YYYY-MM-DD)")
    parser.add_argument("--seeds", default="/opt/airflow/seeds/stops_central_ch.csv",
                        help="Path to the seed CSV with stop IDs")
    parser.add_argument("--data-dir", default="/opt/airflow/data/raw",
                        help="Directory for raw file landing zone")
    parser.add_argument("--quarantine-dir", default="/opt/airflow/data/quarantine",
                        help="Directory for lines with a wrong field count")
    args = parser.parse_args()

    date_str = args.date  # e.g. "2026-10-19"

    # Load stop list
    stop_ids = load_stop_ids(args.seeds)

    # Discover the download URL
    api_url = os.environ.get("CKAN_API_URL", "https://api.opentransportdata.swiss/ckan-api")
    api_token = os.environ.get("CKAN_API_TOKEN", "")
    resource = discover_resource_url(date_str, api_url, api_token)
    log.info("Found resource: %s (size=%s, hash=%s)", resource["name"], resource["size"], resource["hash"])

    # Download to raw landing zone
    raw_path = Path(args.data_dir) / f"{date_str}_istdaten.csv"
    if raw_path.exists():
        log.info("Raw file already exists at %s, re-downloading for idempotency", raw_path)
    download_file(url=resource["url"], dest=raw_path, expected_hash=resource["hash"], expected_size=resource["size"])

    # Validate header
    validate_header(raw_path)

    # Quarantine lines with a wrong field count (pandas would drop/pad them silently)
    quarantine_path = Path(args.quarantine_dir) / f"{date_str}_bad_lines.csv"
    skip_lines, file_rows = scan_bad_lines(raw_path, quarantine_path)

    # Format the date as it appears in the CSV (DD.MM.YYYY)
    parts = date_str.split("-")
    csv_date_str = f"{parts[2]}.{parts[1]}.{parts[0]}"

    # Process and load
    db_conn_str = build_conn_str()
    run_log = {
        "file_name": raw_path.name,
        "file_rows": file_rows,
        "bad_lines": len(skip_lines),
        "quarantine_path": str(quarantine_path) if skip_lines else None,
    }
    stats = process_and_load(raw_path, csv_date_str, stop_ids, db_conn_str,
                             skip_lines=skip_lines, run_log=run_log)

    log.info("=== Ingestion complete for %s ===", date_str)
    log.info("Data lines in file:    %d", file_rows)
    log.info("Bad lines quarantined: %d", len(skip_lines))
    log.info("Rows parsed:           %d", stats["total_rows"])
    log.info("Malformed rows:        %d", stats["malformed_rows"])
    log.info("Matched (7-digit):     %d", stats["matched_7digit"])
    log.info("Matched (9-digit):     %d", stats["matched_9digit"])
    log.info("Unmatched (filtered):  %d", stats["unmatched"])
    log.info("Loaded into staging:   %d", stats["loaded_rows"])


if __name__ == "__main__":
    main()
