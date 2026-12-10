"""
Cloud ingestion: stream one operating day's Ist-Daten CSV from the source
straight into the GCS data lake. Nothing is written to the local disk.

Usage:
    python ingest_to_gcs.py --date 2026-12-07

Object layout (bucket = $GCS_BUCKET):
    raw/ist-daten/operating_day=YYYY-MM-DD/YYYY-MM-DD_istdaten.csv   the lake
    quarantine/ist-daten/operating_day=YYYY-MM-DD/..._bad_lines.csv  bad lines
    _tmp/ist-daten/YYYY-MM-DD_istdaten.csv.partial                   in flight

Design decisions:
- Temp object, then promote: the stream goes to _tmp/ first. Only after size
  and MD5 match the source is the object copied (server-side) to its final
  name, so a broken download is never visible to the transformations.
- _tmp/ and quarantine/ are outside raw/ist-daten/: the BigQuery external
  table reads raw/ist-daten/*, and every object below that prefix must have a
  valid operating_day=... folder and be a complete file.
- The partition folder is called operating_day, not betriebstag: the CSV has a
  column BETRIEBSTAG and BigQuery column names are case-insensitive.
- Idempotency: the source MD5 is stored as object metadata. If the final
  object already has the same MD5, the run does nothing. If the source
  publishes a corrected file, the MD5 differs and the object is replaced.
- Bad lines: BigQuery skips lines with a wrong field count silently (up to
  max_bad_records). They are counted while streaming, saved to quarantine/ and
  the counts stored as object metadata (file_rows, bad_lines), so DQ checks can read
  them. The raw object itself stays byte-identical to the source.
"""

import argparse
import base64
import csv
import hashlib
import io
import logging
import os
import sys
from datetime import date
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion"))
from ingest import EXPECTED_COLUMNS, OPTIONAL_COLUMNS, discover_resource_url  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger(__name__)

CHUNK_BYTES = 8 * 1024 * 1024
UPLOAD_CHUNK_BYTES = 32 * 1024 * 1024
MAX_QUARANTINED_LINES = 10_000  # content kept per file; all bad lines are counted

# The external table maps columns by position (schemas/raw_ist_daten.json), so
# the cloud path needs exactly this header: same columns, same order.
LAKE_COLUMNS = EXPECTED_COLUMNS + OPTIONAL_COLUMNS


def require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is not set (see .env.example)")
    return value


def raw_object_name(day: date) -> str:
    d = day.isoformat()
    return f"raw/ist-daten/operating_day={d}/{d}_istdaten.csv"


def tmp_object_name(day: date) -> str:
    return f"_tmp/ist-daten/{day.isoformat()}_istdaten.csv.partial"


def quarantine_object_name(day: date) -> str:
    d = day.isoformat()
    return f"quarantine/ist-daten/operating_day={d}/{d}_bad_lines.csv"


class LineScanner:
    """Validates the header and counts data/bad lines of a CSV byte stream."""

    def __init__(self) -> None:
        self.header_ok = False
        self.file_rows = 0
        self.bad_lines = 0
        self.samples: list[tuple[int, int, str]] = []  # line number, fields, content
        self._line_no = 0
        self._rest = b""

    def feed(self, chunk: bytes) -> None:
        lines = (self._rest + chunk).split(b"\n")
        self._rest = lines.pop()  # incomplete last line
        for line in lines:
            self._scan(line)

    def finish(self) -> None:
        if self._rest:
            self._scan(self._rest)
            self._rest = b""
        if not self.header_ok:
            raise RuntimeError("Source file is empty (no header line)")

    def _scan(self, line: bytes) -> None:
        self._line_no += 1
        line = line.rstrip(b"\r")
        if not self.header_ok:
            header = [c.strip() for c in line.decode("utf-8-sig").split(";")]
            if header != LAKE_COLUMNS:
                raise RuntimeError(f"Schema change detected! Expected {LAKE_COLUMNS}, got {header}")
            self.header_ok = True
            return
        if not line:
            return
        self.file_rows += 1
        if b'"' in line:  # a quoted field may contain the delimiter
            fields = len(next(csv.reader([line.decode("utf-8", "replace")], delimiter=";")))
        else:
            fields = line.count(b";") + 1
        if fields != len(LAKE_COLUMNS):
            self.bad_lines += 1
            if len(self.samples) < MAX_QUARANTINED_LINES:
                self.samples.append((self._line_no, fields, line.decode("utf-8", "replace")))

    def quarantine_csv(self) -> str:
        out = io.StringIO()
        writer = csv.writer(out, delimiter=";", lineterminator="\n")
        writer.writerow(["line_number", "field_count", "raw_line"])
        writer.writerows(self.samples)
        return out.getvalue()


def stream_to_blob(url: str, blob) -> tuple[int, "hashlib._Hash", LineScanner]:
    """Stream url into blob; returns (bytes, md5, scanner)."""
    md5 = hashlib.md5()
    size = 0
    scanner = LineScanner()
    with requests.get(url, stream=True, timeout=300) as resp:
        resp.raise_for_status()
        with blob.open("wb", content_type="text/csv", chunk_size=UPLOAD_CHUNK_BYTES) as out:
            for chunk in resp.iter_content(chunk_size=CHUNK_BYTES):
                scanner.feed(chunk)  # first chunk: raises on a changed header
                out.write(chunk)
                md5.update(chunk)
                size += len(chunk)
    scanner.finish()
    return size, md5, scanner


def verify(size: int, md5, blob, resource: dict) -> None:
    """Compare what we streamed with the source's and GCS's size/checksum."""
    expected_size = int(resource.get("size") or 0)
    if expected_size and size != expected_size:
        raise RuntimeError(f"Size mismatch: source says {expected_size}, streamed {size}")
    expected_md5 = (resource.get("hash") or "").lower()
    if expected_md5 and md5.hexdigest() != expected_md5:
        raise RuntimeError(f"MD5 mismatch: source says {expected_md5}, streamed {md5.hexdigest()}")
    blob.reload()
    if blob.size != size or blob.md5_hash != base64.b64encode(md5.digest()).decode():
        raise RuntimeError(f"GCS object {blob.name} differs from the streamed data")


def ingest_day(day: date, bucket, resource: dict) -> bool:
    """Bring one day into the lake. Returns False if it was already there."""
    source_md5 = (resource.get("hash") or "").lower()
    current = bucket.get_blob(raw_object_name(day))
    if current and source_md5 and (current.metadata or {}).get("source_md5") == source_md5:
        log.info("gs://%s/%s unchanged (MD5 %s), skipping", bucket.name, current.name, source_md5)
        return False

    tmp = bucket.blob(tmp_object_name(day))
    try:
        log.info("Streaming %s → gs://%s/%s", resource["url"], bucket.name, tmp.name)
        size, md5, scan = stream_to_blob(resource["url"], tmp)
        verify(size, md5, tmp, resource)
        log.info("Verified %d bytes, MD5 %s; %d data lines, %d bad",
                 size, md5.hexdigest(), scan.file_rows, scan.bad_lines)

        # Quarantine first: once the raw object is visible, its bad lines are too.
        quarantine = bucket.blob(quarantine_object_name(day))
        if scan.bad_lines:
            quarantine.upload_from_string(scan.quarantine_csv(), content_type="text/csv")
            log.warning("%d bad lines → gs://%s/%s", scan.bad_lines, bucket.name, quarantine.name)
        elif quarantine.exists():
            quarantine.delete()  # left over from an earlier version of the file

        # Promote. Metadata is part of the rewrite, so object and counts appear
        # together. rewrite() returns a token while a large copy is unfinished.
        final = bucket.blob(raw_object_name(day))
        final.content_type = "text/csv"
        final.metadata = {
            "source_md5": md5.hexdigest(),
            "source_url": resource["url"],
            "file_rows": str(scan.file_rows),
            "bad_lines": str(scan.bad_lines),
        }
        token, _, _ = final.rewrite(tmp)
        while token is not None:
            token, _, _ = final.rewrite(tmp, token=token)
        log.info("Promoted to gs://%s/%s", bucket.name, final.name)
    finally:
        # Best effort: a leftover is harmless, the next run overwrites it.
        try:
            if tmp.exists():
                tmp.delete()
        except Exception as exc:  # must not hide the original error
            log.warning("Could not delete %s: %s", tmp.name, exc)
    return True


def main() -> int:
    parser = argparse.ArgumentParser(description="Stream one operating day into the GCS data lake")
    parser.add_argument("--date", required=True, help="Operating day (YYYY-MM-DD)")
    day = date.fromisoformat(parser.parse_args().date)

    from google.cloud import storage

    bucket = storage.Client(project=require_env("GCP_PROJECT_ID")).bucket(require_env("GCS_BUCKET"))
    resource = discover_resource_url(
        day.isoformat(),
        os.environ.get("CKAN_API_URL") or "https://api.opentransportdata.swiss/ckan-api",
        os.environ.get("CKAN_API_TOKEN", ""),
    )
    ingest_day(day, bucket, resource)
    return 0


if __name__ == "__main__":
    sys.exit(main())
