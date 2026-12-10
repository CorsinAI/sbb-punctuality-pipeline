"""Unit tests for src/cloud/ingest_to_gcs.py (no network, no GCP access)."""
import base64
import contextlib
import hashlib
import io
from datetime import date
from types import SimpleNamespace

import pytest

import ingest_to_gcs as m

DAY = date(2026, 12, 7)
RAW, TMP, QUARANTINE = m.raw_object_name(DAY), m.tmp_object_name(DAY), m.quarantine_object_name(DAY)
HEADER = ";".join(m.LAKE_COLUMNS)
GOOD = ";".join(["x"] * len(m.LAKE_COLUMNS))
FILE = f"{HEADER}\n{GOOD}\n{GOOD}\n".encode()


class FakeBlob:
    """The parts of google.cloud.storage.Blob that the script uses."""

    def __init__(self, bucket, name):
        self.bucket, self.name = bucket, name
        self.metadata = self.content_type = self.size = self.md5_hash = None

    @contextlib.contextmanager
    def open(self, mode, **kwargs):
        buf = io.BytesIO()
        try:
            yield buf
        finally:  # like older GCS clients: an error still leaves a partial object
            self._store(buf.getvalue())

    def _store(self, data):
        self.bucket.data[self.name] = (data, self.metadata)

    def reload(self):
        data, self.metadata = self.bucket.data[self.name]
        self.size = len(data)
        self.md5_hash = base64.b64encode(hashlib.md5(data).digest()).decode()

    def upload_from_string(self, text, content_type=None):
        self._store(text.encode())

    def rewrite(self, source, token=None):
        self._store(self.bucket.data[source.name][0])
        return None, 0, 0

    def exists(self):
        return self.name in self.bucket.data

    def delete(self):
        del self.bucket.data[self.name]


class FakeBucket:
    name = "lake"

    def __init__(self):
        self.data = {}

    def blob(self, name):
        return FakeBlob(self, name)

    def get_blob(self, name):
        blob = self.blob(name)
        if not blob.exists():
            return None
        blob.reload()
        return blob


@pytest.fixture
def serve(monkeypatch):
    """Make requests.get return the given bytes, in small chunks."""
    calls = []

    def install(content):
        @contextlib.contextmanager
        def get(url, **kwargs):
            calls.append(url)
            yield SimpleNamespace(
                raise_for_status=lambda: None,
                iter_content=lambda chunk_size: (content[i:i + 7] for i in range(0, len(content), 7)),
            )
        monkeypatch.setattr(m.requests, "get", get)
        return calls
    return install


def resource(content, **override):
    return {"url": "http://src/f.csv", "size": len(content),
            "hash": hashlib.md5(content).hexdigest(), **override}


def test_object_names():
    assert RAW == "raw/ist-daten/operating_day=2026-12-07/2026-12-07_istdaten.csv"
    # The external table reads raw/ist-daten/*: nothing else may be below it.
    assert not TMP.startswith("raw/") and not QUARANTINE.startswith("raw/")


def test_ingest_stores_identical_file_with_counts(serve):
    serve(FILE)
    bucket = FakeBucket()
    assert m.ingest_day(DAY, bucket, resource(FILE)) is True
    assert set(bucket.data) == {RAW}  # temp object is gone
    data, meta = bucket.data[RAW]
    assert data == FILE
    assert meta["source_md5"] == hashlib.md5(FILE).hexdigest()
    assert (meta["file_rows"], meta["bad_lines"]) == ("2", "0")


def test_rerun_skips_unchanged_file_and_replaces_changed_file(serve):
    calls = serve(FILE)
    bucket = FakeBucket()
    m.ingest_day(DAY, bucket, resource(FILE))
    assert m.ingest_day(DAY, bucket, resource(FILE)) is False
    assert len(calls) == 1

    corrected = FILE + GOOD.encode()
    serve(corrected)
    assert m.ingest_day(DAY, bucket, resource(corrected)) is True
    assert bucket.data[RAW][0] == corrected


@pytest.mark.parametrize("wrong", [{"hash": "0" * 32}, {"size": 1}])
def test_failed_verification_keeps_the_old_file(serve, wrong):
    serve(FILE)
    bucket = FakeBucket()
    bucket.data[RAW] = (b"old", None)
    with pytest.raises(RuntimeError, match="mismatch"):
        m.ingest_day(DAY, bucket, resource(FILE, **wrong))
    assert bucket.data == {RAW: (b"old", None)}


def test_changed_header_stops_the_run(serve):
    swapped = FILE.replace(b"BETRIEBSTAG;FAHRT_BEZEICHNER", b"FAHRT_BEZEICHNER;BETRIEBSTAG")
    serve(swapped)
    bucket = FakeBucket()
    with pytest.raises(RuntimeError, match="Schema change"):
        m.ingest_day(DAY, bucket, resource(swapped))
    assert bucket.data == {}


def test_bad_lines_are_counted_and_quarantined(serve):
    content = f'{HEADER}\n{GOOD}\n{GOOD};extra\nx;x\n\n"a;b"{GOOD[1:]}\n{GOOD}'.encode()
    serve(content)
    bucket = FakeBucket()
    m.ingest_day(DAY, bucket, resource(content))
    data, meta = bucket.data[RAW]
    assert data == content  # the raw file is never changed
    assert (meta["file_rows"], meta["bad_lines"]) == ("5", "2")
    quarantine = bucket.data[QUARANTINE][0].decode().splitlines()
    assert [line.split(";")[0] for line in quarantine] == ["line_number", "3", "4"]
