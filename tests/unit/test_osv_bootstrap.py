# File: tests/unit/test_osv_bootstrap.py
# Purpose: Unit tests for the OSV bootstrap: one Bronze row per JSON entry, required columns, raw-byte hashing, skipping non-JSON entries, and finding the newest modified time when entries arrive out of order.
# Contents: build_zip(), read_bronze(), REQUIRED_KEYS, MODIFIED, and five test functions.
# Depends on: pytest (tmp_path fixture), ingestion.osv_client (osv_bootstrap_from_zip). Writes temporary zip files and Bronze output. No network, no Spark.
# Used by: make test-unit (python -m pytest tests/unit -q).

"""
Unit tests for osv_bootstrap_from_zip() in ingestion/osv_client.py.

Each test builds a small zip in a temporary folder, runs the bootstrap on it,
and reads back the Bronze rows it wrote.
"""

import gzip
import hashlib
import json
import zipfile
from datetime import UTC, datetime
import pytest

from pathlib import Path
from ingestion import osv_client
from ingestion import state_store
from tests.conftest import RecordingProducer


def build_zip(path, entries):
    """Write a zip file containing the given entries.

    Args:
        path: Path of the zip file to create.
        entries: Dict from entry name to text content.

    Returns:
        The path, unchanged, so it can be passed straight to the code under test.
    """
    with zipfile.ZipFile(path, "w") as z:
        for name, data in entries.items():
            z.writestr(name, data)
    return path


def read_bronze(bronze_root, layer):
    """Read every row from the gzip files under one Bronze table.

    Args:
        bronze_root: Bronze root folder (a pytest tmp_path).
        layer: Table folder name under the Bronze root.

    Returns:
        A list of dicts, one per line.
    """
    rows = []
    for path in (bronze_root / layer).rglob("*.jsonl.gz"):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            rows.extend(json.loads(line) for line in f)
    return rows


# Columns every OSV Bronze row must carry.
REQUIRED_KEYS = {
    "_ingested_at_utc", "_source_url", "_run_id",
    "_source", "_payload", "_payload_sha256",
}

# Shared modified timestamp used in fixtures that do not test ordering.
MODIFIED = "2026-11-10T09:00:00Z"


def test_one_row_per_json_entry(tmp_path):
    """Two JSON entries produce two Bronze rows, and the returned count is 2."""
    zip_path = build_zip(tmp_path / "all.zip", {
        "PYSEC-1.json": '{"id": "PYSEC-1", "modified": "2026-11-10T09:00:00Z"}',
        "PYSEC-2.json": '{"id": "PYSEC-2", "modified": "2026-11-10T09:00:00Z"}',
    })

    total, _ = osv_client.osv_bootstrap_from_zip(
        zip_path, bronze_root=str(tmp_path / "bronze"), run_id="run-1"
    )

    rows = read_bronze(tmp_path / "bronze", "osv_pypi_advisories")
    assert total == 2
    assert len(rows) == 2


def test_rows_have_six_required_keys(tmp_path):
    """Each row has the six required Bronze columns, and _source is osv_zip."""
    zip_path = build_zip(tmp_path / "all.zip", {
        "PYSEC-1.json": '{"id": "PYSEC-1", "modified": "2026-11-10T09:00:00Z"}',
    })

    osv_client.osv_bootstrap_from_zip(
        zip_path, bronze_root=str(tmp_path / "bronze"), run_id="run-1"
    )

    row = read_bronze(tmp_path / "bronze", "osv_pypi_advisories")[0]
    assert REQUIRED_KEYS <= row.keys()
    assert row["_source"] == "osv_zip"


def test_hash_matches_raw_bytes(tmp_path):
    """_payload is the exact file text, and _payload_sha256 is the hash of its UTF-8 bytes."""
    raw = '{"id": "PYSEC-1", "modified": "2026-11-10T09:00:00Z", "summary": "x"}'
    zip_path = build_zip(tmp_path / "all.zip", {"PYSEC-1.json": raw})

    osv_client.osv_bootstrap_from_zip(
        zip_path, bronze_root=str(tmp_path / "bronze"), run_id="run-1"
    )

    row = read_bronze(tmp_path / "bronze", "osv_pypi_advisories")[0]
    assert row["_payload"] == raw
    assert row["_payload_sha256"] == hashlib.sha256(raw.encode("utf-8")).hexdigest()


def test_non_json_entries_are_skipped(tmp_path):
    """Entries that do not end in .json are ignored, and only the advisory is written."""
    zip_path = build_zip(tmp_path / "all.zip", {
        "PYSEC-1.json": '{"id": "PYSEC-1", "modified": "2026-11-10T09:00:00Z"}',
        "README.txt": "not an advisory",
    })

    osv_client.osv_bootstrap_from_zip(
        zip_path, bronze_root=str(tmp_path / "bronze"), run_id="run-1"
    )

    rows = read_bronze(tmp_path / "bronze", "osv_pypi_advisories")
    assert len(rows) == 1
    assert rows[0]["_payload"] == '{"id": "PYSEC-1", "modified": "2026-11-10T09:00:00Z"}'


def test_newest_modified_is_maximum_with_out_of_order_entries(tmp_path):
    """The returned newest value is the latest modified time, regardless of entry order in the zip."""
    t1 = datetime(2026, 11, 10, 9, 0, tzinfo=UTC)
    t2 = datetime(2026, 11, 11, 9, 0, tzinfo=UTC)
    t3 = datetime(2026, 11, 12, 9, 0, tzinfo=UTC)

    def iso(ts):
        """Format a datetime with a trailing Z, as the OSV feed does."""
        return ts.isoformat().replace("+00:00", "Z")

    zip_path = build_zip(tmp_path / "all.zip", {
        "PYSEC-B.json": f'{{"id": "PYSEC-B", "modified": "{iso(t2)}"}}',
        "PYSEC-C.json": f'{{"id": "PYSEC-C", "modified": "{iso(t3)}"}}',
        "PYSEC-A.json": f'{{"id": "PYSEC-A", "modified": "{iso(t1)}"}}',
    })

    total, newest = osv_client.osv_bootstrap_from_zip(
        zip_path, bronze_root=str(tmp_path / "bronze"), run_id="run-1"
    )

    assert total == 3
    assert newest == t3

def test_bootstrap_uploads_created_bronze_files(tmp_path, monkeypatch):
    uploaded = {}

    def record_upload(files, bronze_root, bucket=None):
        uploaded["files"] = files
        uploaded["bronze_root"] = bronze_root
        return [f"s3://test-bucket/{Path(path).name}" for path in files]
    monkeypatch.setattr(
        osv_client, "upload_bronze_files", record_upload
    )

    zip_path = build_zip(
        tmp_path / "advisories.zip",
        {
            "OSV-1.json": b'{"id": "OSV-1", "modified": "2026-11-10T09:00:00Z"}',
            "OSV-2.json": b'{"id": "OSV-2", "modified": "2026-11-11T09:00:00Z"}',
        },
    )

    bronze_root = tmp_path / "bronze"

    total, newest = osv_client.osv_bootstrap_from_zip(
        zip_path,
        bronze_root=str(bronze_root),
    )

    assert total == 2
    assert uploaded["bronze_root"] == str(bronze_root)
    assert uploaded["files"]
    assert all(Path(path).is_file() for path in uploaded["files"])
    assert all(Path(path).suffix == ".gz" for path in uploaded["files"])

def test_bootstrap_upload_failure_does_not_set_watermark(
    tmp_path, monkeypatch, env
):
    def fail_upload(**kwargs):
        raise RuntimeError("S3 upload failed")

    monkeypatch.setattr(
        osv_client, "upload_bronze_files", fail_upload
    )
    monkeypatch.setattr(
        osv_client, "BRONZE_ROOT", str(env / "bronze")
    )

    zip_path = build_zip(
        tmp_path / "advisories.zip",
        {"OSV-1.json": b'{"id": "OSV-1", "modified": "2026-11-10T09:00:00Z"}'},
    )

    with pytest.raises(RuntimeError, match="S3 upload failed"):
        osv_client.bootstrap_load(str(zip_path), producer=RecordingProducer())

    assert state_store.get_watermark(osv_client.WATERMARK_KEY) is None