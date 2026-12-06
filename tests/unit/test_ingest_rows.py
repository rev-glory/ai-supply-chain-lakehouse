# File: tests/unit/test_ingest_rows.py
# Purpose: Unit tests for the Bronze row builders in ingest_catalog: required columns, payload hashes, empty-content handling, and dataset URLs.
# Contents: REQUIRED_KEYS, STARTED, file_result() helper, and six test functions.
# Depends on: pytest, ingestion.hf_client (HUB_ROOT, MODELS), ingestion.ingest_catalog (build_file_row, build_record_row). No network, no Spark.
# Used by: make test-unit (python -m pytest tests/unit -q).

"""
Unit tests for the Bronze row builders in ingestion/ingest_catalog.py.
"""

import hashlib
from datetime import UTC, datetime

from ingestion import hf_client
from ingestion.hf_client import MODELS
from ingestion.ingest_catalog import build_file_row, build_record_row

# Columns every Bronze row must carry.
REQUIRED_KEYS = {
    "_ingested_at_utc",
    "_source_url",
    "_run_id",
    "_source",
    "_payload",
    "_payload_sha256",
}

# Fixed run start time, so the tests do not depend on the clock.
STARTED = datetime(2026, 11, 20, 10, 0, tzinfo=UTC)


def file_result(content, filename="README.md", repo_type="model"):
    """Build a fetch result dict the way hf_client.fetch_file() does.

    Args:
        content: Raw bytes of the file, or None to simulate a missing file.
        filename: File name in the repo.
        repo_type: "model" or "dataset". Selects the URL path.

    Returns:
        A dict with the same keys as the fetch_file() result.
    """
    repo_id = "org/a"
    prefix = "datasets/" if repo_type == "dataset" else ""
    return {
        "repo_id": repo_id,
        "filename": filename,
        "repo_type": repo_type,
        "file_url": f"{hf_client.HUB_ROOT}/{prefix}{repo_id}/resolve/main/{filename}",
        "status": "ok" if content is not None else "not_found",
        "http_code": 200 if content is not None else 404,
        "content": content,
    }


def test_record_row_has_all_required_keys():
    """A model record row includes every required Bronze column."""
    row = build_record_row(STARTED, "run-1", MODELS, {"id": "org/a", "lastModified": "x"})
    assert REQUIRED_KEYS <= row.keys()


def test_record_row_hash_matches_payload():
    """_payload_sha256 is the SHA-256 of the _payload text."""
    row = build_record_row(STARTED, "run-1", MODELS, {"id": "org/a"})
    expected = hashlib.sha256(row["_payload"].encode("utf-8")).hexdigest()
    assert row["_payload_sha256"] == expected


def test_file_row_has_all_required_keys():
    """A repo file row includes every required Bronze column."""
    row = build_file_row(STARTED, "run-1", file_result(b"license: mit"))
    assert REQUIRED_KEYS <= row.keys()


def test_file_row_hash_matches_content():
    """_payload is the decoded file text, and _payload_sha256 is the hash of the raw bytes."""
    content = b"license: mit"
    row = build_file_row(STARTED, "run-1", file_result(content))
    assert row["_payload_sha256"] == hashlib.sha256(content).hexdigest()
    assert row["_payload"] == "license: mit"


def test_file_row_none_content_gives_none_hash():
    """A file that was not fetched has no payload and no hash."""
    row = build_file_row(STARTED, "run-1", file_result(None))
    assert row["_payload"] is None
    assert row["_payload_sha256"] is None


def test_file_row_uses_fetched_url_for_dataset():
    """Dataset files keep the /datasets/ path in _source_url."""
    row = build_file_row(STARTED, "run-1", file_result(b"x", repo_type="dataset"))
    assert "/datasets/org/a/" in row["_source_url"]