import hashlib
from datetime import UTC, datetime

from ingestion import hf_client
from ingestion.hf_client import MODELS
from ingestion.ingest_catalog import build_file_row, build_record_row

REQUIRED_KEYS = {
    "_ingested_at_utc",
    "_source_url",
    "_run_id",
    "_source",
    "_payload",
    "_payload_sha256",
}

STARTED = datetime(2026, 11, 20, 10, 0, tzinfo=UTC)


def file_result(content, filename="README.md", repo_type="model"):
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
    row = build_record_row(STARTED, "run-1", MODELS, {"id": "org/a", "lastModified": "x"})
    assert REQUIRED_KEYS <= row.keys()


def test_record_row_hash_matches_payload():
    row = build_record_row(STARTED, "run-1", MODELS, {"id": "org/a"})
    expected = hashlib.sha256(row["_payload"].encode("utf-8")).hexdigest()
    assert row["_payload_sha256"] == expected


def test_file_row_has_all_required_keys():
    row = build_file_row(STARTED, "run-1", file_result(b"license: mit"))
    assert REQUIRED_KEYS <= row.keys()


def test_file_row_hash_matches_content():
    content = b"license: mit"
    row = build_file_row(STARTED, "run-1", file_result(content))
    assert row["_payload_sha256"] == hashlib.sha256(content).hexdigest()
    assert row["_payload"] == "license: mit"


def test_file_row_none_content_gives_none_hash():
    row = build_file_row(STARTED, "run-1", file_result(None))
    assert row["_payload"] is None
    assert row["_payload_sha256"] is None


def test_file_row_uses_fetched_url_for_dataset():
    row = build_file_row(STARTED, "run-1", file_result(b"x", repo_type="dataset"))
    assert "/datasets/org/a/" in row["_source_url"]