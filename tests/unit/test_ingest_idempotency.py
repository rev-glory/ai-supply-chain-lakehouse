# File: tests/unit/test_ingest_idempotency.py
# Purpose: Tests that re-running the Hugging Face ingestion does not create new content, that the watermark never moves backward, and that a failed run leaves the watermark unchanged.
# Contents: FakeResponse test double, make_model(), fake_session(), read_bronze(), and three test functions.
# Depends on: pytest, json, gzip, ingestion (hf_client, ingest_catalog, state_store), and the env fixture that provides a temporary state database and Bronze folder. No network.
# Used by: make test-unit (python -m pytest tests/unit -q).

"""
Idempotency tests for the Hugging Face ingestion: reruns, watermark movement,
and failed runs.
"""


import pytest

from ingestion import hf_client, ingest_catalog, state_store
from tests.conftest import RecordingProducer


class FakeResponse:
    """Stands in for a requests response with only the attributes the ingestion code reads."""

    def __init__(self, status_code=200, body=None, headers=None, content=b""):
        """Store the status, JSON body, headers, and raw content.

        Args:
            status_code: HTTP status code.
            body: Value returned by json().
            headers: Response headers dict.
            content: Raw response bytes.
        """
        self.status_code = status_code
        self._body = body
        self.headers = headers or {}
        self.content = content
        self.links = {}

    def json(self):
        """Return the stored JSON body."""
        return self._body


def make_model(model_id, last_modified):
    """Build a minimal Hugging Face model record.

    Args:
        model_id: Repo ID.
        last_modified: Timestamp string in the Hub's format.

    Returns:
        A dict with id, lastModified, and downloads.
    """
    return {"id": model_id, "lastModified": last_modified, "downloads": 1}


def fake_session(models, file_content=b"license: mit"):
    """Build a fake session. The catalog URL returns the model list, and every other URL returns a fixed file body.

    Args:
        models: Model records returned for the catalog URL.
        file_content: Bytes returned for any repo file request.

    Returns:
        An object with a get() method.
    """
    class Session:
        """Fake requests session for the Hub API."""

        def get(self, url, params=None, timeout=None):
            """Return the model list for the catalog URL, otherwise the file body."""
            if url == ingest_catalog.BASE_URL:
                return FakeResponse(200, body=models)
            return FakeResponse(200, content=file_content)

    return Session()


def read_bronze(_bronze_root, table):
    """Read every row of a Bronze Delta table as dicts, from the test's BRONZE_DELTA_ROOT."""
    from storage.delta_store import open_table
    dt = open_table(table)
    return [] if dt is None else dt.to_pyarrow_table().to_pylist()


def test_rerun_does_not_duplicate_identical_payloads(env):
    """A rerun with an unchanged payload appends no new Bronze row (change detection skips it)."""
    models = [make_model("org/a", "2026-11-20T10:00:00.000Z")]

    ingest_catalog.run_entity(fake_session(models), hf_client.MODELS, bronze_root=str(env / "bronze"), producer=RecordingProducer())
    ingest_catalog.run_entity(fake_session(models), hf_client.MODELS, bronze_root=str(env / "bronze"), producer=RecordingProducer())

    rows = read_bronze(env / "bronze", "hf_models")
    hashes = [r["_payload_sha256"] for r in rows]

    assert len(set(hashes)) == 1
    assert len(rows) == 1


def test_watermark_does_not_move_backward_on_rerun(env):
    """The watermark after a second run is not earlier than after the first."""
    models = [make_model("org/a", "2026-11-20T10:00:00.000Z")]

    ingest_catalog.run_entity(fake_session(models), hf_client.MODELS, producer=RecordingProducer())
    first = state_store.get_watermark("hf_models")

    ingest_catalog.run_entity(fake_session(models), hf_client.MODELS, producer=RecordingProducer())
    second = state_store.get_watermark("hf_models")

    assert second >= first


def test_failed_run_leaves_watermark_unchanged(env):
    """A run that fails with HTTP 500 raises, and the watermark stays at its previous value."""
    models = [make_model("org/a", "2026-11-20T10:00:00.000Z")]
    ingest_catalog.run_entity(fake_session(models), hf_client.MODELS, producer=RecordingProducer())
    before = state_store.get_watermark("hf_models")

    class BrokenSession:
        """Fake session where every request returns HTTP 500."""

        def get(self, url, params=None, timeout=None):
            """Return a 500 response for any URL."""
            return FakeResponse(500)

    with pytest.raises(RuntimeError):
        ingest_catalog.run_entity(BrokenSession(), hf_client.MODELS, producer=RecordingProducer())

    assert state_store.get_watermark("hf_models") == before

def test_changed_payload_appends_new_row(env):
    """A model whose payload changes between runs gets a second Bronze row."""
    run1 = [make_model("org/a", "2026-11-20T10:00:00.000Z")]
    run2 = [make_model("org/a", "2026-11-21T10:00:00.000Z")]

    ingest_catalog.run_entity(fake_session(run1), hf_client.MODELS, producer=RecordingProducer())
    ingest_catalog.run_entity(fake_session(run2), hf_client.MODELS, producer=RecordingProducer())

    rows = read_bronze(env / "bronze", "hf_models")
    assert len(rows) == 2
    assert len({r["_payload_sha256"] for r in rows}) == 2