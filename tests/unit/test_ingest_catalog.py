# File: tests/unit/test_ingest_catalog.py
# Purpose: Unit tests for the Hugging Face ingestion flow: the overlap window, watermark handling, independent watermarks for models and datasets, and repo_type on file rows.
# Contents: FakeResponse, CatalogSession and BrokenSession test doubles, helpers utc(), iso_z(), record(), a commented-out env fixture, and six test functions.
# Depends on: pytest (through the env fixture), ingestion.ingest_catalog, ingestion.state_store, ingestion.hf_client (MODELS, DATASETS). Uses a temporary state database and Bronze folder. No network.
# Used by: make test-unit (python -m pytest tests/unit -q).

from datetime import UTC, datetime, timedelta

from ingestion import ingest_catalog, state_store
from ingestion.hf_client import DATASETS, MODELS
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


class CatalogSession:
    """Fake session. Returns the record list for either catalog URL, and a fixed file body for any other URL."""

    def __init__(self, records, file_content=b"license: mit"):
        """Store the records to serve and the file body to serve.

        Args:
            records: List of catalog records returned for the models or datasets API URL.
            file_content: Bytes returned for any repo file request.
        """
        self._records = records
        self._file_content = file_content

    def get(self, url, params=None, timeout=None):
        """Return the catalog body for a catalog URL, otherwise the file body."""
        if url in (MODELS.api_url, DATASETS.api_url):
            return FakeResponse(200, body=self._records)
        return FakeResponse(200, content=self._file_content)


class BrokenSession:
    """Fake session where every request returns HTTP 500. Used to test failure handling."""

    def get(self, url, params=None, timeout=None):
        """Return a 500 response for any URL."""
        return FakeResponse(500)


# The env fixture is now provided by tests/conftest.py (or tests/conftest_state.py),
# so this copy is commented out. Remove it once the shared fixture is confirmed to load.
# @pytest.fixture
# def env(tmp_path, monkeypatch):
#     monkeypatch.setattr(state_store, "DATABASE_PATH", str(tmp_path / "state.db"))
#     state_store.connect()
#     return tmp_path


def utc(*args):
    """Build a timezone-aware UTC datetime from the same arguments as datetime()."""
    return datetime(*args, tzinfo=UTC)


def iso_z(ts):
    """Format a datetime as ISO 8601 with a trailing Z, the way the Hub returns it."""
    return ts.isoformat().replace("+00:00", "Z")


def record(model_id, ts):
    """Build a minimal catalog record with an ID and a lastModified value.

    Args:
        model_id: Repo ID.
        ts: Timezone-aware datetime for lastModified.

    Returns:
        A dict with id and lastModified.
    """
    return {"id": model_id, "lastModified": iso_z(ts)}


def test_overlap_window_keeps_recent_and_drops_old(env):
    """Records inside the overlap window are kept, and records older than it are dropped."""
    stored = utc(2026, 11, 20, 10, 0)
    state_store.set_watermark("hf_models", stored)

    inside = stored - timedelta(minutes=10)   # within the 15-minute overlap
    outside = stored - timedelta(minutes=20)  # beyond the overlap
    records = [record("org/inside", inside), record("org/outside", outside)]

    kept, _ = ingest_catalog.collect_new_records(
        CatalogSession(records), MODELS, prev_watermark=stored, max_pages=1
    )

    assert [r["id"] for r in kept] == ["org/inside"]


def test_out_of_order_records_give_true_maximum_watermark(env):
    """The new watermark is the latest lastModified, even when records arrive out of order."""
    t1 = utc(2026, 11, 20, 10, 0)
    t2 = t1 + timedelta(minutes=5)
    t3 = t1 + timedelta(minutes=10)
    records = [record("org/c", t3), record("org/a", t1), record("org/b", t2)]

    kept, new_watermark = ingest_catalog.collect_new_records(
        CatalogSession(records), MODELS, prev_watermark=None, max_pages=1
    )

    assert new_watermark == t3
    assert len(kept) == 3


def test_models_and_datasets_have_independent_watermarks(env):
    """Running both entities stores a separate watermark for each."""
    records = [record("org/a", utc(2026, 11, 20, 10, 0))]

    ingest_catalog.run_entity(CatalogSession(records), MODELS, bronze_root=str(env / "bronze"), producer=RecordingProducer())
    ingest_catalog.run_entity(CatalogSession(records), DATASETS, bronze_root=str(env / "bronze"), producer=RecordingProducer())

    assert state_store.get_watermark("hf_models") == utc(2026, 11, 20, 10, 0)
    assert state_store.get_watermark("hf_datasets") == utc(2026, 11, 20, 10, 0)


def test_datasets_run_does_not_touch_models_watermark(env):
    """A dataset run leaves the models watermark unchanged."""
    ingest_catalog.run_entity(
        CatalogSession([record("org/a", utc(2026, 11, 20, 10, 0))]),
        MODELS, bronze_root=str(env / "bronze"),
        producer=RecordingProducer()
    )
    models_before = state_store.get_watermark("hf_models")

    ingest_catalog.run_entity(
        CatalogSession([record("ds/x", utc(2026, 11, 25, 9, 0))]),
        DATASETS, bronze_root=str(env / "bronze"),
        producer=RecordingProducer()
    )

    assert state_store.get_watermark("hf_models") == models_before


def test_build_file_row_carries_repo_type():
    """A file row keeps the repo_type from the fetch result."""
    result = {
        "repo_id": "org/data", "filename": "README.md", "repo_type": "dataset",
        "file_url": "", "status": "ok", "http_code": 200, "content": b"hi",
    }

    row = ingest_catalog.build_file_row(datetime.now(UTC), "run-1", result)

    assert row["repo_type"] == "dataset"


def test_dataset_run_writes_repo_type_dataset_in_file_rows(env):
    """Every repo file row written by a dataset run has repo_type set to dataset."""
    ingest_catalog.run_entity(
        CatalogSession([record("ds/x", utc(2026, 11, 20, 10, 0))]),
        DATASETS, bronze_root=str(env / "bronze"),
        producer=RecordingProducer()
    )

    import gzip
    import json

    rows = []
    for path in (env / "bronze" / "hf_datasets_repo_files").rglob("*.jsonl.gz"):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            rows.extend(json.loads(line) for line in f)

    assert rows and all(r["repo_type"] == "dataset" for r in rows)