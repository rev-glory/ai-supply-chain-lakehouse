from datetime import UTC, datetime, timedelta

from ingestion import ingest_catalog, state_store
from ingestion.hf_client import DATASETS, MODELS


class FakeResponse:
    def __init__(self, status_code=200, body=None, headers=None, content=b""):
        self.status_code = status_code
        self._body = body
        self.headers = headers or {}
        self.content = content
        self.links = {}

    def json(self):
        return self._body


class CatalogSession:
    """Serves the catalog body for any catalog URL and a fixed file body otherwise."""

    def __init__(self, records, file_content=b"license: mit"):
        self._records = records
        self._file_content = file_content

    def get(self, url, params=None, timeout=None):
        if url in (MODELS.api_url, DATASETS.api_url):
            return FakeResponse(200, body=self._records)
        return FakeResponse(200, content=self._file_content)


class BrokenSession:
    def get(self, url, params=None, timeout=None):
        return FakeResponse(500)

# @pytest.fixture
# def env(tmp_path, monkeypatch):
#     monkeypatch.setattr(state_store, "DATABASE_PATH", str(tmp_path / "state.db"))
#     state_store.connect()
#     return tmp_path


def utc(*args):
    return datetime(*args, tzinfo=UTC)

def iso_z(ts):
    return ts.isoformat().replace("+00:00", "Z")

def record(model_id, ts):
    return {"id": model_id, "lastModified": iso_z(ts)}


# Overlap window
def test_overlap_window_keeps_recent_and_drops_old(env):
    stored = utc(2026, 11, 20, 10, 0)
    state_store.set_watermark("hf_models", stored)

    inside = stored - timedelta(minutes=10)   # within 15-minute overlap
    outside = stored - timedelta(minutes=20)  # beyond it
    records = [record("org/inside", inside), record("org/outside", outside)]

    kept, _ = ingest_catalog.collect_new_records(
        CatalogSession(records), MODELS, prev_watermark=stored, max_pages=1
    )

    assert [r["id"] for r in kept] == ["org/inside"]


# Out-of-order timestamps
def test_out_of_order_records_give_true_maximum_watermark(env):
    t1 = utc(2026, 11, 20, 10, 0)
    t2 = t1 + timedelta(minutes=5)
    t3 = t1 + timedelta(minutes=10)
    records = [record("org/c", t3), record("org/a", t1), record("org/b", t2)]

    kept, new_watermark = ingest_catalog.collect_new_records(
        CatalogSession(records), MODELS, prev_watermark=None, max_pages=1
    )

    assert new_watermark == t3
    assert len(kept) == 3

# Independent watermarks
def test_models_and_datasets_have_independent_watermarks(env):
    records = [record("org/a", utc(2026, 11, 20, 10, 0))]

    ingest_catalog.run_entity(CatalogSession(records), MODELS, bronze_root=str(env / "bronze"))
    ingest_catalog.run_entity(CatalogSession(records), DATASETS, bronze_root=str(env / "bronze"))

    assert state_store.get_watermark("hf_models") == utc(2026, 11, 20, 10, 0)
    assert state_store.get_watermark("hf_datasets") == utc(2026, 11, 20, 10, 0)


def test_datasets_run_does_not_touch_models_watermark(env):
    ingest_catalog.run_entity(
        CatalogSession([record("org/a", utc(2026, 11, 20, 10, 0))]),
        MODELS, bronze_root=str(env / "bronze"),
    )
    models_before = state_store.get_watermark("hf_models")

    ingest_catalog.run_entity(
        CatalogSession([record("ds/x", utc(2026, 11, 25, 9, 0))]),
        DATASETS, bronze_root=str(env / "bronze"),
    )

    assert state_store.get_watermark("hf_models") == models_before


# repo_type in file rows
def test_build_file_row_carries_repo_type():
    result = {
        "repo_id": "org/data", "filename": "README.md", "repo_type": "dataset",
        "file_url" : "" ,"status": "ok", "http_code": 200, "content": b"hi",
    }

    row = ingest_catalog.build_file_row(datetime.now(UTC), "run-1", result)

    assert row["repo_type"] == "dataset"


def test_dataset_run_writes_repo_type_dataset_in_file_rows(env):
    ingest_catalog.run_entity(
        CatalogSession([record("ds/x", utc(2026, 11, 20, 10, 0))]),
        DATASETS, bronze_root=str(env / "bronze"),
    )

    rows = []
    import gzip
    import json
    for path in (env / "bronze" / "hf_datasets_repo_files").rglob("*.jsonl.gz"):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            rows.extend(json.loads(line) for line in f)

    assert rows and all(r["repo_type"] == "dataset" for r in rows)

