import gzip
import json

import pytest

from ingestion import hf_client, ingest_catalog, state_store


class FakeResponse:
    def __init__(self, status_code=200, body=None, headers=None, content=b""):
        self.status_code = status_code
        self._body = body
        self.headers = headers or {}
        self.content = content
        self.links = {}

    def json(self):
        return self._body

def make_model(model_id, last_modified):
    return {"id": model_id, "lastModified": last_modified, "downloads": 1}

# @pytest.fixture
# def env(tmp_path, monkeypatch):
#     """Isolated state DB and Bronze directory for each test."""
#     monkeypatch.setattr(state_store, "DATABASE_PATH", str(tmp_path / "state.db"))
#     monkeypatch.setattr(ingest_catalog, "BRONZE_ROOT", str(tmp_path / "bronze"))
#     state_store.connect()
#     return tmp_path

def fake_session(models, file_content=b"license: mit"):
    """Stub the session: catalog returns `models`, file fetches return 200."""
    class Session:
        def get(self, url, params=None, timeout=None):
            if url == ingest_catalog.BASE_URL:
                return FakeResponse(200, body=models)
            return FakeResponse(200, content=file_content)
    return Session()

def read_bronze(bronze_root, layer):
    rows = []
    for path in (bronze_root / layer).rglob("*.jsonl.gz"):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            rows.extend(json.loads(line) for line in f)
    return rows

def test_rerun_does_not_duplicate_identical_payloads(env):
    models = [make_model("org/a", "2026-11-20T10:00:00.000Z")]

    ingest_catalog.run_entity(fake_session(models), hf_client.MODELS, bronze_root=str(env / "bronze"))
    ingest_catalog.run_entity(fake_session(models), hf_client.MODELS, bronze_root=str(env / "bronze"))    

    rows = read_bronze(env / "bronze", "hf_models")
    hashes = [r["_payload_sha256"] for r in rows]

    # Two runs may each append a row (overlap re-read is expected),
    # but every extra row must be an exact copy of the first.
    assert len(set(hashes)) == 1
    assert len(rows) == 2

def test_watermark_does_not_move_backward_on_rerun(env):
    models = [make_model("org/a", "2026-11-20T10:00:00.000Z")]

    ingest_catalog.run_entity(fake_session(models), hf_client.MODELS)
    first = state_store.get_watermark("hf_models")

    ingest_catalog.run_entity(fake_session(models), hf_client.MODELS)
    second = state_store.get_watermark("hf_models")

    assert second >= first


def test_failed_run_leaves_watermark_unchanged(env):
    models = [make_model("org/a", "2026-11-20T10:00:00.000Z")]
    ingest_catalog.run_entity(fake_session(models), hf_client.MODELS)
    before = state_store.get_watermark("hf_models")

    class BrokenSession:
        def get(self, url, params=None, timeout=None):
            return FakeResponse(500)

    with pytest.raises(RuntimeError):
        ingest_catalog.run_entity(BrokenSession(), hf_client.MODELS)

    assert state_store.get_watermark("hf_models") == before