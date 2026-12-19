"""Dataset repos request dataset_info.json, not config.json."""

from ingestion import hf_client, ingest_catalog
from ingestion.hf_client import RateGate


def test_datasets_request_dataset_info_not_config(monkeypatch):
    seen = []

    def fake_fetch(session, repo_id, filename, repo_type=None, gate=None):
        seen.append(filename)
        return {
            "repo_id": repo_id, "filename": filename, "repo_type": repo_type,
            "status": "ok", "http_code": 200, "content": b"x", "file_url": "u",
        }

    monkeypatch.setattr(ingest_catalog, "fetch_file", fake_fetch)
    repos = [{hf_client.DATASETS.id_field: "org/data"}]

    ingest_catalog.fetch_repo_files(None, hf_client.DATASETS, repos, 1, RateGate())

    assert sorted(seen) == ["README.md", "dataset_info.json"]


def test_models_still_request_config_json(monkeypatch):
    seen = []

    def fake_fetch(session, repo_id, filename, repo_type=None, gate=None):
        seen.append(filename)
        return {
            "repo_id": repo_id, "filename": filename, "repo_type": repo_type,
            "status": "ok", "http_code": 200, "content": b"x", "file_url": "u",
        }

    monkeypatch.setattr(ingest_catalog, "fetch_file", fake_fetch)
    repos = [{hf_client.MODELS.id_field: "org/model"}]

    ingest_catalog.fetch_repo_files(None, hf_client.MODELS, repos, 1, RateGate())

    assert sorted(seen) == ["README.md", "config.json"]