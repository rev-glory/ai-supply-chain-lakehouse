import pytest

from ingestion import state_store


@pytest.fixture
def env(tmp_path, monkeypatch):
    """Isolated state DB and Bronze root for each test."""
    monkeypatch.setattr(state_store, "DATABASE_PATH", str(tmp_path / "state.db"))
    state_store.connect()
    return tmp_path

@pytest.fixture(autouse=True)
def mock_s3_upload(monkeypatch):
    from ingestion import ingest_catalog, osv_client

    monkeypatch.setattr(
        ingest_catalog,
        "upload_bronze_files",
        lambda **kwargs: [],
    )

    monkeypatch.setattr(
        osv_client,
        "upload_bronze_files",
        lambda **kwargs: [],
    )