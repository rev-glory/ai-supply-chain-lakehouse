import pytest

from ingestion import state_store


@pytest.fixture
def env(tmp_path, monkeypatch):
    """Isolated state DB and Bronze root for each test."""
    monkeypatch.setattr(state_store, "DATABASE_PATH", str(tmp_path / "state.db"))
    state_store.connect()
    return tmp_path

