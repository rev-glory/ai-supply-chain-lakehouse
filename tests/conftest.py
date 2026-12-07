# File: tests/conftest.py
# Purpose: pytest fixture that gives each test its own empty state database.
# Contents: env() fixture. It points state_store at a temporary database file and creates the tables.
# Depends on: pytest, ingestion.state_store.
# Used by: Tests that need state_store. Intended to be imported or moved into tests/conftest.py.

import pytest

from ingestion import state_store


@pytest.fixture
def env(tmp_path, monkeypatch):
    """Create an isolated state database for one test.

    Replaces the module's database path with a file in the test's temporary folder,
    then creates the tables. Each test gets a fresh database.

    Args:
        tmp_path: pytest temporary folder, unique to the test.
        monkeypatch: pytest fixture used to change the module path for the test only.

    Returns:
        The temporary folder path.
    """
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

