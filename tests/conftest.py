# File: tests/conftest.py
# Purpose: Shared pytest fixtures. Gives each test its own Postgres schema and its own temp folders.
# Contents: _admin_connect(), pg_schema, env, mock_s3_upload.
# Depends on: psycopg, pytest, config.settings, ingestion (db, ingest_catalog, osv_client).
# Used by: every test in tests/unit that takes env or pg_schema.

import uuid
from unittest import mock

import psycopg
import pytest

from config import settings as cfg
from ingestion import db

class RecordingProducer:
    """Test double for the Kafka producer. Records every produce call and never fails."""

    def __init__(self):
        self.messages = []

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.messages.append((topic, key, value))
        if on_delivery is not None:
            on_delivery(None, None)

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        return 0

def _admin_connect():
    """Open an autocommit connection to the test database, creating the database first if needed."""
    db._ensure_database(cfg.TEST_POSTGRES_DB)
    return psycopg.connect(f"{db._dsn()} dbname={cfg.TEST_POSTGRES_DB}", autocommit=True)


@pytest.fixture
def pg_schema(monkeypatch):
    """Give one test its own Postgres schema, created fresh and dropped afterwards."""
    name = f"t_{uuid.uuid4().hex[:12]}"
    admin = _admin_connect()
    admin.execute(f'CREATE SCHEMA "{name}"')
    admin.close()
    monkeypatch.setattr(db, "SCHEMA", name)
    db.ensure_schema()
    yield name
    admin = _admin_connect()
    admin.execute(f'DROP SCHEMA "{name}" CASCADE')
    admin.close()


@pytest.fixture
def env(tmp_path, monkeypatch, pg_schema):
    """Isolated state and Bronze folders for one test.

    State lives in a fresh Postgres schema. Bronze Delta points at tmp_path,
    so no test writes to SeaweedFS or the real data/ folder.
    """
    from storage import delta_store
    monkeypatch.setattr(delta_store, "BRONZE_DELTA_ROOT", str(tmp_path / "bronze"))
    return tmp_path


@pytest.fixture
def mock_s3_upload():
    """Replace S3 uploads with a no-op for tests that do not check uploads."""
    with mock.patch("storage.s3_client.upload_bronze_files", return_value=[]):
        yield


# @pytest.fixture
# def bronze_tmp(tmp_path, monkeypatch):
#     """Point Bronze Delta at a local temp folder for one test. No SeaweedFS needed."""
#     from storage import delta_store
#     root = tmp_path / "bronze"
#     monkeypatch.setattr(delta_store, "BRONZE_DELTA_ROOT", str(root))
#     return root