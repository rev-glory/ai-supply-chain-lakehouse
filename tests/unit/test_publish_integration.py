# File: tests/unit/test_publish_integration.py
# Purpose: Tests that the Hugging Face and OSV ingestion paths publish Kafka events correctly, and that a failed publish marks the run as failed and leaves the watermark unchanged.
# Contents: RecordingProducer and FailingProducer test doubles, CatalogResponse and OsvResponse, hf_session() and OsvSession factories, run_statuses() helper, and seven test functions.
# Depends on: pytest, ingestion (hf_client, ingest_catalog, kafka_producer, osv_client, state_store), ingestion.kafka_producer (DeliveryError), and the env fixture that provides a temporary state database and Bronze folder. No broker, no network.
# Used by: make test-unit (python -m pytest tests/unit -q).

"""
Integration-style unit tests for the publish step: the Hugging Face path and the
OSV path, with a fake producer in place of Kafka.

These tests use the env fixture, so they need the shared state database fixture
to be available in tests/conftest.py.
"""

import json
import sqlite3
from contextlib import closing

import pytest
from pathlib import Path

from ingestion import hf_client, ingest_catalog, kafka_producer, osv_client, state_store
from ingestion.kafka_producer import DeliveryError

# URLs used by the fake OSV session. Must match the URLs in osv_client.
CSV_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/modified_id.csv"
ADVISORY_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/{}.json"

# State-store key for the OSV incremental watermark.
WATERMARK_KEY = "osv_pypi_advisories"


class RecordingProducer:
    """Fake producer. Accepts every message and reports successful delivery."""

    def __init__(self):
        """Create an empty list of sent messages."""
        self.sent = []  # (topic, key, value) tuples

    def produce(self, topic, key=None, value=None, on_delivery=None):
        """Record the message and report success to the callback, if one is given."""
        self.sent.append((topic, key, value))
        if on_delivery is not None:
            on_delivery(None, None)

    def poll(self, timeout=0):
        """Return 0. No events to serve."""
        return 0

    def flush(self, timeout=None):
        """Return 0. Nothing is left undelivered."""
        return 0


class FailingProducer(RecordingProducer):
    """Fake producer that reports every delivery as failed."""

    def produce(self, topic, key=None, value=None, on_delivery=None):
        """Record the message and report a delivery failure to the callback."""
        self.sent.append((topic, key, value))
        on_delivery("broker unavailable", None)


class CatalogResponse:
    """Stands in for a requests response from the Hugging Face catalog or file endpoints."""

    def __init__(self, status_code=200, body=None, content=b""):
        """Store the status, JSON body, and raw content.

        Args:
            status_code: HTTP status code.
            body: Value returned by json().
            content: Raw response bytes.
        """
        self.status_code = status_code
        self._body = body
        self.content = content
        self.headers = {}
        self.links = {}

    def json(self):
        """Return the stored JSON body."""
        return self._body


class OsvResponse:
    """Stands in for a requests response from the OSV endpoints."""

    def __init__(self, status_code=200, lines=None, body=b""):
        """Store the status, CSV lines, and raw body.

        Args:
            status_code: HTTP status code.
            lines: Lines returned by iter_lines(), for the CSV endpoint.
            body: Raw bytes returned as content, for the advisory endpoint.
        """
        self.status_code = status_code
        self._lines = lines or []
        self.content = body
        self.headers = {}

    def iter_lines(self, decode_unicode=False):
        """Yield the stored lines."""
        yield from self._lines

    def raise_for_status(self):
        """Raise RuntimeError for status codes of 400 and above."""
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def make_model(model_id, last_modified="2026-11-20T10:00:00.000Z"):
    """Build a minimal Hugging Face model record.

    Args:
        model_id: Repo ID.
        last_modified: Timestamp string in the Hub's format.

    Returns:
        A dict with id, lastModified, and downloads.
    """
    return {"id": model_id, "lastModified": last_modified, "downloads": 1}


def hf_session(models, file_content=b"license: mit"):
    """Build a fake session that serves the model list and a fixed file body.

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
                return CatalogResponse(200, body=models)
            return CatalogResponse(200, content=file_content)

    return Session()


class OsvSession:
    """Fake requests session for OSV. Serves the CSV and a generated advisory body for each ID."""

    def __init__(self, csv_lines):
        """Store the CSV lines to serve.

        Args:
            csv_lines: Lines returned for the modified_id.csv URL.
        """
        self._csv_lines = csv_lines

    def get(self, url, stream=False, timeout=None):
        """Return the CSV for the CSV URL, otherwise a small advisory JSON body for the ID in the URL."""
        if url == CSV_URL:
            return OsvResponse(200, lines=self._csv_lines)
        advisory_id = url.rsplit("/", 1)[-1].removesuffix(".json")
        return OsvResponse(200, body=json.dumps({"id": advisory_id}).encode())


def run_statuses(env):
    """Return the status of every run in the state database, oldest first.

    Args:
        env: Test environment (unused in the body, but it ensures the database is set up).

    Returns:
        A list of status strings.
    """
    with closing(sqlite3.connect(state_store.DATABASE_PATH)) as conn:
        rows = conn.execute("SELECT status FROM runs ORDER BY started_at").fetchall()
    return [row[0] for row in rows]


def test_run_entity_publishes_one_message_per_new_record(env):
    """Each new model record produces one Kafka message on the models topic, keyed by its ID."""
    models = [make_model("org/a"), make_model("org/b")]
    producer = RecordingProducer()

    ingest_catalog.run_entity(
        hf_session(models), hf_client.MODELS,
        bronze_root=str(env / "bronze"), producer=producer,
    )

    assert [key for _, key, _ in producer.sent] == [b"org/a", b"org/b"]
    assert all(topic == kafka_producer.HF_MODELS_TOPIC for topic, _, _ in producer.sent)


def test_run_entity_without_producer_does_not_publish(env, monkeypatch):
    """With no producer, publish_records is never called."""
    def fail_if_called(*args, **kwargs):
        """Fail the test if the publish function is called."""
        raise AssertionError("publish_records should not be called")

    monkeypatch.setattr(ingest_catalog, "publish_records", fail_if_called)

    ingest_catalog.run_entity(
        hf_session([make_model("org/a")]), hf_client.MODELS,
        bronze_root=str(env / "bronze"),
    )

def test_run_entity_uploads_created_bronze_files(env, monkeypatch):
    uploaded = {}

    def record_upload(files, bronze_root, bucket=None):
        uploaded["files"] = files
        uploaded["bronze_root"] = bronze_root
        return [f"s3://test-bucket/{Path(path).name}" for path in files]

    monkeypatch.setattr(
        ingest_catalog, "upload_bronze_files", record_upload
    )

    bronze_root = env / "bronze"

    ingest_catalog.run_entity(
        hf_session([make_model("org/a")]),
        hf_client.MODELS,
        bronze_root=str(bronze_root),
    )

    assert uploaded["bronze_root"] == str(bronze_root)
    assert uploaded["files"]
    assert all(Path(path).exists() for path in uploaded["files"])
    assert all(Path(path).suffix == ".gz" for path in uploaded["files"])


def test_run_entity_upload_failure_marks_run_failed(env, monkeypatch):
    def fail_upload(**kwargs):
        raise RuntimeError("S3 upload failed")

    def fail_if_published(*args, **kwargs):
        raise AssertionError("Kafka publishing must not happen")

    monkeypatch.setattr(
        ingest_catalog, "upload_bronze_files", fail_upload
    )
    monkeypatch.setattr(
        ingest_catalog, "publish_records", fail_if_published
    )

    with pytest.raises(RuntimeError, match="S3 upload failed"):
        ingest_catalog.run_entity(
            hf_session([make_model("org/a")]),
            hf_client.MODELS,
            bronze_root=str(env / "bronze"),
            producer=RecordingProducer(),
        )

    assert run_statuses(env) == ["failed"]
    assert state_store.get_watermark("hf_models") is None


def test_run_entity_publish_failure_marks_run_failed(env):
    """A failed publish raises DeliveryError, marks the run failed, and leaves the watermark unset."""
    with pytest.raises(DeliveryError):
        ingest_catalog.run_entity(
            hf_session([make_model("org/a")]), hf_client.MODELS,
            bronze_root=str(env / "bronze"), producer=FailingProducer(),
        )

    assert run_statuses(env) == ["failed"]
    assert state_store.get_watermark("hf_models") is None


def test_run_osv_publishes_one_event_per_advisory(env):
    """Each changed advisory produces one event on the OSV topic, keyed by advisory_id, with modified and run_id."""
    csv = ["2026-11-10T09:00:00Z,OSV-1", "2026-11-11T09:00:00Z,OSV-2"]
    producer = RecordingProducer()

    osv_client.run_osv(
        OsvSession(csv), bronze_root=str(env / "bronze"), producer=producer,
    )

    assert all(topic == kafka_producer.OSV_TOPIC for topic, _, _ in producer.sent)
    assert [key for _, key, _ in producer.sent] == [b"OSV-1", b"OSV-2"]

    events = [json.loads(value) for _, _, value in producer.sent]
    assert [event["advisory_id"] for event in events] == ["OSV-1", "OSV-2"]
    assert all("modified" in event and "run_id" in event for event in events)

def test_run_osv_uploads_created_bronze_files(env, monkeypatch):
    uploaded = {}

    def record_upload(files, bronze_root, bucket=None):
        uploaded["files"] = files
        uploaded["bronze_root"] = bronze_root
        return [
            f"s3://test-bucket/{Path(path).name}"
            for path in files
        ]

    monkeypatch.setattr(
        osv_client, "upload_bronze_files", record_upload
    )

    bronze_root = env / "bronze"

    osv_client.run_osv(
        OsvSession(["2026-11-10T09:00:00Z,OSV-1"]),
        bronze_root=str(bronze_root),
    )

    assert uploaded["bronze_root"] == str(bronze_root)
    assert uploaded["files"]
    assert all(Path(path).is_file() for path in uploaded["files"])
    assert all(Path(path).suffix == ".gz" for path in uploaded["files"])

def test_run_osv_upload_failure_marks_run_failed(env, monkeypatch):
    def fail_upload(**kwargs):
        raise RuntimeError("S3 upload failed")

    def fail_if_published(*args, **kwargs):
        raise AssertionError("Kafka publishing must not happen")

    monkeypatch.setattr(
        osv_client, "upload_bronze_files", fail_upload
    )
    monkeypatch.setattr(
        osv_client, "publish_records", fail_if_published
    )

    with pytest.raises(RuntimeError, match="S3 upload failed"):
        osv_client.run_osv(
            OsvSession(["2026-11-10T09:00:00Z,OSV-1"]),
            bronze_root=str(env / "bronze"),
            producer=RecordingProducer(),
        )

    assert run_statuses(env) == ["failed"]
    assert state_store.get_watermark(WATERMARK_KEY) is None


def test_run_osv_publish_failure_marks_run_failed(env):
    """A failed OSV publish raises DeliveryError, marks the run failed, and leaves the OSV watermark unset."""
    csv = ["2026-11-10T09:00:00Z,OSV-1"]

    with pytest.raises(DeliveryError):
        osv_client.run_osv(
            OsvSession(csv), bronze_root=str(env / "bronze"),
            producer=FailingProducer(),
        )

    assert run_statuses(env) == ["failed"]
    assert state_store.get_watermark(WATERMARK_KEY) is None


def test_run_osv_empty_csv_publishes_nothing(env):
    """With an empty CSV, no events are published."""
    producer = RecordingProducer()

    osv_client.run_osv(
        OsvSession([]), bronze_root=str(env / "bronze"), producer=producer,
    )

    assert producer.sent == []