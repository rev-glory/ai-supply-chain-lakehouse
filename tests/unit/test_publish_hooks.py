import json
import sqlite3
from contextlib import closing

import pytest

from ingestion import hf_client, ingest_catalog, kafka_producer, osv_client, state_store
from ingestion.kafka_producer import DeliveryError

CSV_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/modified_id.csv"
ADVISORY_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/{}.json"
WATERMARK_KEY = "osv_pypi_advisories"


class RecordingProducer:
    """Accepts every message and reports successful delivery."""

    def __init__(self):
        self.sent = []  # (topic, key, value) tuples

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.sent.append((topic, key, value))
        if on_delivery is not None:
            on_delivery(None, None)

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        return 0


class FailingProducer(RecordingProducer):
    """Reports every delivery as failed."""

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.sent.append((topic, key, value))
        on_delivery("broker unavailable", None)


class CatalogResponse:
    def __init__(self, status_code=200, body=None, content=b""):
        self.status_code = status_code
        self._body = body
        self.content = content
        self.headers = {}
        self.links = {}

    def json(self):
        return self._body


class OsvResponse:
    def __init__(self, status_code=200, lines=None, body=b""):
        self.status_code = status_code
        self._lines = lines or []
        self.content = body
        self.headers = {}

    def iter_lines(self, decode_unicode=False):
        yield from self._lines

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


def make_model(model_id, last_modified="2026-11-20T10:00:00.000Z"):
    return {"id": model_id, "lastModified": last_modified, "downloads": 1}


def hf_session(models, file_content=b"license: mit"):
    class Session:
        def get(self, url, params=None, timeout=None):
            if url == ingest_catalog.BASE_URL:
                return CatalogResponse(200, body=models)
            return CatalogResponse(200, content=file_content)

    return Session()


class OsvSession:
    def __init__(self, csv_lines):
        self._csv_lines = csv_lines

    def get(self, url, stream=False, timeout=None):
        if url == CSV_URL:
            return OsvResponse(200, lines=self._csv_lines)
        advisory_id = url.rsplit("/", 1)[-1].removesuffix(".json")
        return OsvResponse(200, body=json.dumps({"id": advisory_id}).encode())


def run_statuses(env):
    with closing(sqlite3.connect(state_store.DATABASE_PATH)) as conn:
        rows = conn.execute("SELECT status FROM runs ORDER BY started_at").fetchall()
    return [row[0] for row in rows]


def test_run_entity_publishes_one_message_per_new_record(env):
    models = [make_model("org/a"), make_model("org/b")]
    producer = RecordingProducer()

    ingest_catalog.run_entity(
        hf_session(models), hf_client.MODELS,
        bronze_root=str(env / "bronze"), producer=producer,
    )

    assert [key for _, key, _ in producer.sent] == [b"org/a", b"org/b"]
    assert all(topic == kafka_producer.HF_MODELS_TOPIC for topic, _, _ in producer.sent)


def test_run_entity_without_producer_does_not_publish(env, monkeypatch):
    def fail_if_called(*args, **kwargs):
        raise AssertionError("publish_records should not be called")

    monkeypatch.setattr(ingest_catalog, "publish_records", fail_if_called)

    ingest_catalog.run_entity(
        hf_session([make_model("org/a")]), hf_client.MODELS,
        bronze_root=str(env / "bronze"),
    )


def test_run_entity_publish_failure_marks_run_failed(env):
    with pytest.raises(DeliveryError):
        ingest_catalog.run_entity(
            hf_session([make_model("org/a")]), hf_client.MODELS,
            bronze_root=str(env / "bronze"), producer=FailingProducer(),
        )

    assert run_statuses(env) == ["failed"]
    # Documents the known gap: the watermark moved before publish failed.
    assert state_store.get_watermark("hf_models") is not None



def test_run_osv_publishes_one_event_per_advisory(env):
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


def test_run_osv_publish_failure_marks_run_failed(env):
    csv = ["2026-11-10T09:00:00Z,OSV-1"]

    with pytest.raises(DeliveryError):
        osv_client.run_osv(
            OsvSession(csv), bronze_root=str(env / "bronze"),
            producer=FailingProducer(),
        )

    assert run_statuses(env) == ["failed"]
    # Documents the known gap: the watermark moved before publish failed.
    assert state_store.get_watermark(WATERMARK_KEY) is not None


def test_run_osv_empty_csv_publishes_nothing(env):
    producer = RecordingProducer()

    osv_client.run_osv(
        OsvSession([]), bronze_root=str(env / "bronze"), producer=producer,
    )

    assert producer.sent == []