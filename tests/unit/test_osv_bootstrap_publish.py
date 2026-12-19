"""The OSV bootstrap publishes one event per advisory, then sets the watermark."""

import json
import zipfile

import pytest

from ingestion import osv_client, state_store
from ingestion.kafka_producer import DeliveryError
from ingestion.timeutil import parse_ts


def build_zip(path, entries):
    """Write a zip with the given {name: text} entries and return its path."""
    with zipfile.ZipFile(path, "w") as z:
        for name, data in entries.items():
            z.writestr(name, data)
    return path


def advisory(advisory_id, modified):
    """Return the text of one advisory JSON file."""
    return json.dumps({"id": advisory_id, "modified": modified})


class RecordingProducer:
    """Records every produced message, and the watermark seen at publish time."""

    def __init__(self):
        self.messages = []
        self.watermark_at_publish = []

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.messages.append((topic, key, json.loads(value)))
        self.watermark_at_publish.append(state_store.get_watermark(osv_client.WATERMARK_KEY))
        if on_delivery is not None:
            on_delivery(None, None)

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        return 0


class FailingProducer(RecordingProducer):
    """Producer whose every delivery fails."""

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if on_delivery is not None:
            on_delivery("broker down", None)


@pytest.fixture
def boot(tmp_path, monkeypatch, env):
    """Point Bronze at the test folder and stub out S3 upload."""
    monkeypatch.setattr(osv_client, "BRONZE_ROOT", str(env / "bronze"))
    monkeypatch.setattr(osv_client, "upload_bronze_files", lambda **kwargs: [])
    return tmp_path


def test_bootstrap_publishes_one_event_per_advisory(boot):
    """Three advisories produce three events, keyed by advisory_id."""
    zip_path = build_zip(boot / "all.zip", {
        "A.json": advisory("PYSEC-A", "2026-11-10T09:00:00Z"),
        "B.json": advisory("PYSEC-B", "2026-11-11T09:00:00Z"),
        "C.json": advisory("PYSEC-C", "2026-11-12T09:00:00Z"),
    })
    producer = RecordingProducer()

    count = osv_client.bootstrap_load(str(zip_path), producer=producer)

    assert count == 3
    assert sorted(key for _, key, _ in producer.messages) == [b"PYSEC-A", b"PYSEC-B", b"PYSEC-C"]
    assert all(topic == osv_client.OSV_TOPIC for topic, _, _ in producer.messages)


def test_watermark_is_unset_during_publish_and_newest_after(boot):
    """The watermark has not moved when messages are published, and equals the newest modified afterwards."""
    zip_path = build_zip(boot / "all.zip", {
        "A.json": advisory("PYSEC-A", "2026-11-10T09:00:00Z"),
        "B.json": advisory("PYSEC-B", "2026-11-12T09:00:00Z"),
    })
    producer = RecordingProducer()

    osv_client.bootstrap_load(str(zip_path), producer=producer)

    assert all(w is None for w in producer.watermark_at_publish)
    assert state_store.get_watermark(osv_client.WATERMARK_KEY) == parse_ts("2026-11-12T09:00:00Z")


def test_failed_publish_leaves_watermark_and_bootstrap_marker_unset(boot, monkeypatch):
    """If the publish fails, the bootstrap is not recorded as complete and the watermark does not move."""
    zip_path = build_zip(boot / "all.zip", {
        "A.json": advisory("PYSEC-A", "2026-11-10T09:00:00Z"),
    })
    monkeypatch.setattr(osv_client, "download_and_bootstrap_all_zip",
                        lambda session, target, bootstrap: bootstrap(str(zip_path)))

    with pytest.raises(DeliveryError):
        osv_client.run_osv_bootstrap(object(), producer=FailingProducer())

    assert state_store.get_watermark(osv_client.WATERMARK_KEY) is None
    assert state_store.get_watermark(osv_client.BOOTSTRAP_KEY) is None


def test_bootstrap_load_without_producer_raises(boot):
    """No producer: the function refuses before writing anything."""
    zip_path = build_zip(boot / "all.zip", {
        "A.json": advisory("PYSEC-A", "2026-11-10T09:00:00Z"),
    })
    with pytest.raises(ValueError, match="Kafka producer"):
        osv_client.bootstrap_load(str(zip_path), producer=None)
    assert state_store.get_watermark(osv_client.WATERMARK_KEY) is None


def test_pipeline_refuses_to_run_before_bootstrap(env, monkeypatch):
    """run_osv_pipeline fails with a clear message if the bootstrap has never run."""
    with pytest.raises(RuntimeError, match="make bootstrap-osv"):
        osv_client.run_osv_pipeline(object(), producer=RecordingProducer())


def test_pipeline_runs_incremental_sync_after_bootstrap(env, monkeypatch):
    """After the bootstrap marker is set, run_osv_pipeline calls the incremental sync with the producer."""
    state_store.set_watermark(osv_client.BOOTSTRAP_KEY, parse_ts("2026-11-10T00:00:00Z"))
    calls = []
    monkeypatch.setattr(osv_client, "run_osv",
                        lambda session, bronze_root, producer: calls.append(producer))
    producer = RecordingProducer()

    osv_client.run_osv_pipeline(object(), producer=producer)

    assert calls == [producer]


def test_bootstrap_skipped_when_already_complete(env, monkeypatch):
    """Without force, a completed bootstrap is not run again."""
    state_store.set_watermark(osv_client.BOOTSTRAP_KEY, parse_ts("2026-11-10T00:00:00Z"))
    monkeypatch.setattr(osv_client, "download_and_bootstrap_all_zip",
                        lambda *a, **k: pytest.fail("bootstrap should not run"))

    assert osv_client.run_osv_bootstrap(object(), producer=RecordingProducer()) is None