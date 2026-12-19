"""Step 1: the watermark moves only after a successful publish."""

import pytest

from ingestion import hf_client, ingest_catalog, state_store, osv_client
from ingestion.kafka_producer import DeliveryError
from tests.unit.test_ingest_catalog import CatalogSession
from tests.unit.test_osv_incremental import OsvSession
from ingestion.timeutil import parse_ts
from tests.conftest import RecordingProducer

from ingestion import db


def count_runs():
    """Number of rows in the runs table for the current test schema."""
    with db.transaction() as conn:
        return conn.execute("SELECT COUNT(*) FROM runs").fetchone()[0]


def run_statuses():
    """Status of every run recorded in the current test schema, in start order."""
    with db.transaction() as conn:
        return [r[0] for r in conn.execute("SELECT status FROM runs ORDER BY started_at").fetchall()]
    

parse = parse_ts


def model(model_id, last_modified):
    """Minimal Hugging Face model record."""
    return {"id": model_id, "lastModified": last_modified, "downloads": 1}


def csv_with_one_entry():
    """A one-line modified_id.csv body, as a list of lines (matches OsvSession)."""
    return ["2026-11-10T09:00:00Z,PYSEC-1"]


class FailingProducer:
    """Producer whose publish always fails."""

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if on_delivery is not None:
            on_delivery("broker down", None)

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        return 0


class OrderRecordingProducer:
    """Records the watermark value seen at the moment each message is produced."""

    def __init__(self, entity_name):
        self.entity_name = entity_name
        self.watermark_at_publish = []

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.watermark_at_publish.append(state_store.get_watermark(self.entity_name))
        if on_delivery is not None:
            on_delivery(None, None)

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        return 0


def test_run_entity_publish_failure_keeps_watermark_and_marks_run_failed(env):
    """Publish raises: the watermark is not moved and the run is recorded as failed."""
    with pytest.raises(DeliveryError):
        ingest_catalog.run_entity(
            CatalogSession([model("m1", "2026-11-10T09:00:00Z")]),
            hf_client.MODELS,
            bronze_root=str(env / "bronze"),
            producer=FailingProducer(),
        )
    assert state_store.get_watermark("hf_models") is None
    assert run_statuses() == ["failed"]


def test_run_entity_publishes_before_watermark_moves(env):
    """The watermark still has its old value at the time each message is published."""
    old = "2026-11-01T00:00:00Z"
    state_store.set_watermark("hf_models", parse(old))

    producer = OrderRecordingProducer("hf_models")
    ingest_catalog.run_entity(
        CatalogSession([model("m1", "2026-11-10T09:00:00Z")]),
        hf_client.MODELS,
        bronze_root=str(env / "bronze"),
        producer=producer,
    )

    assert producer.watermark_at_publish
    assert all(w == parse(old) for w in producer.watermark_at_publish)
    assert state_store.get_watermark("hf_models") == parse("2026-11-10T09:00:00Z")


def test_run_osv_without_producer_raises(env):
    """run_osv refuses to run without a producer."""
    with pytest.raises(ValueError, match="Kafka producer"):
        osv_client.run_osv(OsvSession(csv_with_one_entry()), bronze_root=str(env / "bronze"), producer=None)
    assert state_store.get_watermark(osv_client.WATERMARK_KEY) is None


def test_run_osv_publish_failure_keeps_watermark(env):
    """OSV publish raises: the incremental watermark is not moved."""
    with pytest.raises(DeliveryError):
        osv_client.run_osv(
            OsvSession(csv_with_one_entry()),
            bronze_root=str(env / "bronze"),
            producer=FailingProducer()
        )
    assert state_store.get_watermark(osv_client.WATERMARK_KEY) is None

def test_capped_run_does_not_move_watermark_past_skipped_records(env):
    """With max_repos smaller than the record count, the watermark stays at or before the oldest skipped record."""
    records = [
        model("newest", "2026-11-12T09:00:00Z"),
        model("middle", "2026-11-11T09:00:00Z"),
        model("oldest", "2026-11-10T09:00:00Z"),
    ]
    ingest_catalog.run_entity(
        CatalogSession(records), hf_client.MODELS,
        bronze_root=str(env / "bronze"), max_repos=1, producer=RecordingProducer(),
    )
    # Only "newest" had repo files fetched. The watermark must not pass "middle" or "oldest".
    assert state_store.get_watermark("hf_models") <= parse("2026-11-10T09:00:00Z")


def test_capped_run_with_no_fetches_leaves_watermark_unchanged(env):
    """max_repos=0 fetches nothing, so the watermark does not move."""
    state_store.set_watermark("hf_models", parse("2026-11-01T00:00:00Z"))
    ingest_catalog.run_entity(
        CatalogSession([model("m1", "2026-11-12T09:00:00Z")]), hf_client.MODELS,
        bronze_root=str(env / "bronze"), max_repos=0, producer=RecordingProducer(),
    )
    assert state_store.get_watermark("hf_models") == parse("2026-11-01T00:00:00Z")


def test_uncapped_run_moves_watermark_to_newest(env):
    """Without a cap every record is fetched, so the watermark is the newest timestamp."""
    ingest_catalog.run_entity(
        CatalogSession([model("a", "2026-11-12T09:00:00Z"), model("b", "2026-11-10T09:00:00Z")]),
        hf_client.MODELS, bronze_root=str(env / "bronze"), producer=RecordingProducer(),
    )
    assert state_store.get_watermark("hf_models") == parse("2026-11-12T09:00:00Z")