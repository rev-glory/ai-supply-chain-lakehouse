"""Lineage parents are queued, fetched within budget, and marked ok or unresolvable."""


import pytest

from ingestion import lineage, state_store
from ingestion.kafka_producer import HF_DATASETS_TOPIC, HF_MODELS_TOPIC, DeliveryError
from ingestion import db


def rows(sql):
    """Run a read-only query against the current test schema and return all rows."""
    with db.transaction() as conn:
        return conn.execute(sql).fetchall()

class FakeResp:
    """Stands in for a requests response with the attributes lineage.py reads."""

    def __init__(self, status_code, body=None, headers=None):
        self.status_code = status_code
        self._body = body
        self.headers = headers or {}

    def json(self):
        return self._body


class FakeSession:
    """Answers each URL from a dict. A list value is consumed one response per call."""

    def __init__(self, answers):
        self.answers = answers
        self.requested = []

    def get(self, url, timeout=None):
        self.requested.append(url)
        answer = self.answers[url]
        if isinstance(answer, list):
            return answer.pop(0)
        return answer


class RecordingProducer:
    """Records the topic of every message and never fails."""

    def __init__(self):
        self.topics = []

    def produce(self, topic, key=None, value=None, on_delivery=None):
        self.topics.append(topic)
        if on_delivery is not None:
            on_delivery(None, None)

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=None):
        return 0


class FailingProducer(RecordingProducer):
    """Every delivery fails."""

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if on_delivery is not None:
            on_delivery("broker down", None)


@pytest.fixture
def boot(env, monkeypatch):
    """Point lineage at the test Bronze folder, stub S3 upload and retry sleeps."""
    root = env / "bronze"
    monkeypatch.setattr(lineage, "BRONZE_ROOT", str(root))
    monkeypatch.setattr(lineage, "upload_bronze_files", lambda **kwargs: [])
    monkeypatch.setattr(lineage.time, "sleep", lambda seconds: None)
    return root


def url(kind, repo):
    return lineage.API_BASE[kind] + repo


def body(repo, tags=None):
    return {"id": repo, "lastModified": "2026-11-10T09:00:00.000Z", "downloads": 1, "tags": tags or []}


def test_lineage_refs_parses_base_and_dataset_tags():
    tags = [
        "base_model:finetune:Org/Base",
        "base_model:quantized:org/q",
        "base_model:org/plain",
        "dataset:org/data",
        "arxiv:1234",
        "license:mit",
    ]
    assert lineage.lineage_refs(tags) == [
        ("models", "org/base"),
        ("models", "org/q"),
        ("models", "org/plain"),
        ("datasets", "org/data"),
    ]


def test_enqueue_skips_known_and_duplicates(env):
    state_store.add_known_ids("models", ["org/known"])
    records = [
        {"tags": ["base_model:org/known"]},
        {"tags": ["base_model:org/new"]},
        {"tags": ["base_model:org/new"]},
    ]
    assert lineage.enqueue_refs(records, depth=1) == 1
    assert state_store.pending_lineage(10) == [("models", "org/new", 1)]


def test_ok_fetch_writes_publishes_and_marks_known(env, boot):
    session = FakeSession({url("models", "org/parent"): FakeResp(200, body("org/parent"))})
    state_store.enqueue_lineage("models", "org/parent", 1)
    producer = RecordingProducer()

    counts = lineage.expand_lineage(session, producer, budget=5)

    assert counts == {"ok": 1}
    assert state_store.lineage_status("models", "org/parent") == "ok"
    assert state_store.is_known("models", "org/parent")
    assert producer.topics == [HF_MODELS_TOPIC]
    assert list(boot.rglob("*.jsonl.gz"))


@pytest.mark.parametrize("code", [401, 403, 404])
def test_unavailable_parent_is_unresolvable_and_rejected(env, boot, code):
    session = FakeSession({url("models", "org/gone"): FakeResp(code)})
    state_store.enqueue_lineage("models", "org/gone", 1)

    counts = lineage.expand_lineage(session, RecordingProducer(), budget=5)

    assert counts == {"unresolvable": 1}
    assert state_store.lineage_status("models", "org/gone") == "unresolvable"
    assert len(session.requested) == 1  # not retried
    assert rows("SELECT source_key, reason FROM rejected_records") == [
        ("models:org/gone", "unresolvable_parent")
    ]


def test_rate_limit_is_retried_then_succeeds(env, boot):
    session = FakeSession({
        url("models", "org/slow"): [
            FakeResp(429, headers={"Retry-After": "0"}),
            FakeResp(200, body("org/slow")),
        ],
    })
    state_store.enqueue_lineage("models", "org/slow", 1)

    counts = lineage.expand_lineage(session, RecordingProducer(), budget=5)

    assert counts == {"ok": 1}
    assert len(session.requested) == 2


def test_budget_limits_fetches_and_leaves_rest_pending(env, boot):
    answers = {url("models", r): FakeResp(200, body(r)) for r in ("org/a", "org/b", "org/c")}
    session = FakeSession(answers)
    for repo in ("org/a", "org/b", "org/c"):
        state_store.enqueue_lineage("models", repo, 1)

    counts = lineage.expand_lineage(session, RecordingProducer(), budget=2)

    assert sum(counts.values()) == 2
    assert state_store.count_pending() == 1


def test_failed_publish_leaves_parent_pending(env, boot):
    session = FakeSession({url("models", "org/parent"): FakeResp(200, body("org/parent"))})
    state_store.enqueue_lineage("models", "org/parent", 1)

    with pytest.raises(DeliveryError):
        lineage.expand_lineage(session, FailingProducer(), budget=5)

    assert state_store.lineage_status("models", "org/parent") == "pending"
    assert not state_store.is_known("models", "org/parent")


def test_depth_cap_stops_queueing_ancestors(env, boot, monkeypatch):
    monkeypatch.setattr(lineage, "LINEAGE_MAX_HOPS", 1)
    session = FakeSession({
        url("models", "org/a"): FakeResp(200, body("org/a", tags=["base_model:org/b"])),
    })
    state_store.enqueue_lineage("models", "org/a", 1)

    lineage.expand_lineage(session, RecordingProducer(), budget=5)

    assert state_store.lineage_status("models", "org/b") is None


def test_dataset_parent_is_fetched_from_datasets_endpoint(env, boot):
    session = FakeSession({url("datasets", "org/data"): FakeResp(200, body("org/data"))})
    state_store.enqueue_lineage("datasets", "org/data", 1)
    producer = RecordingProducer()

    lineage.expand_lineage(session, producer, budget=5)

    assert producer.topics == [HF_DATASETS_TOPIC]
    assert state_store.lineage_status("datasets", "org/data") == "ok"


def test_expand_without_producer_raises(env):
    with pytest.raises(ValueError, match="Kafka producer"):
        lineage.expand_lineage(FakeSession({}), None, budget=5)