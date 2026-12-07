# File: tests/unit/test_kafka_producer.py
# Purpose: Unit tests for the Kafka producer helper: message keys and values, producer configuration, delivery and flush failures, and buffer-full retries.
# Contents: FakeProducer test double, nine test functions, and two comment blocks with manual smoke-test commands.
# Depends on: pytest, ingestion.kafka_producer. The client library is replaced with a fake. No broker needed.
# Used by: make test-unit (python -m pytest tests/unit -q). The smoke commands at the bottom are run by hand, not by pytest.

import sys
import types

import pytest

from ingestion import kafka_producer as kp


class FakeProducer:
    """Stands in for confluent_kafka.Producer. Records messages and fires delivery callbacks on flush."""

    def __init__(self, error=None, undelivered=0, buffer_errors=0):
        """Configure the fake's behavior.

        Args:
            error: Error passed to every delivery callback, or None for success.
            undelivered: Count returned by flush(), as if messages were still in the queue.
            buffer_errors: Number of produce() calls that raise BufferError before one succeeds.
        """
        self.sent = []  # (topic, key, value) tuples
        self.flush_calls = []
        self._pending = []
        self._error = error
        self._undelivered = undelivered
        self._buffer_errors = buffer_errors
        self.poll_calls = 0

    def produce(self, topic, key=None, value=None, on_delivery=None):
        """Record a message, or raise BufferError while buffer_errors is still above zero."""
        if self._buffer_errors:
            self._buffer_errors -= 1
            raise BufferError("queue full")
        self.sent.append((topic, key, value))
        self._pending.append(on_delivery)

    def poll(self, timeout=0):
        """Count the call. Returns 0, meaning no events were served."""
        self.poll_calls += 1
        return 0

    def flush(self, timeout=None):
        """Fire every pending delivery callback with the configured error, then return the undelivered count."""
        self.flush_calls.append(timeout)
        for callback in self._pending:
            callback(self._error, None)
        self._pending = []
        return self._undelivered


def test_one_message_per_record_keyed_by_id():
    """Each record becomes one message, and its key is the encoded id field."""
    records = [{"id": "org/a", "downloads": 1}, {"id": "org/b", "downloads": 2}]
    producer = FakeProducer()

    count = kp.publish_records(producer, kp.HF_MODELS_TOPIC, records, key_field="id")

    assert count == 2
    assert [topic for topic, _, _ in producer.sent] == [kp.HF_MODELS_TOPIC] * 2
    assert [key for _, key, _ in producer.sent] == [b"org/a", b"org/b"]


def test_message_value_is_json_of_record():
    """The message value decodes back to the original record."""
    record = {"id": "org/a", "downloads": 7}
    producer = FakeProducer()

    kp.publish_records(producer, kp.HF_MODELS_TOPIC, [record], key_field="id")

    _, _, value = producer.sent[0]
    assert kp.json.loads(value.decode("utf-8")) == record


def test_osv_uses_advisory_id_as_key():
    """OSV messages go to the OSV topic, keyed by advisory_id."""
    records = [{"advisory_id": "OSV-1", "modified": "2026-11-10T09:00:00+00:00"}]
    producer = FakeProducer()

    kp.publish_records(producer, kp.OSV_TOPIC, records, key_field="advisory_id")

    assert producer.sent[0][0] == kp.OSV_TOPIC
    assert producer.sent[0][1] == b"OSV-1"


def test_producer_config_enables_idempotence_and_acks_all():
    """The producer config has the bootstrap address, idempotence on, and acks set to all."""
    config = kp.build_producer_config("broker:9092")

    assert config["bootstrap.servers"] == "broker:9092"
    assert config["enable.idempotence"] is True
    assert config["acks"] == "all"


def test_make_producer_passes_config_to_client(monkeypatch):
    """make_producer builds the client with the same settings as build_producer_config."""
    captured = {}

    class FakeClient:
        """Records the config it was created with."""

        def __init__(self, config):
            """Store the config for the assertions below."""
            captured["config"] = config

    fake_module = types.SimpleNamespace(Producer=FakeClient)
    monkeypatch.setitem(sys.modules, "confluent_kafka", fake_module)

    kp.make_producer("broker:9092")

    assert captured["config"]["enable.idempotence"] is True
    assert captured["config"]["acks"] == "all"
    assert captured["config"]["bootstrap.servers"] == "broker:9092"


def test_delivery_error_raises():
    """A delivery failure reported by the broker raises DeliveryError with the broker's message."""
    producer = FakeProducer(error="broker unavailable")

    with pytest.raises(kp.DeliveryError, match="broker unavailable"):
        kp.publish_records(producer, kp.HF_MODELS_TOPIC, [{"id": "org/a"}], key_field="id")


def test_undelivered_after_flush_raises():
    """Messages still undelivered after flush raise DeliveryError with the count."""
    producer = FakeProducer(undelivered=3)

    with pytest.raises(kp.DeliveryError, match="3 message"):
        kp.publish_records(producer, kp.HF_MODELS_TOPIC, [{"id": "org/a"}], key_field="id")


def test_flush_is_called_with_timeout_before_return():
    """flush() is called once, with the configured timeout."""
    producer = FakeProducer()

    kp.publish_records(producer, kp.HF_MODELS_TOPIC, [{"id": "org/a"}], key_field="id")

    assert producer.flush_calls == [kp.FLUSH_TIMEOUT_S]


def test_empty_records_flush_and_return_zero():
    """With no records, nothing is sent, flush still runs, and the count is zero."""
    producer = FakeProducer()

    count = kp.publish_records(producer, kp.HF_MODELS_TOPIC, [], key_field="id")

    assert count == 0
    assert producer.sent == []
    assert len(producer.flush_calls) == 1


def test_buffer_error_is_retried_without_dropping_message():
    """A full local queue is handled by polling and retrying, so the message is still sent once."""
    producer = FakeProducer(buffer_errors=2)

    count = kp.publish_records(producer, kp.HF_MODELS_TOPIC, [{"id": "org/a"}], key_field="id")

    assert count == 1
    assert len(producer.sent) == 1
    assert producer.poll_calls == 2


# --------------------------------------------------------------
# Manual smoke tests. Run by hand against a live broker. pytest does not run these.
# --------------------------------------------------------------

# Publish one test record through the real producer. Expected output: 1, with no traceback.
# python -c "from ingestion.kafka_producer import make_producer, publish_records, HF_MODELS_TOPIC; p = make_producer(); print(publish_records(p, HF_MODELS_TOPIC, [{'id': 'smoke/test', 'downloads': 1}], key_field='id'))"

# Read the topic back from the Kafka container. Expected output: smoke/test as the key, then the JSON record.
# docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic hf.models.changes --from-beginning --property print.key=true --timeout-ms 5000