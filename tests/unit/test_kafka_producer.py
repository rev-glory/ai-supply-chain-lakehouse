import sys
import types

import pytest

from ingestion import kafka_producer as kp


class FakeProducer:
    def __init__(self, error=None, undelivered=0, buffer_errors=0):
        self.sent = []  # (topic, key, value) tuples
        self.flush_calls = []
        self._pending = []
        self._error = error
        self._undelivered = undelivered
        self._buffer_errors = buffer_errors
        self.poll_calls = 0

    def produce(self, topic, key=None, value=None, on_delivery=None):
        if self._buffer_errors:
            self._buffer_errors -= 1
            raise BufferError("queue full")
        self.sent.append((topic, key, value))
        self._pending.append(on_delivery)

    def poll(self, timeout=0):
        self.poll_calls += 1
        return 0

    def flush(self, timeout=None):
        self.flush_calls.append(timeout)
        for callback in self._pending:
            callback(self._error, None)
        self._pending = []
        return self._undelivered


def test_one_message_per_record_keyed_by_id():
    records = [{"id": "org/a", "downloads": 1}, {"id": "org/b", "downloads": 2}]
    producer = FakeProducer()

    count = kp.publish_records(producer, kp.HF_MODELS_TOPIC, records, key_field="id")

    assert count == 2
    assert [topic for topic, _, _ in producer.sent] == [kp.HF_MODELS_TOPIC] * 2
    assert [key for _, key, _ in producer.sent] == [b"org/a", b"org/b"]


def test_message_value_is_json_of_record():
    record = {"id": "org/a", "downloads": 7}
    producer = FakeProducer()

    kp.publish_records(producer, kp.HF_MODELS_TOPIC, [record], key_field="id")

    _, _, value = producer.sent[0]
    assert kp.json.loads(value.decode("utf-8")) == record


def test_osv_uses_advisory_id_as_key():
    records = [{"advisory_id": "OSV-1", "modified": "2026-11-10T09:00:00+00:00"}]
    producer = FakeProducer()

    kp.publish_records(producer, kp.OSV_TOPIC, records, key_field="advisory_id")

    assert producer.sent[0][0] == kp.OSV_TOPIC
    assert producer.sent[0][1] == b"OSV-1"


def test_producer_config_enables_idempotence_and_acks_all():
    config = kp.build_producer_config("broker:9092")

    assert config["bootstrap.servers"] == "broker:9092"
    assert config["enable.idempotence"] is True
    assert config["acks"] == "all"


def test_make_producer_passes_config_to_client(monkeypatch):
    captured = {}

    class FakeClient:
        def __init__(self, config):
            captured["config"] = config

    fake_module = types.SimpleNamespace(Producer=FakeClient)
    monkeypatch.setitem(sys.modules, "confluent_kafka", fake_module)

    kp.make_producer("broker:9092")

    assert captured["config"]["enable.idempotence"] is True
    assert captured["config"]["acks"] == "all"
    assert captured["config"]["bootstrap.servers"] == "broker:9092"


def test_delivery_error_raises():
    producer = FakeProducer(error="broker unavailable")

    with pytest.raises(kp.DeliveryError, match="broker unavailable"):
        kp.publish_records(producer, kp.HF_MODELS_TOPIC, [{"id": "org/a"}], key_field="id")


def test_undelivered_after_flush_raises():
    producer = FakeProducer(undelivered=3)

    with pytest.raises(kp.DeliveryError, match="3 message"):
        kp.publish_records(producer, kp.HF_MODELS_TOPIC, [{"id": "org/a"}], key_field="id")


def test_flush_is_called_with_timeout_before_return():
    producer = FakeProducer()

    kp.publish_records(producer, kp.HF_MODELS_TOPIC, [{"id": "org/a"}], key_field="id")

    assert producer.flush_calls == [kp.FLUSH_TIMEOUT_S]


def test_empty_records_flush_and_return_zero():
    producer = FakeProducer()

    count = kp.publish_records(producer, kp.HF_MODELS_TOPIC, [], key_field="id")

    assert count == 0
    assert producer.sent == []
    assert len(producer.flush_calls) == 1


def test_buffer_error_is_retried_without_dropping_message():
    producer = FakeProducer(buffer_errors=2)

    count = kp.publish_records(producer, kp.HF_MODELS_TOPIC, [{"id": "org/a"}], key_field="id")

    assert count == 1
    assert len(producer.sent) == 1
    assert producer.poll_calls == 2

# --------------------------------------------------------------
# Smoke tests
# --------------------------------------------------------------

## python -c "from ingestion.kafka_producer import make_producer, publish_records, HF_MODELS_TOPIC; p = make_producer(); print(publish_records(p, HF_MODELS_TOPIC, [{'id': 'smoke/test', 'downloads': 1}], key_field='id'))"
## Expected output is 1, with no traceback.

## docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic hf.models.changes --from-beginning --property print.key=true --timeout-ms 5000
## Output:  smoke/test as the key, followed by the JSON record.
