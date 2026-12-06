# File: ingestion/kafka_producer.py
# Purpose: Kafka producer setup and a helper that publishes a batch of records, with delivery checks.
# Contents: KAFKA_BOOTSTRAP_SERVERS, FLUSH_TIMEOUT_S, topic names, DeliveryError, build_producer_config(), make_producer(), publish_records().
# Depends on: confluent_kafka (imported inside make_producer), Python standard library (json, logging, os).
# Used by: ingestion/ingest_catalog.py, ingestion/osv_client.py, ingestion/kafka_consumer.py (for the DLQ producer).

import json
import logging
import os

log = logging.getLogger(__name__)

# Broker address. Override with the KAFKA_BOOTSTRAP_SERVERS environment variable.
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")

# Seconds to wait for outstanding messages to be acknowledged after the last produce call.
FLUSH_TIMEOUT_S = 30.0

# Topic for Hugging Face model change events.
HF_MODELS_TOPIC = "hf.models.changes"

# Topic for Hugging Face dataset change events.
HF_DATASETS_TOPIC = "hf.datasets.changes"

# Topic for OSV PyPI advisory change events.
OSV_TOPIC = "osv.pypi.changes"


class DeliveryError(RuntimeError):
    """Raised when the broker does not acknowledge one or more messages."""


def build_producer_config(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS):
    """Return the Kafka producer configuration.

    Idempotence and acks=all mean the broker stores each message at most once,
    and only after all in-sync replicas have it.

    Args:
        bootstrap_servers: Comma-separated broker addresses.

    Returns:
        A dict of confluent_kafka producer settings.
    """
    return {
        "bootstrap.servers": bootstrap_servers,
        "enable.idempotence": True,
        "acks": "all",
    }


def make_producer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS):
    """Create a Kafka producer.

    Args:
        bootstrap_servers: Comma-separated broker addresses.

    Returns:
        A confluent_kafka.Producer.
    """
    # Imported here so modules that only need publish_records do not require the client.
    from confluent_kafka import Producer

    return Producer(build_producer_config(bootstrap_servers))


def publish_records(producer, topic, records, key_field, flush_timeout=FLUSH_TIMEOUT_S):
    """Send one JSON message per record, keyed by the record's key_field value.

    Waits for delivery of all messages before returning. Raises if any message failed.

    Args:
        producer: Producer from make_producer().
        topic: Topic name.
        records: Iterable of dicts. Each one becomes one message.
        key_field: Name of the field used as the message key. Keeps events for one entity in order.
        flush_timeout: Seconds to wait for acknowledgements.

    Returns:
        The number of records published.

    Raises:
        DeliveryError: If the broker reports a delivery failure, or messages remain
            undelivered after the flush timeout.
    """
    failures = []

    def on_delivery(err, _msg):
        """Record a failed delivery. Called by the producer when the broker responds."""
        if err is not None:
            failures.append(str(err))

    records = list(records)

    for record in records:
        key = str(record[key_field]).encode("utf-8")
        value = json.dumps(record).encode("utf-8")
        while True:
            try:
                producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
                break
            except BufferError:
                # The local send queue is full. Process pending callbacks, then retry this message.
                producer.poll(0.1)

    undelivered = producer.flush(flush_timeout)

    if failures:
        raise DeliveryError(f"{len(failures)} messages failed on {topic}: {failures[0]}")
    if undelivered:
        raise DeliveryError(f"{undelivered} message(s) still undelivered on {topic} after flush")

    log.info("published", extra={"topic": topic, "records": len(records)})
    return len(records)