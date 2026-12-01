import json
import logging
import os

log = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
FLUSH_TIMEOUT_S = 30.0

HF_MODELS_TOPIC = "hf.models.changes"
HF_DATASETS_TOPIC = "hf.datasets.changes"
OSV_TOPIC = "osv.pypi.changes"

class DeliveryError(RuntimeError):
    """Raised when the broker does not acknowledge one or more messages."""

def build_producer_config(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS):
    return {
        'bootstrap.servers' : bootstrap_servers,
        'enable.idempotence' : True,
        'acks' : "all"
    }

def make_producer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS):
    # Imported here so modules that only need publish_records do not require the client.
    from confluent_kafka import Producer

    return Producer(build_producer_config(bootstrap_servers))

def publish_records(producer, topic, records, key_field, flush_timeout=FLUSH_TIMEOUT_S):
    """Send one JSON message per record, keyed by records[key_field].

    Returns the number of records published. Raises DeliveryError if any
    message is not acknowledged by the broker.
    """
    failures = []

    def on_delivery(err, _msg):
        if err is not None:
            failures.append(str(err))

    for record in records:
        key = str(record[key_field]).encode("utf-8")
        value = json.dumps(record).encode("utf-8")
        while True:
            try:
                producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
                break
            except BufferError:
                # Local queue is full: drain delivery callbacks, then retry this message.
                producer.poll(0.1)

    undelivered = producer.flush(flush_timeout)

    if failures:
        raise DeliveryError(f"{len(failures)} messages failed on {topic} : {failures[0]} ")
    if undelivered:
        raise DeliveryError(f"{undelivered} message(s) still undelivered on {topic} after flush")

    log.info("published" , extra={"topic" : topic , "records" : len(records)})
    return len(records)