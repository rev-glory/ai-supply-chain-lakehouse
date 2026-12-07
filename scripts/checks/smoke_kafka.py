# File: scripts/checks/smoke_kafka.py
# Purpose: Confirms Kafka works end to end by producing one unique message to a test topic and reading it back.
# Contents: Module-level script with a fixed test topic, a unique marker value, a producer, a consumer, and a 30-second wait loop.
# Depends on: confluent_kafka (Producer, Consumer), the broker at 127.0.0.1:9092, and the Python standard library (time, uuid).
# Used by: Run by hand when checking that the Kafka container works: python -m scripts.checks.smoke_kafka

"""
Smoke test for Kafka: produce one unique message, then read it back.

Uses its own topic (smoke.test) and a new consumer group on every run, so it does
not affect the pipeline topics or their consumer offsets.
"""

import time
import uuid

from confluent_kafka import Consumer, Producer

# Test topic. Not one of the pipeline topics.
topic = "smoke.test"

# Unique value for this run, so a message left over from an earlier run is not mistaken for this one.
marker = uuid.uuid4().hex

# Produce one message, with the same idempotent settings as the pipeline producer.
p = Producer({"bootstrap.servers": "127.0.0.1:9092", "enable.idempotence": True, "acks": "all"})
p.produce(topic, value=marker.encode())
print("flush undelivered:", p.flush(15))

# New consumer group each run, starting from the earliest offset, so it can see the message.
c = Consumer({"bootstrap.servers": "127.0.0.1:9092", "group.id": f"smoke-{marker}",
              "auto.offset.reset": "earliest", "enable.auto.commit": False})
c.subscribe([topic])

# Poll for up to 30 seconds, looking for this run's marker.
found, deadline = False, time.time() + 30
while time.time() < deadline and not found:
    msg = c.poll(1.0)
    if msg and not msg.error() and msg.value() == marker.encode():
        found = True
c.close()
print("round trip ok:", found)