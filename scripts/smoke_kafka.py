from confluent_kafka import Producer, Consumer
import time, uuid

topic = "smoke.test"
marker = uuid.uuid4().hex

p = Producer({"bootstrap.servers": "127.0.0.1:9092", "enable.idempotence": True, "acks": "all"})
p.produce(topic, value=marker.encode())
print("flush undelivered:", p.flush(15))

c = Consumer({"bootstrap.servers": "127.0.0.1:9092", "group.id": f"smoke-{marker}",
              "auto.offset.reset": "earliest", "enable.auto.commit": False})
c.subscribe([topic])
found, deadline = False, time.time() + 30
while time.time() < deadline and not found:
    msg = c.poll(1.0)
    if msg and not msg.error() and msg.value() == marker.encode():
        found = True
c.close()
print("round trip ok:", found)