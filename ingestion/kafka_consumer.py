import argparse
import json
import logging
import os
import time
from collections import Counter

from confluent_kafka import Consumer, KafkaError, KafkaException, OFFSET_BEGINNING

from config.logging_setup import configure

from ingestion.kafka_producer import (
    HF_DATASETS_TOPIC,
    HF_MODELS_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
    OSV_TOPIC,
    make_producer,
)

log = logging.getLogger(__name__)

DLQ_TOPIC = "pipeline.dlq"
CONSUMED_ROOT = os.environ.get("CONSUMED_ROOT", "data/consumed")
DEFAULT_TOPICS = [HF_MODELS_TOPIC, HF_DATASETS_TOPIC, OSV_TOPIC]

REQUIRED_FIELDS = {
    HF_MODELS_TOPIC: ("id", "last_modified", "run_id"),
    HF_DATASETS_TOPIC: ("id", "last_modified", "run_id"),
    OSV_TOPIC: ("advisory_id", "modified", "run_id"),
}

MAX_DLQ_PAYLOAD_CHARS = 100_000
STARTUP_GRACE_S = 120.0 
DLQ_FALLBACK_PATH = os.path.join(CONSUMED_ROOT, "dlq_fallback.jsonl")

def validate(topic, event):
    """Return None if the event is usable, otherwise a reason string."""
    missing = [f for f in REQUIRED_FIELDS[topic] if f not in event]
    if missing:
        return f"missing fields: {missing}"
    version = event.get("schema_version", 1)  # OSV events have no version yet
    if version != 1:
        return f"unsupported schema_version: {version}"
    return None

def write_buffers(buffers):
    for topic, events in buffers.items():
        if not events:
            continue
        path = os.path.join(CONSUMED_ROOT, f"{topic}.jsonl")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            for event in events:
                f.write(json.dumps(event) + "\n")
        events.clear()


def consume(topics, group_id, from_beginning=False, max_messages=None,
            idle_timeout_s=10.0, batch_size=500):
    os.makedirs(CONSUMED_ROOT, exist_ok=True)

    started = time.monotonic()
    state = {"assigned": set(), "last_activity": started}

    def on_error(err):
        log.error("kafka error", extra={"error": str(err)})

    def on_assign(c, partitions):
        for p in partitions:
            if from_beginning:
                p.offset = OFFSET_BEGINNING
            state["assigned"].add((p.topic, p.partition))
        c.assign(partitions)
        state["last_activity"] = time.monotonic()
        log.info("assigned", extra={
            "partitions": sorted(f"{t}:{p}" for t, p in state["assigned"]),
        })

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest" if from_beginning else "latest",
        "enable.partition.eof": True,
        "error_cb": on_error,
    })
    consumer.subscribe(topics, on_assign=on_assign)

    dlq = make_producer()
    buffers = {topic: [] for topic in topics}
    counts = Counter()
    pending = 0
    eof = set()

    try:
        while max_messages is None or counts["ok"] + counts["dlq"] < max_messages:
            msg = consumer.poll(1.0)
            now = time.monotonic()

            if msg is None:
                if not state["assigned"]:
                    if now - started > STARTUP_GRACE_S:
                        log.error("no partitions assigned within grace period",
                                  extra={"grace_s": STARTUP_GRACE_S})
                        break
                    continue
                if now - state["last_activity"] > idle_timeout_s:
                    break
                continue

            state["last_activity"] = now

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    eof.add((msg.topic(), msg.partition()))
                    # Replay is complete once every assigned partition has been read to its end
                    if from_beginning and state["assigned"] and eof >= state["assigned"]:
                        break
                    continue
                raise RuntimeError(msg.error())

            topic = msg.topic()
            try:
                event = json.loads(msg.value())
                problem = validate(topic, event)
            except (ValueError, TypeError) as exc:
                event, problem = None, f"invalid json: {exc}"

            if problem:
                raw = msg.value()
                text = raw.decode("utf-8", errors="replace")
                dead = {
                    "topic": topic,
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "error": problem,
                    "payload_bytes": len(raw),
                    "payload_truncated": len(text) > MAX_DLQ_PAYLOAD_CHARS,
                    "payload": text[:MAX_DLQ_PAYLOAD_CHARS],
                }
                try:
                    dlq.produce(DLQ_TOPIC, key=msg.key(), value=json.dumps(dead).encode("utf-8"))
                except (KafkaException, BufferError) as exc:
                    with open(DLQ_FALLBACK_PATH, "a", encoding="utf-8") as f:
                        f.write(json.dumps({**dead, "dlq_error": str(exc)}) + "\n")
                    counts["dlq_fallback"] += 1
                counts["dlq"] += 1
                log.warning("message sent to dlq", extra={"topic": topic, "error": problem})
            else:
                buffers[topic].append(event)
                counts["ok"] += 1

            pending += 1
            if pending >= batch_size:
                write_buffers(buffers)
                dlq.flush(30)
                consumer.commit(asynchronous=False)
                pending = 0

        write_buffers(buffers)
        dlq.flush(30)
        if pending:
            consumer.commit(asynchronous=False)
    finally:
        consumer.close()

    log.info("consumer done", extra={
        "group": group_id,
        "partitions": len(state["assigned"]),
        "ok": counts["ok"],
        "dlq": counts["dlq"],
        "dlq_fallback": counts["dlq_fallback"],
    })
    return counts


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--group", default="lakehouse-consumers")
    parser.add_argument("--topics", nargs="+", default=DEFAULT_TOPICS)
    parser.add_argument("--from-beginning", action="store_true",
                        help="Read from the start. Only applies to a group with no committed offsets.")
    parser.add_argument("--max-messages", type=int, default=None)
    parser.add_argument("--idle-timeout", type=float, default=10.0,
                        help="Stop after this many seconds with no new messages.")
    args = parser.parse_args()

    configure()
    consume(args.topics, args.group, args.from_beginning, args.max_messages, args.idle_timeout)


if __name__ == "__main__":
    main()




