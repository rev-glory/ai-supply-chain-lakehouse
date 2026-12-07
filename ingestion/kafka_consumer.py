# File: ingestion/kafka_consumer.py
# Purpose: Reads change events from Kafka, validates them, writes valid events to local JSONL files, and routes invalid messages to the dead-letter topic.
# Contents: DLQ_TOPIC, CONSUMED_ROOT, REQUIRED_FIELDS, validate(), write_buffers(), consume(), main().
# Depends on: confluent_kafka, config.logging_setup, ingestion.kafka_producer (topic names, bootstrap servers, make_producer).
# Used by: The Makefile targets consume and consume-replay, and run directly with python -m ingestion.kafka_consumer.

import argparse
import json
import logging
import os
import time
from collections import Counter

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, KafkaException

from config.logging_setup import configure
from ingestion.kafka_producer import (
    HF_DATASETS_TOPIC,
    HF_MODELS_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
    OSV_TOPIC,
    make_producer,
)

log = logging.getLogger(__name__)

# Topic that receives messages this consumer cannot use.
DLQ_TOPIC = "pipeline.dlq"

# Folder for valid events, one JSONL file per topic.
CONSUMED_ROOT = os.environ.get("CONSUMED_ROOT", "data/consumed")

# Topics read when no --topics argument is given.
DEFAULT_TOPICS = [HF_MODELS_TOPIC, HF_DATASETS_TOPIC, OSV_TOPIC]

# Fields every event must contain, per topic. OSV uses advisory_id and modified instead of id and last_modified.
REQUIRED_FIELDS = {
    HF_MODELS_TOPIC: ("id", "last_modified", "run_id"),
    HF_DATASETS_TOPIC: ("id", "last_modified", "run_id"),
    OSV_TOPIC: ("advisory_id", "modified", "run_id"),
}

# Longest payload copied into a DLQ message. Longer payloads are cut and flagged as truncated.
MAX_DLQ_PAYLOAD_CHARS = 100_000

# If no partition is assigned within this many seconds of start, the consumer gives up.
STARTUP_GRACE_S = 120.0

# Local file used when the DLQ producer cannot accept a message.
DLQ_FALLBACK_PATH = os.path.join(CONSUMED_ROOT, "dlq_fallback.jsonl")


def validate(topic, event):
    """Check that an event has the required fields and a supported schema version.

    Args:
        topic: Topic the event came from. Selects the required fields.
        event: Parsed event dict.

    Returns:
        None if the event is valid, otherwise a short reason string.
    """
    missing = [f for f in REQUIRED_FIELDS[topic] if f not in event]
    if missing:
        return f"missing fields: {missing}"
    # Events without schema_version are treated as version 1 (OSV events do not set it yet).
    version = event.get("schema_version", 1)
    if version != 1:
        return f"unsupported schema_version: {version}"
    return None


def write_buffers(buffers):
    """Append buffered events to their topic files, then clear the buffers.

    Args:
        buffers: Dict mapping topic name to a list of event dicts. Lists are emptied in place.
    """
    for topic, events in buffers.items():
        if not events:
            continue
        path = os.path.join(CONSUMED_ROOT, f"{topic}.jsonl")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            f.writelines(json.dumps(event) + "\n" for event in events)
        events.clear()


def consume(topics, group_id, from_beginning=False, max_messages=None,
            idle_timeout_s=10.0, batch_size=500):
    """Read events from Kafka until the stop condition is met.

    Valid events are buffered and written to CONSUMED_ROOT in batches. Invalid messages are
    sent to pipeline.dlq with the reason and the original payload. Offsets are committed after
    each batch is written and flushed, so a crash replays at most one batch.

    Stop conditions (first one reached):
        - max_messages valid or DLQ'd messages have been handled.
        - With from_beginning, every assigned partition has reached its end.
        - No messages for idle_timeout_s seconds.
        - No partition assigned within STARTUP_GRACE_S seconds.

    Args:
        topics: List of topic names to subscribe to.
        group_id: Kafka consumer group. A fixed group resumes from its last commit.
        from_beginning: Start from the earliest offset. Applies only if the group has no commits.
        max_messages: Stop after this many messages, or None for no limit.
        idle_timeout_s: Seconds without messages before stopping.
        batch_size: Number of messages between commits.

    Returns:
        A Counter with keys "ok", "dlq", and "dlq_fallback".

    Raises:
        RuntimeError: On a Kafka error other than end-of-partition.
    """
    os.makedirs(CONSUMED_ROOT, exist_ok=True)

    started = time.monotonic()
    state = {"assigned": set(), "last_activity": started}

    def on_error(err):
        """Log errors reported by the Kafka client in the background."""
        log.error("kafka error", extra={"error": str(err)})

    def on_assign(c, partitions):
        """Called by the client when partitions are assigned. Sets the start offset if requested."""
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
        # Offsets are committed by this code after each batch, not automatically.
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest" if from_beginning else "latest",
        # Emit an event when a partition is fully read, so replay can detect the end.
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
                    # Replay is complete once every assigned partition has been read to its end.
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
                    # The DLQ could not accept the message. Keep it on local disk instead of losing it.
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

        # Write and commit whatever is left after the loop ends.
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
    """Command-line entry point. Parses options and runs consume().

    Flags:
        --group: Consumer group name. Default lakehouse-consumers.
        --topics: Topics to read. Default is all change topics.
        --from-beginning: Start from the earliest offset (only for a group with no commits).
        --max-messages: Stop after this many messages.
        --idle-timeout: Stop after this many seconds with no messages. Default 10.
    """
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