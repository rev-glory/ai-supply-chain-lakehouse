# File: ingestion/rejects.py
# Purpose: Routes parse and schema failures from Bronze ingestion to pipeline.dlq (Kafka) and bronze.rejects (Delta).
# Contents: REJECTS_TABLE, route_rejects().
# Depends on: pyarrow, storage.delta_store, ingestion.kafka_producer (publish_records).
# Used by: ingestion/ingest_catalog.py.

from datetime import UTC, datetime

import pyarrow as pa

from ingestion.kafka_producer import publish_records
from storage.delta_store import append_rows

REJECTS_TABLE = "rejects"
DLQ_TOPIC = "pipeline.dlq"

REJECT_SCHEMA = pa.schema([
    ("source_table", pa.string()),
    ("source_key", pa.string()),
    ("stage", pa.string()),
    ("reason", pa.string()),
    ("detail", pa.string()),
    ("_payload", pa.string()),
    ("_run_id", pa.string()),
    ("_ingested_at_utc", pa.string()),
    ("ingestion_date", pa.string()),
])


def route_rejects(producer, run_id, rejects):
    """Write rejects to bronze.rejects and publish them to pipeline.dlq.

    Delta is written first. A Kafka failure after that leaves the Delta rows in place, which is
    the durable record. The DLQ message is a live signal and can be republished.

    Args:
        producer: Kafka producer, or None to skip the DLQ publish.
        run_id: Run identifier.
        rejects: List of dicts with source_table, source_key, stage, reason, detail, and _payload.

    Returns:
        The number of rejects written.
    """
    if not rejects:
        return 0
    now = datetime.now(UTC)
    rows = [
        {
            **r,
            "_run_id": run_id,
            "_ingested_at_utc": now.isoformat(),
            "ingestion_date": now.strftime("%Y-%m-%d"),
        }
        for r in rejects
    ]
    table = pa.table({name: [r.get(name) for r in rows] for name in REJECT_SCHEMA.names},
                     schema=REJECT_SCHEMA)
    append_rows(REJECTS_TABLE, table, ["source_table", "ingestion_date"])

    if producer is not None:
        publish_records(producer, DLQ_TOPIC, rows, key_field="source_key")
    return len(rows)