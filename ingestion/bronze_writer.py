# File: ingestion/bronze_writer.py
# Purpose: Builds Arrow tables with the required Bronze columns per table and appends changed rows to Bronze Delta.
# Contents: META_FIELDS, SCHEMAS, to_arrow(), write_entity_rows(), write_repo_file_rows(), write_osv_rows().
# Depends on: pyarrow, storage.delta_store (append_rows), ingestion.change_detector (split_changed).
# Used by: ingestion/ingest_catalog.py, ingestion/osv_client.py.

import pyarrow as pa

from ingestion.change_detector import split_changed
from storage.delta_store import append_rows

# Required on every Bronze table (v4 section 5.4).
META_FIELDS = [
    ("_ingested_at_utc", pa.string()),
    ("_source_url", pa.string()),
    ("_run_id", pa.string()),
    ("_source", pa.string()),
    ("_payload", pa.string()),
    ("_payload_sha256", pa.string()),
    ("ingestion_date", pa.string()),
]

# Entity tables (models and datasets): one row per entity.
ENTITY_SCHEMA = pa.schema([("entity_id", pa.string())] + META_FIELDS)

# Repo file table: one row per (repo, file), for models and datasets.
REPO_FILE_SCHEMA = pa.schema(
    [("entity_id", pa.string()), ("entity_type", pa.string()), ("repo_id", pa.string()),
     ("filename", pa.string()), ("repo_type", pa.string()), ("status", pa.string()),
     ("http_code", pa.int64())]
    + META_FIELDS
)

# OSV advisory table: one row per advisory version.
OSV_SCHEMA = pa.schema(
    [("entity_id", pa.string()), ("advisory_id", pa.string()), ("modified", pa.string())]
    + META_FIELDS
)

TABLE_KEYS = {
    "hf_models": "entity_id",
    "hf_datasets": "entity_id",
    "hf_repo_files": None,   # keyed on (repo_id, filename, entity_type) below
    "osv_pypi_advisories": "advisory_id",
}


def to_arrow(rows, schema):
    """Convert row dicts into a pyarrow.Table with the given schema.

    Args:
        rows: List of dicts. Missing keys become nulls.
        schema: pyarrow.Schema to build the table with.

    Returns:
        A pyarrow.Table.
    """
    columns = {name: [r.get(name) for r in rows] for name in schema.names}
    return pa.table(columns, schema=schema)


def write_entity_rows(table_name, rows):
    """Write changed entity rows (models or datasets), after change detection.

    Args:
        table_name: Bronze table path, for example "hf_models".
        rows: Row dicts with entity_id, _payload, _payload_sha256, metadata, and ingestion_date.

    Returns:
        A tuple (written, skipped).
    """
    changed, unchanged = split_changed(table_name, "entity_id", rows)
    written = append_rows(table_name, to_arrow(changed, ENTITY_SCHEMA), ["ingestion_date"])
    return written, len(unchanged)


def write_repo_file_rows(table_name, rows):
    """Write repo file rows. Change detection uses a composite key.

    Args:
        table_name: "hf_repo_files".
        rows: Row dicts with repo_id, filename, entity_type, _payload_sha256, metadata.
            _payload_sha256 may be None for a failed fetch; such rows are always written,
            so the failure is visible in Bronze.

    Returns:
        A tuple (written, skipped).
    """
    # Composite key: entity_type, repo_id, filename. Stored as one string for the hash lookup.
    for r in rows:
        r["entity_id"] = f"{r['entity_type']}|{r['repo_id']}|{r['filename']}"
    failed = [r for r in rows if r.get("_payload_sha256") is None]
    ok = [r for r in rows if r.get("_payload_sha256") is not None]

    changed, unchanged = split_changed(table_name, "entity_id", ok)
    selected = changed + failed
    written = append_rows(table_name, to_arrow(selected, REPO_FILE_SCHEMA), ["ingestion_date"])
    return written, len(unchanged)


def write_osv_rows(table_name, rows):
    """Write OSV advisory rows. Change detection is keyed on advisory_id.

    Args:
        table_name: "osv_pypi_advisories".
        rows: Row dicts with advisory_id, modified, _payload, _payload_sha256, metadata.

    Returns:
        A tuple (written, skipped).
    """
    for r in rows:
        r["entity_id"] = r["advisory_id"]
    changed, unchanged = split_changed(table_name, "entity_id", rows)
    written = append_rows(table_name, to_arrow(changed, OSV_SCHEMA), ["ingestion_date"])
    return written, len(unchanged)