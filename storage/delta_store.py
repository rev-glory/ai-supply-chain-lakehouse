# File: storage/delta_store.py
# Purpose: Bronze Delta tables on SeaweedFS, written with the deltalake (delta-rs) library.
# Contents: storage_options(), table_uri(), open_table(), ensure_table(), append_rows(), latest_hashes().
# Depends on: deltalake, pyarrow, config.settings, environment S3_* variables.
# Used by: ingestion/bronze_writer.py, ingestion/change_detector.py, scripts/convert_bronze_jsonl.py.

import os

from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

from config.settings import BRONZE_DELTA_ROOT, DELTA_RETENTION_DAYS

from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env")


def storage_options():
    """Return delta-rs S3 options for the local SeaweedFS endpoint.

    Returns:
        A dict of storage options. Credentials come from the environment (.env).

    Raises:
        RuntimeError: If S3 credentials are not set.
    """
    access_key = os.environ.get("S3_ACCESS_KEY")
    secret_key = os.environ.get("S3_SECRET_KEY")
    if not access_key or not secret_key:
        raise RuntimeError("S3_ACCESS_KEY and S3_SECRET_KEY must be set (see .env.example)")
    return {
        "AWS_ACCESS_KEY_ID": access_key,
        "AWS_SECRET_ACCESS_KEY": secret_key,
        "AWS_ENDPOINT_URL": os.environ.get("S3_ENDPOINT_URL", "http://127.0.0.1:8333"),
        "AWS_REGION": os.environ.get("S3_REGION", "us-east-1"),
        # SeaweedFS is served over plain HTTP locally, and does not support conditional PUT.
        "AWS_ALLOW_HTTP": "true",
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }


def table_uri(name):
    """Return the Delta URI for a Bronze table, for example bronze/hf_models.

    Args:
        name: Table path relative to the Bronze root.
    """
    return f"{BRONZE_DELTA_ROOT.rstrip('/')}/{name}"


def open_table(name):
    """Open an existing Bronze table, or return None if no table exists at that path.

    Only a missing table returns None. Connection, auth, and other errors are raised,
    so a real failure cannot make a run look like a first run.

    Args:
        name: Table path relative to the Bronze root.

    Returns:
        A deltalake.DeltaTable, or None.
    """
    uri = table_uri(name)
    try:
        return DeltaTable(uri, storage_options=storage_options())
    except TableNotFoundError:
        return None

def append_rows(name, table, partition_cols):
    """Append an Arrow table to a Bronze Delta table, creating it if needed.

    Enables Change Data Feed on creation. Appends never overwrite.

    Args:
        name: Table path relative to the Bronze root.
        table: pyarrow.Table to append. Must include the required Bronze columns.
        partition_cols: Partition column names, for example ["ingestion_date"].

    Returns:
        The number of rows appended.
    """
    if table.num_rows == 0:
        return 0
    write_deltalake(
        table_uri(name),
        table,
        mode="append",
        partition_by=partition_cols,
        storage_options=storage_options(),
        configuration={
            "delta.enableChangeDataFeed": "true",
            "delta.deletedFileRetentionDuration": f"interval {DELTA_RETENTION_DAYS} days",
            "delta.logRetentionDuration": f"interval {DELTA_RETENTION_DAYS} days",
        },
    )
    return table.num_rows


def latest_hashes(name, key_col, hash_col="_payload_sha256"):
    """Return the most recent stored hash for each key in a Bronze table.

    Used by change detection. Reads only two columns, so it stays cheap as the table grows.

    Args:
        name: Table path relative to the Bronze root.
        key_col: Column holding the entity ID, for example "entity_id".
        hash_col: Column holding the payload hash.

    Returns:
        A dict mapping key to the hash of its latest row. Empty if the table does not exist.
    """
    dt = open_table(name)
    if dt is None:
        return {}
    df = dt.to_pyarrow_table(columns=[key_col, hash_col, "_ingested_at_utc"]).to_pylist()
    latest = {}
    for row in sorted(df, key=lambda r: r["_ingested_at_utc"]):
        latest[row[key_col]] = row[hash_col]
    return latest