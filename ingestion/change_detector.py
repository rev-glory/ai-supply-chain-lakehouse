# File: ingestion/change_detector.py
# Purpose: Decides which fetched records are new or changed, by comparing payload hashes with the latest stored version.
# Contents: split_changed(), entity_key().
# Depends on: storage.delta_store (latest_hashes).
# Used by: ingestion/bronze_writer.py and ingestion/ingest_catalog.py.

from storage.delta_store import latest_hashes


def split_changed(table_name, key_col, rows):
    """Split rows into those whose payload hash differs from the stored hash, and those that match.

    Args:
        table_name: Bronze table path, for example "bronze/hf_models".
        key_col: Key column name in the table.
        rows: List of dicts with key_col and _payload_sha256.

    Returns:
        A tuple (changed, unchanged). Each is a list of the original dicts.
        Duplicate keys within one batch are kept only once, with the last occurrence.
    """
    stored = latest_hashes(table_name, key_col)

    # Keep the last occurrence of each key within this batch.
    by_key = {}
    for row in rows:
        by_key[row[key_col]] = row

    changed, unchanged = [], []
    for key, row in by_key.items():
        if stored.get(key) == row["_payload_sha256"]:
            unchanged.append(row)
        else:
            changed.append(row)
    return changed, unchanged