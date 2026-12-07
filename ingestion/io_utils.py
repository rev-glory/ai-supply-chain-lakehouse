# File: ingestion/io_utils.py
# Purpose: Shared file-writing helper for the ingestion layer.
# Contents: write_jsonl_gz().
# Depends on: Python standard library (gzip, json, os).
# Used by: ingestion/ingest_catalog.py and ingestion/osv_client.py.

import gzip
import json
import os


def write_jsonl_gz(path, rows):
    """Write rows as gzip-compressed JSON Lines, creating parent directories.

    Args:
        path: Output file path. The file ends in .jsonl.gz by convention.
        rows: Iterable of JSON-serializable dicts. One line is written per row.
    """
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as file:
        for row in rows:
            file.write(json.dumps(row) + "\n")