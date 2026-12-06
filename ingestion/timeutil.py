# File: ingestion/timeutil.py
# Purpose: Timestamp parsing helper for ingestion.
# Contents: parse_ts().
# Depends on: Python standard library (datetime).
# Used by: ingestion/ingest_catalog.py, ingestion/osv_client.py, ingestion/state_store.py (indirectly, through callers).

from datetime import datetime


def parse_ts(s):
    """Parse an ISO 8601 timestamp string into a datetime.

    Args:
        s: Timestamp text, for example "2026-01-15T10:30:00+00:00".

    Returns:
        A datetime. It is timezone-aware only if the text includes an offset.

    Raises:
        ValueError: If the text is not a valid ISO 8601 timestamp.
    """
    return datetime.fromisoformat(s)
    # Python 3.11+ accepts a trailing "Z" directly. The commented line below is for older versions:
    # return datetime.fromisoformat(s.replace("Z", "+00:00"))