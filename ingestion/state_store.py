# File: ingestion/state_store.py
# Purpose: SQLite state store for ingestion. Keeps watermarks per source and a record of each run.
# Contents: _now(), _require_aware(), connect(), get_watermark(), set_watermark(), start_run(), finish_run().
# Depends on: config.settings (STATE_DB_PATH), Python standard library (os, sqlite3, datetime).
# Used by: ingestion/ingest_catalog.py and ingestion/osv_client.py.

import os
import sqlite3
from datetime import UTC, datetime

from config.settings import STATE_DB_PATH as DATABASE_PATH


def _now():
    """Return the current UTC time as an ISO 8601 string."""
    return datetime.now(UTC).isoformat()


def _require_aware(value):
    """Raise if a datetime has no timezone.

    Args:
        value: datetime to check.

    Raises:
        ValueError: If value has no tzinfo.
    """
    if value.tzinfo is None:
        raise ValueError("datetime must be timezone-aware")


def connect():
    """Create the state database file and its tables if they do not exist.

    Safe to call on every run. Existing tables and rows are not changed.
    """
    os.makedirs(os.path.dirname(DATABASE_PATH), exist_ok=True)
    with sqlite3.connect(DATABASE_PATH) as conn:
        # One watermark per source (for example hf_models or osv_pypi_advisories).
        conn.execute("""
            CREATE TABLE IF NOT EXISTS watermarks (
                entity          TEXT PRIMARY KEY,
                last_modified   TEXT NOT NULL,
                updated_at      TEXT NOT NULL
            )
        """)
        # One row per ingestion run, updated when the run finishes.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS runs (
                run_id      TEXT PRIMARY KEY,
                entity      TEXT NOT NULL,
                started_at  TEXT NOT NULL,
                finished_at TEXT,
                status      TEXT NOT NULL,
                rows_in     INTEGER,
                rows_out    INTEGER
            )
        """)


def get_watermark(entity):
    """Return the stored watermark for a source.

    Args:
        entity: Source name, for example "hf_models".

    Returns:
        A timezone-aware datetime, or None if no watermark is stored.
    """
    with sqlite3.connect(DATABASE_PATH) as conn:
        result = conn.execute("""
            SELECT last_modified FROM watermarks WHERE entity = ?
        """, (entity,)).fetchone()
    return datetime.fromisoformat(result[0]) if result else None


def set_watermark(entity, value):
    """Store a watermark for a source. Never moves it backwards.

    If the stored value is already at or after value, nothing is written.

    Args:
        entity: Source name.
        value: Timezone-aware datetime for the new watermark.

    Raises:
        ValueError: If value has no timezone.
    """
    _require_aware(value)
    current = get_watermark(entity)

    if current is not None and current >= value:
        return

    with sqlite3.connect(DATABASE_PATH) as conn:
        conn.execute("""
            INSERT INTO watermarks (entity, last_modified, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT(entity) DO UPDATE SET
                last_modified = excluded.last_modified,
                updated_at    = excluded.updated_at
        """, (entity, value.isoformat(), _now()))


def start_run(run_id, entity):
    """Record a new run with status "running".

    Args:
        run_id: Unique run identifier.
        entity: Source name the run belongs to.
    """
    with sqlite3.connect(DATABASE_PATH) as conn:
        conn.execute("""
            INSERT INTO runs(run_id, entity, started_at, status) VALUES (?, ?, ?, ?)
        """, (run_id, entity, _now(), "running"))


def finish_run(run_id, status, rows_in, rows_out):
    """Set the final status and row counts of a run.

    Args:
        run_id: Run identifier passed to start_run().
        status: "success" or "failed".
        rows_in: Number of input records the run handled.
        rows_out: Number of rows written to Bronze.
    """
    with sqlite3.connect(DATABASE_PATH) as conn:
        conn.execute("""
            UPDATE runs
            SET status = ?, rows_in = ?, rows_out = ?, finished_at = ?
            WHERE run_id = ?
        """, (status, rows_in, rows_out, _now(), run_id))