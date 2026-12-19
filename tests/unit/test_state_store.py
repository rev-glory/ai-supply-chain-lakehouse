# File: tests/unit/test_state_store.py
# Purpose: Tests for the Postgres-backed state store: watermarks, run records, and time-zone rules.
# Contents: utc() helper and eight test functions.
# Depends on: pytest, ingestion.state_store, ingestion.db (for run-record checks). Each test uses its own Postgres schema via the pg_schema fixture. No network, no Spark.
# Used by: make test-unit (python -m pytest tests/unit -q).

"""
Tests for the state store: watermarks and run records.

Each test runs in its own Postgres schema, created by the shared pg_schema fixture
in tests/conftest.py, so tests cannot see each other's rows.
"""

from datetime import UTC, datetime

import pytest

from ingestion import db, state_store


def utc(*args):
    """Build a timezone-aware UTC datetime from the same arguments as datetime()."""
    return datetime(*args, tzinfo=UTC)


def test_fresh_database_has_no_watermark(pg_schema):
    """A source that has never run has no watermark."""
    assert state_store.get_watermark("hf_models") is None


def test_set_then_get_returns_same_value(pg_schema):
    """A stored watermark is returned unchanged."""
    value = utc(2026, 11, 10, 9, 0)
    state_store.set_watermark("hf_models", value)
    assert state_store.get_watermark("hf_models") == value


def test_watermark_never_moves_backward(pg_schema):
    """Setting an older value leaves the stored, newer watermark in place."""
    newer = utc(2026, 11, 12, 9, 0)
    older = utc(2026, 11, 10, 9, 0)
    state_store.set_watermark("hf_models", newer)
    state_store.set_watermark("hf_models", older)
    assert state_store.get_watermark("hf_models") == newer


def test_watermark_moves_forward(pg_schema):
    """A newer value replaces the stored one."""
    state_store.set_watermark("hf_models", utc(2026, 11, 10, 9, 0))
    state_store.set_watermark("hf_models", utc(2026, 11, 12, 9, 0))
    assert state_store.get_watermark("hf_models") == utc(2026, 11, 12, 9, 0)


def test_naive_datetime_is_rejected(pg_schema):
    """A watermark without a timezone is refused, and nothing is stored."""
    with pytest.raises(ValueError, match="timezone-aware"):
        state_store.set_watermark("hf_models", datetime(2026, 11, 10, 9, 0))
    assert state_store.get_watermark("hf_models") is None


def test_entities_are_independent(pg_schema):
    """Models and datasets keep separate watermarks."""
    state_store.set_watermark("hf_models", utc(2026, 11, 10, 9, 0))
    assert state_store.get_watermark("hf_datasets") is None


def test_run_is_recorded_with_status_and_counts(pg_schema):
    """finish_run stores the final status and row counts for the run."""
    state_store.start_run("run-1", "hf_models")
    state_store.finish_run("run-1", "success", rows_in=60, rows_out=60)

    with db.transaction() as conn:
        row = conn.execute(
            "SELECT entity, status, rows_in, rows_out FROM runs WHERE run_id = %s", ("run-1",)
        ).fetchone()
    assert row == ("hf_models", "success", 60, 60)


def test_started_run_has_running_status(pg_schema):
    """A run that has started but not finished shows status running."""
    state_store.start_run("run-2", "hf_datasets")

    with db.transaction() as conn:
        status = conn.execute(
            "SELECT status FROM runs WHERE run_id = %s", ("run-2",)
        ).fetchone()[0]
    assert status == "running"