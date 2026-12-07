# File: tests/unit/test_state_store.py
# Purpose: Unit tests for the state store: watermark reads and writes, the rule that a watermark never moves backward, rejection of naive datetimes, per-entity independence, and run records.
# Contents: db fixture, utc() helper, and nine test functions.
# Depends on: pytest, sqlite3, ingestion.state_store. Each test uses its own temporary database. No network, no Spark.
# Used by: make test-unit (python -m pytest tests/unit -q).

"""
Unit tests for ingestion/state_store.py.

Each test gets its own empty state database, so tests do not affect each other.
"""

import sqlite3
from datetime import UTC, datetime, timedelta

import pytest

from ingestion import state_store


@pytest.fixture
def db(tmp_path, monkeypatch):
    """Point the state store at a temporary database for one test.

    Args:
        tmp_path: pytest temporary folder, unique to the test.
        monkeypatch: pytest fixture used to change the module path for the test only.

    Returns:
        The path of the temporary database file.
    """
    monkeypatch.setattr(state_store, "DATABASE_PATH", str(tmp_path / "state.db"))
    state_store.connect()
    return tmp_path / "state.db"


def utc(*args):
    """Build a timezone-aware UTC datetime from the same arguments as datetime()."""
    return datetime(*args, tzinfo=UTC)


def test_fresh_database_has_no_watermark(db):
    """A new database returns None for any watermark."""
    assert state_store.get_watermark("hf_models") is None


def test_set_then_get_returns_same_value(db):
    """A watermark written with set_watermark is read back unchanged."""
    value = utc(2026, 11, 20, 10, 15)
    state_store.set_watermark("hf_models", value)
    assert state_store.get_watermark("hf_models") == value


def test_watermark_never_moves_backward(db):
    """Setting an earlier value after a later one leaves the later value in place."""
    newer = utc(2026, 11, 20, 10, 15)
    older = newer - timedelta(hours=1)
    state_store.set_watermark("hf_models", newer)
    state_store.set_watermark("hf_models", older)
    assert state_store.get_watermark("hf_models") == newer


def test_watermark_moves_forward(db):
    """Setting a later value replaces the stored one."""
    first = utc(2026, 11, 20, 10, 15)
    second = first + timedelta(minutes=5)
    state_store.set_watermark("hf_models", first)
    state_store.set_watermark("hf_models", second)
    assert state_store.get_watermark("hf_models") == second


def test_naive_datetime_is_rejected(db):
    """A datetime without a timezone raises ValueError and is not stored."""
    with pytest.raises(ValueError):
        state_store.set_watermark("hf_models", datetime(2026, 11, 20, 10, 15))


def test_entities_are_independent(db):
    """Setting a watermark for one entity does not change another entity's watermark."""
    models_value = utc(2026, 11, 20)
    state_store.set_watermark("hf_models", models_value)
    assert state_store.get_watermark("hf_datasets") is None


def test_run_is_recorded_with_status_and_counts(db):
    """A finished run stores its entity, status, row counts, and a finish time."""
    state_store.start_run("run-1", "hf_models")
    state_store.finish_run("run-1", "success", rows_in=20, rows_out=40)

    with sqlite3.connect(db) as conn:
        row = conn.execute(
            "SELECT entity, status, rows_in, rows_out, finished_at "
            "FROM runs WHERE run_id = ?", ("run-1",)
        ).fetchone()

    assert row[0] == "hf_models"
    assert row[1] == "success"
    assert row[2] == 20
    assert row[3] == 40
    assert row[4] is not None


def test_started_run_has_running_status(db):
    """A run that has started but not finished has status running."""
    state_store.start_run("run-2", "hf_models")

    with sqlite3.connect(db) as conn:
        status = conn.execute(
            "SELECT status FROM runs WHERE run_id = ?", ("run-2",)
        ).fetchone()[0]

    assert status == "running"