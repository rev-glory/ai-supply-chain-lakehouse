# File: tests/unit/test_gold_gate.py
# Purpose: Unit tests for the promotion gate: decision logic, failure counting, and the folder swap, including restoring the published copy when the swap fails.
# Contents: make_root() helper, and seven test functions covering decide(), count_failures(), and promote().
# Depends on: pytest, scripts.gates.gold_gate (count_failures, decide, promote). Uses temporary folders. Does not start Spark.
# Used by: make test-unit (python -m pytest tests/unit -q).

"""
Unit tests for the promotion gate. These use temporary folders and do not
start Spark.
"""

import os

import pytest

from scripts.gates.gold_gate import count_failures, decide, promote
from datetime import UTC, datetime

from ingestion import db, state_store


def make_root(base, name, content):
    """Create a folder with one marker file, so tests can tell folders apart.

    Args:
        base: Parent folder (a pytest tmp_path).
        name: Name of the folder to create.
        content: Text written to marker.txt inside it.

    Returns:
        The folder path as a string.
    """
    path = base / name
    path.mkdir()
    (path / "marker.txt").write_text(content)
    return str(path)


def test_zero_exit_promotes():
    """Exit code 0 from the checks means the build is promoted."""
    assert decide(0) == "promoted"


def test_nonzero_exit_blocks():
    """Any non-zero exit code from the checks means the build is blocked."""
    assert decide(1) == "blocked"


def test_counts_only_fail_lines():
    """Only lines that start with [FAIL] are counted. [PASS] lines and the summary are not."""
    output = "[PASS] a\n[FAIL] b\n[PASS] c\n[FAIL] d\n2 passed, 2 failed\n"
    assert count_failures(output) == 2


def test_no_fail_lines_counts_zero():
    """Output with no [FAIL] lines gives a count of zero."""
    assert count_failures("[PASS] a\n3 passed, 0 failed\n") == 0


def test_promote_replaces_published_with_staging(tmp_path):
    """After promotion, the published folder holds the staging content, and the staging and previous folders are gone."""
    published = make_root(tmp_path, "published", "v1")
    staging = make_root(tmp_path, "staging", "v2")
    previous = str(tmp_path / "previous")

    promote(staging=staging, published=published, previous=previous)

    assert (tmp_path / "published" / "marker.txt").read_text() == "v2"
    assert not os.path.exists(staging)
    assert not os.path.exists(previous)


def test_failed_promotion_restores_published(tmp_path):
    """If the staging folder does not exist, the swap raises and the old published folder is restored."""
    published = make_root(tmp_path, "published", "v1")
    missing_staging = str(tmp_path / "does_not_exist")
    previous = str(tmp_path / "previous")

    with pytest.raises(OSError):
        promote(staging=missing_staging, published=published, previous=previous)

    assert (tmp_path / "published" / "marker.txt").read_text() == "v1"


def test_promote_works_when_nothing_is_published_yet(tmp_path):
    """On the first promotion, with no published folder, staging simply becomes published."""
    staging = make_root(tmp_path, "staging", "v1")
    published = str(tmp_path / "published")
    previous = str(tmp_path / "previous")

    promote(staging=staging, published=published, previous=previous)

    assert (tmp_path / "published" / "marker.txt").read_text() == "v1"

def test_record_gold_run_writes_row(pg_schema):
    started = datetime(2026, 12, 19, 10, 0, tzinfo=UTC)
    finished = datetime(2026, 12, 19, 10, 5, tzinfo=UTC)

    state_store.record_gold_run("run-g1", started, finished, "blocked", "checks", 2, "2 check(s) failed")

    with db.transaction() as conn:
        row = conn.execute(
            "SELECT status, stage, failed_checks FROM gold_runs WHERE run_id = %s", ("run-g1",)
        ).fetchone()
    assert row == ("blocked", "checks", 2)