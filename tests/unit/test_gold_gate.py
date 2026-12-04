"""
Unit tests for the promotion gate. These use temporary folders and do not
start Spark.
"""

import os

import pytest

from scripts.gold_gate import count_failures, decide, promote


def make_root(base, name, content):
    path = base / name
    path.mkdir()
    (path / "marker.txt").write_text(content)
    return str(path)


def test_zero_exit_promotes():
    assert decide(0) == "promoted"

def test_nonzero_exit_blocks():
    assert decide(1) == "blocked"

def test_counts_only_fail_lines():
    output = "[PASS] a\n[FAIL] b\n[PASS] c\n[FAIL] d\n2 passed, 2 failed\n"
    assert count_failures(output) == 2

def test_no_fail_lines_counts_zero():
    assert count_failures("[PASS] a\n3 passed, 0 failed\n") == 0

def test_promote_replaces_published_with_staging(tmp_path):
    published = make_root(tmp_path, "published", "v1")
    staging = make_root(tmp_path, "staging", "v2")
    previous = str(tmp_path / "previous")

    promote(staging=staging, published=published, previous=previous)

    assert (tmp_path / "published" / "marker.txt").read_text() == "v2"
    assert not os.path.exists(staging)
    assert not os.path.exists(previous)


def test_failed_promotion_restores_published(tmp_path):
    published = make_root(tmp_path, "published", "v1")
    missing_staging = str(tmp_path / "does_not_exist")
    previous = str(tmp_path / "previous")

    with pytest.raises(OSError):
        promote(staging=missing_staging, published=published, previous=previous)

    assert (tmp_path / "published" / "marker.txt").read_text() == "v1"


def test_promote_works_when_nothing_is_published_yet(tmp_path):
    staging = make_root(tmp_path, "staging", "v1")
    published = str(tmp_path / "published")
    previous = str(tmp_path / "previous")

    promote(staging=staging, published=published, previous=previous)

    assert (tmp_path / "published" / "marker.txt").read_text() == "v1"