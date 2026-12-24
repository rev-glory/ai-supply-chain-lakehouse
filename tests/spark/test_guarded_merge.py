# File: tests/spark/test_guarded_merge.py
# Purpose: Verifies the guarded MERGE rule on a local Delta table: newer updates, older late rows ignored, ties broken by ingestion time then hash.
# Contents: spark fixture, test functions.
# Depends on: spark_jobs.common.session (build_spark), spark_jobs.common.delta_utils.
# Used by: make test-spark.

import pytest
from pyspark.sql import Row

from spark_jobs.common.delta_utils import create_if_missing, merge_into
from spark_jobs.common.session import build_spark


@pytest.fixture(scope="module")
def spark():
    s = build_spark("test-guarded-merge")
    yield s
    s.stop()


def _row(key, v, lm, ing, sha):
    return Row(id=key, v=v, last_modified=lm, source_ingested_at=ing, source_payload_sha256=sha)


def _state(spark, path):
    return {r["id"]: r["v"] for r in spark.read.format("delta").load(path).collect()}


def test_newer_update_replaces_older(spark, tmp_path):
    path = str(tmp_path / "t")
    create_if_missing(spark, path, spark.createDataFrame([_row("a", 1, "2026-01-01", "t1", "h1")]))
    merge_into(spark, path, spark.createDataFrame([_row("a", 2, "2026-01-02", "t2", "h2")]), ["id"])
    assert _state(spark, path) == {"a": 2}


def test_older_late_row_is_ignored(spark, tmp_path):
    path = str(tmp_path / "t")
    create_if_missing(spark, path, spark.createDataFrame([_row("a", 2, "2026-01-02", "t2", "h2")]))
    merge_into(spark, path, spark.createDataFrame([_row("a", 1, "2026-01-01", "t3", "h1")]), ["id"])
    assert _state(spark, path) == {"a": 2}


def test_tie_on_last_modified_uses_ingested_at(spark, tmp_path):
    path = str(tmp_path / "t")
    create_if_missing(spark, path, spark.createDataFrame([_row("a", 1, "2026-01-01", "t1", "h9")]))
    merge_into(spark, path, spark.createDataFrame([_row("a", 2, "2026-01-01", "t2", "h1")]), ["id"])
    assert _state(spark, path) == {"a": 2}


def test_tie_on_both_uses_hash(spark, tmp_path):
    path = str(tmp_path / "t")
    create_if_missing(spark, path, spark.createDataFrame([_row("a", 1, "2026-01-01", "t1", "h1")]))
    merge_into(spark, path, spark.createDataFrame([_row("a", 2, "2026-01-01", "t1", "h9")]), ["id"])
    assert _state(spark, path) == {"a": 2}