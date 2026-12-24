# File: tests/spark/test_lineage_incremental.py
# Purpose: Verifies incremental lineage: only in-scope children are recomputed and deleted; a lost parent produces a reject and removes the valid edge.
# Contents: spark fixture, helpers for Bronze and Silver tables, test functions.
# Depends on: spark_jobs.common.session, spark_jobs.common.delta_utils, spark_jobs.silver_model_lineage_edges, ingestion.state_store, tests/conftest.py (pg_schema).
# Used by: make test-spark.

import json

import pytest
from pyspark.sql import Row

from spark_jobs import silver_model_lineage_edges as lin
from spark_jobs.common import bronze, delta_utils
from spark_jobs.common.session import build_spark


@pytest.fixture(scope="module")
def spark():
    s = build_spark("test-lineage-incremental")
    yield s
    s.stop()


@pytest.fixture
def paths(tmp_path, monkeypatch, pg_schema):
    """Redirect every table the job touches to a temp folder and reset the watermark."""
    root = tmp_path / "lake"
    bronze_path = str(root / "bronze" / "hf_models")
    silver_models = str(root / "silver" / "models")
    silver_edges = str(root / "silver" / "model_lineage_edges")
    monkeypatch.setattr(bronze, "BRONZE_MODELS_TABLE", bronze_path)
    monkeypatch.setattr(lin, "BRONZE_TABLE", bronze_path)
    monkeypatch.setattr(lin, "SILVER_MODELS", silver_models)
    monkeypatch.setattr(lin, "SILVER_EDGES", silver_edges)
    return {"bronze": bronze_path, "models": silver_models, "edges": silver_edges}


def _payload(model_id, tags, last_modified):
    return json.dumps({"id": model_id, "tags": tags,
                       "lastModified": last_modified, "gated": False, "private": False,
                       "siblings": []})


def _bronze_row(model_id, tags, last_modified, sha):
    return Row(
        _payload=_payload(model_id, tags, last_modified),
        _ingested_at_utc=last_modified.replace("Z", "X"),
        _payload_sha256=sha,
        _run_id="r",
    )


def _write_bronze(spark, path, rows, first):
    df = spark.createDataFrame(rows)
    writer = df.write.format("delta").option("delta.enableChangeDataFeed", "true")
    writer.mode("overwrite" if first else "append").save(path)


def _edge_keys(spark, path):
    return {(r["child_id"], r["parent_id"], r["relation_type"])
            for r in spark.read.format("delta").load(path).collect()}


def _seed_silver_models(spark, path, ids):
    """Write a minimal silver.models table holding the given model IDs."""
    spark.createDataFrame([Row(model_id=i) for i in ids]) \
        .write.format("delta").mode("overwrite").save(path)


def test_only_changed_child_is_recomputed_and_others_kept(spark, paths):
    base_ts = "2026-01-01T00:00:00.000Z"
    _write_bronze(spark, paths["bronze"], [
        _bronze_row("org/a", ["base_model:org/p"], base_ts, "a1"),
        _bronze_row("org/b", ["base_model:org/p"], base_ts, "b1"),
        _bronze_row("org/p", [], base_ts, "p1"),
    ], first=True)
    _seed_silver_models(spark, paths["models"], ["org/a", "org/b", "org/p"])

    lin.write_merge(spark, lin._edges_for(spark, _ids(spark, ["org/a", "org/b"]))[0]
                    .filter("reject_reason IS NULL").select("child_id", "parent_id", "relation_type", "last_modified"),
                    _ids(spark, ["org/a", "org/b"]))
    before = _edge_keys(spark, paths["edges"])
    assert ("org/b", "org/p", "base") in before

    # org/a changes its parent; org/b is untouched in Bronze.
    _write_bronze(spark, paths["bronze"], [
        _bronze_row("org/a", ["base_model:org/q"], "2026-02-01T00:00:00.000Z", "a2"),
    ], first=False)
    _seed_silver_models(spark, paths["models"], ["org/a", "org/b", "org/p", "org/q"])

    scope = _ids(spark, ["org/a"])
    checked, _ = lin._edges_for(spark, scope)
    valid, _ = lin.split_valid_and_rejects(checked)
    lin.write_merge(spark, valid, scope)

    after = _edge_keys(spark, paths["edges"])
    assert ("org/a", "org/q", "base") in after
    assert ("org/a", "org/p", "base") not in after
    assert ("org/b", "org/p", "base") in after  # out of scope, must survive


def test_lost_parent_removes_valid_edge(spark, paths):
    """A parent that leaves silver.models: its child edge is removed and the child is in scope."""
    base_ts = "2026-01-01T00:00:00.000Z"
    _write_bronze(spark, paths["bronze"], [
        _bronze_row("org/a", ["base_model:org/p"], base_ts, "a1"),
        _bronze_row("org/p", [], base_ts, "p1"),
    ], first=True)
    _seed_silver_models(spark, paths["models"], ["org/a", "org/p"])
    scope = _ids(spark, ["org/a"])
    checked, _ = lin._edges_for(spark, scope)
    valid, _ = lin.split_valid_and_rejects(checked)
    lin.write_merge(spark, valid, scope)
    assert ("org/a", "org/p", "base") in _edge_keys(spark, paths["edges"])

    # org/p disappears from silver.models.
    _seed_silver_models(spark, paths["models"], ["org/a"])
    existing = spark.read.format("delta").load(paths["edges"]).select("child_id", "parent_id", "relation_type")
    known = lin.known_model_ids(spark)
    lost = (existing.filter("relation_type != 'dataset'")
            .join(known.select(known.known_id.alias("parent_id")), "parent_id", "left_anti")
            .select("child_id").distinct())
    lost = delta_utils.materialize(spark, lost)
    assert [r["child_id"] for r in lost.collect()] == ["org/a"]

    checked, _ = lin._edges_for(spark, lost)
    checked = delta_utils.materialize(spark, checked)
    rejected = checked.filter("reject_reason IS NOT NULL").select("reject_reason").collect()
    valid, _ = lin.split_valid_and_rejects(checked)
    lin.write_merge(spark, valid, lost)
    assert ("org/a", "org/p", "base") not in _edge_keys(spark, paths["edges"])
    assert [r["reject_reason"] for r in rejected] == ["parent_not_in_sample"]


def _ids(spark, ids):
    return spark.createDataFrame([Row(child_id=i) for i in ids])