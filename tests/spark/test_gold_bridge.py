"""
Fixture tests for the lineage bridge. The real sample has no model-to-model
edges yet, so these tests exercise the walk on small graphs with known answers.
"""

import pytest

from spark_jobs.gold_tables import MAX_DEPTH, build_bridge
from spark_jobs.silver_model_licenses import build_spark


@pytest.fixture(scope="module")
def spark():
    session = build_spark()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def make_edges(spark, pairs):
    return spark.createDataFrame(
        [(c, p, r) for c, p, r in pairs],
        ["child_id", "parent_id", "relation_type"],
    )


def make_licenses(spark, rows):
    return spark.createDataFrame(rows, ["model_id", "policy_bucket"])


def by_key(bridge):
    return {(r.model_id, r.ancestor_id, r.hop_depth): r for r in bridge.collect()}


def test_chain_produces_direct_and_transitive_ancestors(spark):
    edges = make_edges(spark, [("a", "b", "finetune"), ("b", "c", "finetune")])
    licenses = make_licenses(spark, [("a", "permissive"), ("b", "permissive"), ("c", "permissive")])

    rows = by_key(build_bridge(edges, licenses))

    assert set(rows) == {("a", "b", 1), ("a", "c", 2), ("b", "c", 1)}
    assert not any(r.has_cycle for r in rows.values())
    assert not any(r.truncated for r in rows.values())


def test_cycle_is_flagged_and_not_expanded(spark):
    edges = make_edges(spark, [("x", "y", "finetune"), ("y", "x", "finetune")])
    licenses = make_licenses(spark, [("x", "permissive"), ("y", "permissive")])

    rows = by_key(build_bridge(edges, licenses))

    # Direct edges are not cycles.
    assert rows[("x", "y", 1)].has_cycle is False
    assert rows[("y", "x", 1)].has_cycle is False
    # Walking back to the start is a cycle.
    assert rows[("x", "x", 2)].has_cycle is True
    assert rows[("y", "y", 2)].has_cycle is True
    # Nothing is expanded past the cycle.
    assert max(k[2] for k in rows) == 2


def test_depth_cap_truncates_and_stops(spark):
    # A chain of MAX_DEPTH + 2 models: n0 -> n1 -> ... -> n26
    pairs = [(f"n{i}", f"n{i + 1}", "finetune") for i in range(MAX_DEPTH + 1)]
    edges = make_edges(spark, pairs)
    licenses = make_licenses(spark, [(f"n{i}", "permissive") for i in range(MAX_DEPTH + 2)])

    rows = by_key(build_bridge(edges, licenses))

    assert max(k[2] for k in rows) == MAX_DEPTH
    assert ("n0", f"n{MAX_DEPTH}", MAX_DEPTH) in rows
    assert rows[("n0", f"n{MAX_DEPTH}", MAX_DEPTH)].truncated is True
    assert ("n0", f"n{MAX_DEPTH + 1}", MAX_DEPTH + 1) not in rows


def test_license_conflict_permissive_child_restricted_ancestor(spark):
    edges = make_edges(spark, [("a", "b", "finetune")])
    licenses = make_licenses(spark, [("a", "permissive"), ("b", "custom_restricted")])

    row = by_key(build_bridge(edges, licenses))[("a", "b", 1)]

    assert row.has_license_conflict is True


def test_no_conflict_when_child_is_already_restricted(spark):
    edges = make_edges(spark, [("a", "b", "finetune")])
    licenses = make_licenses(spark, [("a", "non_commercial"), ("b", "custom_restricted")])

    row = by_key(build_bridge(edges, licenses))[("a", "b", 1)]

    assert not row.has_license_conflict


def test_dataset_edges_are_excluded_from_bridge(spark):
    edges = make_edges(spark, [("a", "some/dataset", "dataset")])
    licenses = make_licenses(spark, [("a", "permissive")])

    assert build_bridge(edges, licenses).count() == 0