# File: tests/spark/test_bridge.py
# Purpose: Fixture tests for the lineage bridge in gold_tables.build_bridge(). Each test builds a small graph with a known answer and checks the closure rows, cycle flags, depth cap, and license conflict rule.
# Contents: spark fixture (module scope), make_edges(), make_licenses(), by_key(), and six test functions covering chains, cycles, the depth cap, license conflicts, and dataset-edge exclusion.
# Depends on: pytest, spark_jobs.gold_tables (MAX_DEPTH, build_bridge), spark_jobs.silver_model_licenses (build_spark). Starts a local Spark session.
# Used by: make test-spark (python -m pytest tests/spark -q). Not part of make check, because it is slower.

"""
Fixture tests for the lineage bridge. The real sample has no model-to-model
edges yet, so these tests exercise the walk on small graphs with known answers.
"""

import pytest

from spark_jobs.gold_tables import MAX_DEPTH, build_bridge
from spark_jobs.silver_model_licenses import build_spark


@pytest.fixture(scope="module")
def spark():
    """Start one local Spark session for all tests in this module, and stop it afterwards."""
    session = build_spark()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def make_edges(spark, pairs):
    """Build a silver-style edges DataFrame from (child, parent, relation) tuples.

    Args:
        spark: Active SparkSession.
        pairs: List of (child_id, parent_id, relation_type) tuples.

    Returns:
        A DataFrame with child_id, parent_id, and relation_type columns.
    """
    return spark.createDataFrame(
        [(c, p, r) for c, p, r in pairs],
        ["child_id", "parent_id", "relation_type"],
    )


def make_licenses(spark, rows):
    """Build a silver-style licenses DataFrame from (model_id, policy_bucket) tuples.

    Args:
        spark: Active SparkSession.
        rows: List of (model_id, policy_bucket) tuples.

    Returns:
        A DataFrame with model_id and policy_bucket columns.
    """
    return spark.createDataFrame(rows, ["model_id", "policy_bucket"])


def by_key(bridge):
    """Index the bridge rows by (model_id, ancestor_id, hop_depth).

    Args:
        bridge: Output of build_bridge().

    Returns:
        A dict from key tuple to Row.
    """
    return {(r.model_id, r.ancestor_id, r.hop_depth): r for r in bridge.collect()}


def test_chain_produces_direct_and_transitive_ancestors(spark):
    """a -> b -> c produces a->b at depth 1, b->c at depth 1, and a->c at depth 2."""
    edges = make_edges(spark, [("a", "b", "finetune"), ("b", "c", "finetune")])
    licenses = make_licenses(spark, [("a", "permissive"), ("b", "permissive"), ("c", "permissive")])

    rows = by_key(build_bridge(edges, licenses))

    assert set(rows) == {("a", "b", 1), ("a", "c", 2), ("b", "c", 1)}
    assert not any(r.has_cycle for r in rows.values())
    assert not any(r.truncated for r in rows.values())


def test_cycle_is_flagged_and_not_expanded(spark):
    """x and y point at each other. Walking back to the start is flagged, and nothing goes past it."""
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
    """A chain longer than MAX_DEPTH stops at MAX_DEPTH, and the last row is marked truncated."""
    # A chain of MAX_DEPTH + 2 models: n0 -> n1 -> ... -> n(MAX_DEPTH + 1).
    pairs = [(f"n{i}", f"n{i + 1}", "finetune") for i in range(MAX_DEPTH + 1)]
    edges = make_edges(spark, pairs)
    licenses = make_licenses(spark, [(f"n{i}", "permissive") for i in range(MAX_DEPTH + 2)])

    rows = by_key(build_bridge(edges, licenses))

    assert max(k[2] for k in rows) == MAX_DEPTH
    assert ("n0", f"n{MAX_DEPTH}", MAX_DEPTH) in rows
    assert rows[("n0", f"n{MAX_DEPTH}", MAX_DEPTH)].truncated is True
    assert ("n0", f"n{MAX_DEPTH + 1}", MAX_DEPTH + 1) not in rows


def test_license_conflict_permissive_child_restricted_ancestor(spark):
    """A permissive model with a custom-restricted ancestor is flagged as a conflict."""
    edges = make_edges(spark, [("a", "b", "finetune")])
    licenses = make_licenses(spark, [("a", "permissive"), ("b", "custom_restricted")])

    row = by_key(build_bridge(edges, licenses))[("a", "b", 1)]

    assert row.has_license_conflict is True


def test_no_conflict_when_child_is_already_restricted(spark):
    """A non-commercial model with a restricted ancestor is not a conflict under the rule."""
    edges = make_edges(spark, [("a", "b", "finetune")])
    licenses = make_licenses(spark, [("a", "non_commercial"), ("b", "custom_restricted")])

    row = by_key(build_bridge(edges, licenses))[("a", "b", 1)]

    assert not row.has_license_conflict


def test_dataset_edges_are_excluded_from_bridge(spark):
    """Edges with relation_type dataset do not appear in the bridge."""
    edges = make_edges(spark, [("a", "some/dataset", "dataset")])
    licenses = make_licenses(spark, [("a", "permissive")])

    assert build_bridge(edges, licenses).count() == 0