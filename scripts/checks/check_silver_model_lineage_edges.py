# File: scripts/checks/check_silver_model_lineage_edges.py
# Purpose: Checks silver.model_lineage_edges against an independent recomputation from raw Bronze tags, and against the rejected_records table. Prints PASS or FAIL per check and exits non-zero on failure.
# Contents: Path constants and allowed-value sets, record(), build_spark(), newest_bronze_tags(), classify_tag(), recompute(), silver_edge_set(), silver_reject_set(), one check_* function per rule, check_reject_store(), main().
# Depends on: delta, pyspark.sql, config.settings (STATE_DB_PATH), data/bronze/hf_models, data/silver/models and data/silver/model_lineage_edges, and the rejected_records table in the state database.
# Used by: The Makefile target silver-check-lineage, which is part of silver-check.

"""
Checks silver.model_lineage_edges against an independent recomputation
from raw Bronze tags, and against the rejected_records table.

Prints PASS/FAIL per check and exits non-zero on failure.
Run from the project root: python -m scripts.checks.check_silver_model_lineage_edges
"""

import glob
import gzip
import json
import os
import re
import sqlite3
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config.settings import STATE_DB_PATH

# Bronze source for model records.
BRONZE_MODELS = os.path.join("data", "bronze", "hf_models")

# Silver models table, used for the set of known model IDs.
SILVER_MODELS = os.path.join("data", "silver", "models")

# Silver table under test.
SILVER_EDGES = os.path.join("data", "silver", "model_lineage_edges")

# Value of rejected_records.source_table for this table.
SOURCE_TABLE = "silver.model_lineage_edges"

# Relation types the table may contain.
ALLOWED_RELATIONS = {"finetune", "quantized", "adapter", "merge", "base", "dataset"}

# Reject reasons the table may contain. "orphan_parent" is not produced by the job today, but is allowed.
ALLOWED_REASONS = {"malformed_tag", "self_reference", "orphan_parent",
                   "parent_not_in_sample", "child_not_in_models"}

# Matches a base_model tag with a relation prefix, and captures the relation.
RELATION_RE = re.compile(r"^base_model:(finetune|quantized|adapter|merge):")

# Matches the whole prefix of a base_model tag, with or without a relation.
BASE_PREFIX_RE = re.compile(r"^base_model:(?:(?:finetune|quantized|adapter|merge):)?")

# One boolean per check run. False means that check failed.
results = []


def record(name, ok, detail=""):
    """Print the result of one check and store it in results.

    Args:
        name: Description of the check.
        ok: True if the check passed.
        detail: Optional text shown in parentheses after the name.
    """
    results.append(ok)
    flag = "PASS" if ok else "FAIL"
    print(f"[{flag}] {name}" + (f"  ({detail})" if detail else ""))


def build_spark():
    """Create a local SparkSession with Delta Lake enabled. Log level is ERROR.

    Returns:
        An active SparkSession.
    """
    builder = (
        SparkSession.builder
        .appName("check-silver-lineage-edges")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def newest_bronze_tags():
    """Read Bronze model records and keep the newest payload per model.

    Uses the same rule as the job, comparing lastModified as text. IDs are lowercased
    and trimmed.

    Returns:
        A dict from lowercased model_id to the list of tags in its newest payload.
    """
    latest = {}
    for path in glob.glob(f"{BRONZE_MODELS}/**/*.jsonl.gz", recursive=True):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            for line in f:
                payload = json.loads(json.loads(line)["_payload"])
                mid = payload.get("id")
                if not mid:
                    continue
                cur = latest.get(mid)
                if cur is None or payload.get("lastModified", "") > cur.get("lastModified", ""):
                    latest[mid] = payload
    return {
        mid.strip().lower(): (p.get("tags") or [])
        for mid, p in latest.items()
    }


def classify_tag(child, tag, known_ids):
    """Apply the job's rules to one tag, in its priority order, without Spark.

    Order: malformed, then self-reference, then child missing, then model parent missing.

    Args:
        child: Lowercased child model ID.
        tag: Raw tag string.
        known_ids: Set of lowercased model IDs in silver.models.

    Returns:
        A tuple (edge, reason). edge is (child, parent, relation) when the tag is valid,
        otherwise None. reason is the reject reason, or None when the tag is valid or
        is not a lineage tag at all.
    """
    if tag.startswith("base_model:"):
        m = RELATION_RE.match(tag)
        relation = m.group(1) if m else "base"
        parent = BASE_PREFIX_RE.sub("", tag, count=1).strip().lower()
    elif tag.startswith("dataset:"):
        relation = "dataset"
        parent = tag[len("dataset:"):].strip().lower()
    else:
        return None, None

    if not parent:
        return None, "malformed_tag"
    if child == parent:
        return None, "self_reference"
    if relation != "dataset" and child not in known_ids:
        return None, "child_not_in_models"
    if relation != "dataset" and parent not in known_ids:
        return None, "parent_not_in_sample"
    return (child, parent, relation), None


def recompute(bronze_tags, known_ids):
    """Compute the expected valid edges and rejects from raw tags, without Spark.

    Args:
        bronze_tags: Dict from newest_bronze_tags().
        known_ids: Set of lowercased model IDs in silver.models.

    Returns:
        A tuple (valid, rejects). valid is a set of (child, parent, relation) tuples.
        rejects is a set of (child, raw_tag, reason) tuples.
    """
    valid, rejects = set(), set()
    for child, tags in bronze_tags.items():
        for tag in tags:
            edge, reason = classify_tag(child, tag, known_ids)
            if edge is not None:
                valid.add(edge)
            elif reason is not None:
                rejects.add((child, tag, reason))
    return valid, rejects


def silver_edge_set(edges_df):
    """Return the Silver edges as lowercased tuples, for comparison with the recomputed set.

    Args:
        edges_df: silver.model_lineage_edges DataFrame.

    Returns:
        A set of (child, parent, relation) tuples. Not called by main(), kept for reuse.
    """
    return {
        (r.child_id.lower(), r.parent_id.lower(), r.relation_type)
        for r in edges_df.select("child_id", "parent_id", "relation_type").collect()
    }


def silver_reject_set(rejects_df):
    """Return a set of (child, raw_tag, reason) tuples from a rejects DataFrame.

    Args:
        rejects_df: DataFrame with child_id, raw_tag, and reason columns.

    Returns:
        A set of tuples with the child ID lowercased. Not called by main(), kept for reuse.
    """
    return {
        (r.child_id.lower(), r.raw_tag, r.reason)
        for r in rejects_df.select("child_id", "raw_tag", "reason").collect()
    }


def check_no_duplicates(edges):
    """Check that no (child, parent, relation) key appears twice.

    Args:
        edges: silver.model_lineage_edges DataFrame.
    """
    total = edges.count()
    distinct = edges.select("child_id", "parent_id", "relation_type").distinct().count()
    record("no duplicate edge keys", total == distinct, f"{total} rows, {distinct} distinct")


def check_no_self_references(edges):
    """Check that no edge has the same child and parent.

    Args:
        edges: silver.model_lineage_edges DataFrame.
    """
    n = edges.filter(F.col("child_id") == F.col("parent_id")).count()
    record("no self-references in the table", n == 0, f"{n} rows")


def check_allowed_relations(edges):
    """Check that every relation_type is in ALLOWED_RELATIONS.

    Args:
        edges: silver.model_lineage_edges DataFrame.
    """
    rels = {r["relation_type"] for r in edges.select("relation_type").distinct().collect()}
    bad = rels - ALLOWED_RELATIONS
    record("only allowed relation types", not bad,
           f"unexpected: {sorted(bad)}" if bad else f"seen: {sorted(rels)}")


def check_children_exist(edges, known):
    """Check that every child_id is a model in silver.models.

    Compares case-insensitively, because the table stores canonical casing and
    the known set is lowercase.

    Args:
        edges: silver.model_lineage_edges DataFrame.
        known: DataFrame with a known_id column (lowercased model IDs).
    """
    orphan_children = edges.join(
        known, F.lower(F.col("child_id")) == F.col("known_id"), "left_anti"
    ).count()
    record("every child_id exists in silver.models", orphan_children == 0,
           f"{orphan_children} missing")


def check_model_parents_exist(edges, known):
    """Check that every non-dataset parent is a model in silver.models, case-insensitively.

    Args:
        edges: silver.model_lineage_edges DataFrame.
        known: DataFrame with a known_id column (lowercased model IDs).
    """
    model_edges = edges.filter(F.col("relation_type") != "dataset")
    missing = model_edges.join(
        known, F.lower(F.col("parent_id")) == F.col("known_id"), "left_anti"
    ).count()
    record("every model-type parent exists in silver.models", missing == 0,
           f"{missing} missing")


def check_valid_set_matches_recompute(edges, expected_valid):
    """Check that the Silver edges equal the independently recomputed valid set.

    Lowercases the table side so it compares with the lowercase recomputed set.

    Args:
        edges: silver.model_lineage_edges DataFrame.
        expected_valid: Set from recompute().
    """
    actual = {
        (r["child_id"].lower(), r["parent_id"].lower(), r["relation_type"])
        for r in edges.select("child_id", "parent_id", "relation_type").collect()
    }
    only_actual = actual - expected_valid
    only_expected = expected_valid - actual
    record(
        "valid edges match independent recomputation from Bronze",
        not only_actual and not only_expected,
        f"extra in table: {len(only_actual)}, missing from table: {len(only_expected)}",
    )


def check_reject_store(expected_rejects):
    """Check rejected_records against the independently recomputed rejects.

    Args:
        expected_rejects: Set from recompute(), of (child, raw_tag, reason) tuples.
    """
    with sqlite3.connect(STATE_DB_PATH) as conn:
        rows = conn.execute(
            "SELECT source_key, detail, reason FROM rejected_records WHERE source_table = ?",
            (SOURCE_TABLE,),
        ).fetchall()

    # Lowercase the stored child so it matches the recomputed (lowercase) keys.
    stored = {(child.lower(), tag, reason) for child, tag, reason in rows}

    record(
        "reject count matches independent recomputation",
        len(rows) == len(expected_rejects),
        f"store={len(rows)}, recomputed={len(expected_rejects)}",
    )
    record(
        "reject rows match independent recomputation",
        stored == expected_rejects,
        f"only in store: {len(stored - expected_rejects)}, "
        f"only recomputed: {len(expected_rejects - stored)}",
    )

    reasons = {reason for _, _, reason in stored}
    record("reject reasons are in the allowed set", reasons <= ALLOWED_REASONS,
           f"seen: {sorted(reasons)}")


def main():
    """Run every check against the current Silver table, print the totals, and exit.

    Exits with status 1 if any check failed, and 0 otherwise.
    """
    spark = build_spark()

    edges = spark.read.format("delta").load(SILVER_EDGES)
    known = (
        spark.read.format("delta").load(SILVER_MODELS)
        .select(F.lower(F.trim("model_id")).alias("known_id"))
        .distinct()
    )
    known_ids = {r["known_id"] for r in known.collect()}

    bronze_tags = newest_bronze_tags()
    expected_valid, expected_rejects = recompute(bronze_tags, known_ids)

    check_no_duplicates(edges)
    check_no_self_references(edges)
    check_allowed_relations(edges)
    check_children_exist(edges, known)
    check_model_parents_exist(edges, known)
    check_valid_set_matches_recompute(edges, expected_valid)
    check_reject_store(expected_rejects)

    spark.stop()

    failed = results.count(False)
    print(f"\n{len(results) - failed} passed, {failed} failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()