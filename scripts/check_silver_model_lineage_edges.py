"""
Checks silver.model_lineage_edges against an independent recomputation
from raw Bronze tags, and against the rejected_records table.

Prints PASS/FAIL per check and exits non-zero on failure.
Run from the project root: python -m scripts.check_silver_model_lineage_edges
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

BRONZE_MODELS = os.path.join("data", "bronze", "hf_models")
SILVER_MODELS = os.path.join("data", "silver", "models")
SILVER_EDGES = os.path.join("data", "silver", "model_lineage_edges")
SOURCE_TABLE = "silver.model_lineage_edges"

ALLOWED_RELATIONS = {"finetune", "quantized", "adapter", "merge", "base", "dataset"}

ALLOWED_REASONS = {"malformed_tag", "self_reference", "orphan_parent",
                   "parent_not_in_sample", "child_not_in_models"}

RELATION_RE = re.compile(r"^base_model:(finetune|quantized|adapter|merge):")
BASE_PREFIX_RE = re.compile(r"^base_model:(?:(?:finetune|quantized|adapter|merge):)?")

results = []


def record(name, ok, detail=""):
    results.append(ok)
    flag = "PASS" if ok else "FAIL"
    print(f"[{flag}] {name}" + (f"  ({detail})" if detail else ""))


def build_spark():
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
    """model_id (lowercased) -> tags from the newest Bronze payload (lastModified rule)."""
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
    """Independent re-implementation of the job's rules, in the same priority
    order: malformed, then self-reference, then orphan. Returns
    (edge, reason) where edge is (child, parent, relation) and reason is None
    for valid edges, or None for tags that aren't lineage at all."""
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
    """Return (valid_edges, rejects) computed purely in Python from raw tags.
    rejects is a set of (child, raw_tag, reason)."""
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
    """Silver edges as lowercase tuples, so they compare with the recomputed set."""
    return {
        (r.child_id.lower(), r.parent_id.lower(), r.relation_type)
        for r in edges_df.select("child_id", "parent_id", "relation_type").collect()
    }


def silver_reject_set(rejects_df):
    return {
        (r.child_id.lower(), r.raw_tag, r.reason)
        for r in rejects_df.select("child_id", "raw_tag", "reason").collect()
    }


def check_no_duplicates(edges):
    total = edges.count()
    distinct = edges.select("child_id", "parent_id", "relation_type").distinct().count()
    record("no duplicate edge keys", total == distinct, f"{total} rows, {distinct} distinct")


def check_no_self_references(edges):
    n = edges.filter(F.col("child_id") == F.col("parent_id")).count()
    record("no self-references in the table", n == 0, f"{n} rows")


def check_allowed_relations(edges):
    rels = {r["relation_type"] for r in edges.select("relation_type").distinct().collect()}
    bad = rels - ALLOWED_RELATIONS
    record("only allowed relation types", not bad,
           f"unexpected: {sorted(bad)}" if bad else f"seen: {sorted(rels)}")


def check_children_exist(edges, known):
    """Compare case-insensitively: the table stores canonical casing, `known` is lowercase."""
    orphan_children = edges.join(
        known, F.lower(F.col("child_id")) == F.col("known_id"), "left_anti"
    ).count()
    record("every child_id exists in silver.models", orphan_children == 0,
           f"{orphan_children} missing")


def check_model_parents_exist(edges, known):
    """Every non-dataset parent must be a model in silver.models (case-insensitive)."""
    model_edges = edges.filter(F.col("relation_type") != "dataset")
    missing = model_edges.join(
        known, F.lower(F.col("parent_id")) == F.col("known_id"), "left_anti"
    ).count()
    record("every model-type parent exists in silver.models", missing == 0,
           f"{missing} missing")


def check_valid_set_matches_recompute(edges, expected_valid):
    """Lowercase the table side so it compares with the lowercase recomputed set."""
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
    with sqlite3.connect(STATE_DB_PATH) as conn:
        rows = conn.execute(
            "SELECT source_key, detail, reason FROM rejected_records WHERE source_table = ?",
            (SOURCE_TABLE,),
        ).fetchall()

    # Lowercase the stored child so it matches the recomputed (lowercase) keys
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