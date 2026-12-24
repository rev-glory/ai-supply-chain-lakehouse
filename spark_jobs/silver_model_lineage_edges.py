# File: spark_jobs/silver_model_lineage_edges.py
# Purpose: Builds silver.model_lineage_edges incrementally. Recomputes edges for changed children from the current Bronze state, validates them against silver.models, and records rejects.
# Contents: Constants, extract_edges(), canonical_map(), canonicalize(), validate(), split_valid_and_rejects(), write_merge(), write_rejects(), verify(), run_incremental(), rebuild(), main().
# Depends on: spark_jobs.common (session, cdf, delta_utils, bronze), ingestion.state_store, silver.models on S3.
# Used by: make silver-lineage (incremental), make silver-lineage-rebuild (validation), the Silver DAG.

"""
Silver: model_lineage_edges.

Edges come from the newest Bronze row per model:
- base_model:<relation>:<parent>  -> finetune, quantized, adapter, merge
- base_model:<parent>             -> base
- dataset:<id>                    -> dataset

Validation (rejects go to rejected_records, not the table):
- malformed_tag, self_reference, child_not_in_models, parent_not_in_sample.
Dataset parents are not checked against models.

Incremental scope: a run recomputes edges only for children that changed in Bronze,
plus children whose model parent has left silver.models. The MERGE deletes only
edges of those in-scope children, so unchanged children are never touched.
"""

import argparse
from datetime import UTC, datetime
from uuid import uuid4

from pyspark.sql import functions as F

from config.settings import SILVER_DELTA_ROOT
from ingestion import state_store
from spark_jobs.common import bronze, cdf, delta_utils
from spark_jobs.common.session import build_spark

BRONZE_TABLE = bronze.BRONZE_MODELS_TABLE
SILVER_MODELS = f"{SILVER_DELTA_ROOT}/models"
SILVER_EDGES = f"{SILVER_DELTA_ROOT}/model_lineage_edges"
SILVER_NAME = "silver.model_lineage_edges"
SOURCE_TABLE = "silver.model_lineage_edges"

RELATION_PATTERN = r"^base_model:(finetune|quantized|adapter|merge):"
BASE_PREFIX_PATTERN = r"^base_model:(?:(?:finetune|quantized|adapter|merge):)?"
DATASET_PREFIX_PATTERN = r"^dataset:"


def known_model_ids(spark):
    """Return silver.models IDs, lowercased and trimmed, as a one-column DataFrame."""
    return (
        spark.read.format("delta").load(SILVER_MODELS)
        .select(F.lower(F.trim("model_id")).alias("known_id"))
        .distinct()
    )


def extract_edges(models):
    """Turn each lineage or dataset tag into one edge row. IDs are lowercased."""
    tag = F.col("tag")
    is_base = tag.startswith("base_model:")
    is_dataset = tag.startswith("dataset:")

    relation = (
        F.when(
            is_base & (F.regexp_extract(tag, RELATION_PATTERN, 1) != ""),
            F.regexp_extract(tag, RELATION_PATTERN, 1),
        )
        .when(is_base, F.lit("base"))
        .when(is_dataset, F.lit("dataset"))
    )
    parent_raw = (
        F.when(is_base, F.regexp_replace(tag, BASE_PREFIX_PATTERN, ""))
        .when(is_dataset, F.regexp_replace(tag, DATASET_PREFIX_PATTERN, ""))
    )

    exploded = models.select("model_id", "last_modified", F.explode("tags").alias("tag"))
    return (
        exploded
        .filter(is_base | is_dataset)
        .select(
            F.lower(F.trim("model_id")).alias("child_id"),
            F.lower(F.trim(parent_raw)).alias("parent_id"),
            relation.alias("relation_type"),
            F.col("tag").alias("raw_tag"),
            "last_modified",
        )
    )


def canonical_map(spark):
    """Map each lowercased model ID to the casing used in silver.models."""
    return (
        spark.read.format("delta").load(SILVER_MODELS)
        .select(
            F.lower(F.trim("model_id")).alias("lower_id"),
            F.trim("model_id").alias("canonical_id"),
        )
        .dropDuplicates(["lower_id"])
    )


def canonicalize(edges, canon):
    """Replace child and model-parent IDs with silver.models casing where a match exists."""
    child_map = canon.select(F.col("lower_id").alias("c_lower"), F.col("canonical_id").alias("child_canon"))
    parent_map = canon.select(F.col("lower_id").alias("p_lower"), F.col("canonical_id").alias("parent_canon"))
    return (
        edges
        .join(child_map, F.col("child_id") == F.col("c_lower"), "left")
        .join(parent_map, F.col("parent_id") == F.col("p_lower"), "left")
        .withColumn("child_id", F.coalesce(F.col("child_canon"), F.col("child_id")))
        .withColumn(
            "parent_id",
            F.when(F.col("relation_type") == "dataset", F.col("parent_id"))
            .otherwise(F.coalesce(F.col("parent_canon"), F.col("parent_id"))),
        )
        .drop("c_lower", "child_canon", "p_lower", "parent_canon")
    )


def validate(edges, known):
    """Attach reject_reason. Null means valid. First failing check wins."""
    known_child = known.select(F.col("known_id").alias("child_known"))
    joined = (
        edges
        .join(known, F.lower(F.col("parent_id")) == F.col("known_id"), "left")
        .join(known_child, F.lower(F.col("child_id")) == F.col("child_known"), "left")
    )
    reason = (
        F.when(F.col("parent_id").isNull() | (F.trim(F.col("parent_id")) == ""), F.lit("malformed_tag"))
        .when(F.lower(F.col("child_id")) == F.lower(F.col("parent_id")), F.lit("self_reference"))
        .when(F.col("child_known").isNull(), F.lit("child_not_in_models"))
        .when((F.col("relation_type") != "dataset") & F.col("known_id").isNull(), F.lit("parent_not_in_sample"))
    )
    return joined.withColumn("reject_reason", reason).drop("known_id", "child_known")


def split_valid_and_rejects(checked):
    """Return (valid, rejects), deduplicated within each."""
    valid = (
        checked.filter(F.col("reject_reason").isNull())
        .select("child_id", "parent_id", "relation_type", "last_modified")
        .dropDuplicates(["child_id", "parent_id", "relation_type"])
    )
    rejects = (
        checked.filter(F.col("reject_reason").isNotNull())
        .select("child_id", "raw_tag", "reject_reason")
        .dropDuplicates(["child_id", "raw_tag", "reject_reason"])
    )
    return valid, rejects


def write_merge(spark, valid, scope_children):
    """Merge valid edges. Delete only edges whose child is in scope_children.

    Args:
        spark: Active SparkSession.
        valid: Valid edges for the in-scope children.
        scope_children: DataFrame with one column, child_id, listing the in-scope children.
    """
    delta_utils.create_if_missing(spark, SILVER_EDGES, valid)
    delta_utils.merge_scoped(
        spark, SILVER_EDGES, valid,
        key_cols=["child_id", "parent_id", "relation_type"],
        scope_df=scope_children, scope_col="child_id",
    )


def write_rejects(rejects, run_id):
    """Replace rejected_records for this source with the current rejects.

    Each element is (source_key, stage, reason, detail), with detail as the raw tag.
    """
    rows = [
        (r["child_id"], "lineage_validate", r["reject_reason"], r["raw_tag"])
        for r in rejects.collect()
    ]
    return state_store.replace_rejects(SOURCE_TABLE, run_id, rows)


def changed_children(spark, changes, known):
    """Return the child IDs in scope for an incremental run.

    Scope is the union of:
      1. children whose model changed in Bronze (from CDF), and
      2. children that already have an edge to a parent no longer in silver.models,
         so their parent_not_in_sample reject is recomputed.
    """
    from_cdf = bronze.read_changed_model_ids(changes)
    if from_cdf is None:
        from_cdf = spark.createDataFrame([], "model_id string")
    from_cdf = from_cdf.select(F.lower(F.trim("model_id")).alias("child_id"))

    existing = spark.read.format("delta").load(SILVER_EDGES).select("child_id", "parent_id", "relation_type")
    lost_parent = (
        existing.filter(F.col("relation_type") != "dataset")
        .join(known.select(F.col("known_id").alias("parent_id")), on="parent_id", how="left_anti")
        .select("child_id")
    )
    return from_cdf.union(lost_parent).distinct()


def _edges_for(spark, child_ids):
    """Recompute edges and validation for the given children, from the current Bronze state."""
    models = bronze.read_latest_models_for(spark, child_ids.withColumnRenamed("child_id", "model_id"))
    known = known_model_ids(spark)
    edges = canonicalize(extract_edges(models), canonical_map(spark))
    return validate(edges, known), known


def run_incremental(spark, run_id):
    """Recompute lineage for changed children and merge, within the in-scope children only."""
    start = state_store.get_silver_watermark(SILVER_NAME)
    if start is None:
        raise RuntimeError("No watermark for silver.model_lineage_edges. Run: make silver-lineage-rebuild first.")
    end = cdf.latest_version(spark, BRONZE_TABLE)
    if end == start:
        return {"status": "no_changes", "bronze_version": end}

    changes = cdf.read_cdf(spark, BRONZE_TABLE, start, end)
    known = known_model_ids(spark)
    scope = delta_utils.materialize(spark, changed_children(spark, changes, known))
    if scope.count() == 0:
        state_store.set_silver_watermark(SILVER_NAME, end, run_id)
        return {"status": "no_changes", "bronze_version": end}

    checked, _ = _edges_for(spark, scope)
    checked = delta_utils.materialize(spark, checked)
    valid, rejects = split_valid_and_rejects(checked)
    valid = delta_utils.materialize(spark, valid)
    rejects = delta_utils.materialize(spark, rejects)

    write_merge(spark, valid, scope)
    write_rejects(rejects, run_id)
    state_store.set_silver_watermark(SILVER_NAME, end, run_id)
    return {"status": "merged", "bronze_version": end, "children_in_scope": scope.count()}


def rebuild(spark, run_id):
    """Rebuild all lineage edges from one pinned Bronze version (validation use only)."""
    end = cdf.latest_version(spark, BRONZE_TABLE)
    all_children = bronze.read_latest_models_for(spark, None).select(F.col("model_id").alias("child_id"))
    checked, _ = _edges_for(spark, all_children)
    valid, rejects = split_valid_and_rejects(checked)
    valid.write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true") \
        .option("delta.enableChangeDataFeed", "true") \
        .save(SILVER_EDGES)
    write_rejects(rejects, run_id)
    state_store.set_silver_watermark(SILVER_NAME, end, run_id)
    return {"status": "rebuilt", "bronze_version": end}


def verify(spark):
    """Print counts and breakdowns for the edges table."""
    edges = spark.read.format("delta").load(SILVER_EDGES)
    total = edges.count()
    distinct_keys = edges.select("child_id", "parent_id", "relation_type").distinct().count()
    self_refs = edges.filter(F.col("child_id") == F.col("parent_id")).count()
    print(f"edge rows:                       {total}")
    print(f"duplicate edge rows:             {total - distinct_keys}")
    print(f"self-reference rows:             {self_refs}")
    print("\nBy relation_type:")
    for r in edges.groupBy("relation_type").count().orderBy("relation_type").collect():
        print(f"  {r['relation_type']}: {r['count']}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rebuild", action="store_true", help="Full rebuild. Validation use only.")
    args = parser.parse_args()

    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + uuid4().hex[:8]
    state_store.connect()
    spark = build_spark("silver-lineage")
    try:
        result = rebuild(spark, run_id) if args.rebuild else run_incremental(spark, run_id)
        print(result)
        if result["status"] != "no_changes":
            verify(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()