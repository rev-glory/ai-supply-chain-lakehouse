"""
Silver: model_lineage_edges.

Builds edges from the newest Bronze payload per model:
- base_model:<relation>:<parent>  -> relation finetune, quantized, adapter, or merge
- base_model:<parent>             -> relation base
- dataset:<id>                    -> relation dataset (model to dataset)

arxiv: tags are not included in this version.

Validation (invalid edges go to rejected_records, not the table):
- malformed_tag:  no parent id after the prefix
- self_reference: a model lists itself as its parent
- parent_not_in_sample:  a model parent that is not in silver.models
                  (dataset parents are not checked, since there is no silver.datasets yet)

IDs are lowercased, as the spec requires. silver.models must be built first,
because the orphan check reads it.

Valid edges are MERGEd on (child_id, parent_id, relation_type). Edges that no
longer appear in the latest Bronze data are deleted.

Run from the project root: python -m spark_jobs.silver_model_lineage_edges
"""

import os
import sqlite3
from datetime import UTC, datetime

from delta import DeltaTable
from pyspark.sql import functions as F

from config.settings import STATE_DB_PATH
from spark_jobs.silver_model_licenses import build_spark, read_latest_models

SILVER_MODELS = os.path.join("data", "silver", "models")
SILVER_EDGES = os.path.join("data", "silver", "model_lineage_edges")
SOURCE_TABLE = "silver.model_lineage_edges"

RELATION_PATTERN = r"^base_model:(finetune|quantized|adapter|merge):"
BASE_PREFIX_PATTERN = r"^base_model:(?:(?:finetune|quantized|adapter|merge):)?"
DATASET_PREFIX_PATTERN = r"^dataset:"


def known_model_ids(spark):
    """Lowercased model ids from silver.models, used for the orphan check."""
    return (
        spark.read.format("delta").load(SILVER_MODELS)
        .select(F.lower(F.trim("model_id")).alias("known_id"))
        .distinct()
    )


def extract_edges(models):
    """Explode tags into one row per lineage or dataset tag, then split each
    tag into child, parent, and relation type."""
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

    exploded = models.select(
        "model_id", "last_modified", F.explode("tags").alias("tag")
    )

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


def validate(edges, known):
    """Attach a reject_reason to each edge. Null means the edge is valid.

    Order of checks: malformed, self-reference, child missing from models,
    parent missing from models. Lookups are case-insensitive.
    """
    known_child = known.select(F.col("known_id").alias("child_known"))

    joined = (
        edges
        .join(known, F.lower(F.col("parent_id")) == F.col("known_id"), "left")
        .join(known_child, F.lower(F.col("child_id")) == F.col("child_known"), "left")
    )

    reason = (
        F.when(
            F.col("parent_id").isNull() | (F.trim(F.col("parent_id")) == ""),
            F.lit("malformed_tag"),
        )
        .when(
            F.lower(F.col("child_id")) == F.lower(F.col("parent_id")),
            F.lit("self_reference"),
        )
        .when(F.col("child_known").isNull(), F.lit("child_not_in_models"))
        .when(
            (F.col("relation_type") != "dataset") & F.col("known_id").isNull(),
            F.lit("parent_not_in_sample"),
        )
    )

    return (
        joined
        .withColumn("reject_reason", reason)
        .drop("known_id", "child_known")
    )


def split_valid_and_rejects(checked):
    valid = (
        checked
        .filter(F.col("reject_reason").isNull())
        .select("child_id", "parent_id", "relation_type", "last_modified")
        .dropDuplicates(["child_id", "parent_id", "relation_type"])
    )

    rejects = (
        checked
        .filter(F.col("reject_reason").isNotNull())
        .select("child_id", "raw_tag", "reject_reason")
        .dropDuplicates(["child_id", "raw_tag", "reject_reason"])
    )
    return valid, rejects


def write_merge(spark, df):
    """MERGE on the full edge key. Rows absent from the current valid set are
    deleted, so removed tags disappear from Silver."""
    if DeltaTable.isDeltaTable(spark, SILVER_EDGES):
        (
            DeltaTable.forPath(spark, SILVER_EDGES).alias("t")
            .merge(
                df.alias("s"),
                "t.child_id = s.child_id "
                "AND t.parent_id = s.parent_id "
                "AND t.relation_type = s.relation_type",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .whenNotMatchedBySourceDelete()
            .execute()
        )
    else:
        df.write.format("delta").mode("overwrite").save(SILVER_EDGES)


def write_rejects(rejects, run_id):
    """Replace this table's previous rejects with the current run's rejects."""
    rows = rejects.collect()
    os.makedirs(os.path.dirname(STATE_DB_PATH), exist_ok=True)
    now = datetime.now(UTC).isoformat()

    with sqlite3.connect(STATE_DB_PATH) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS rejected_records (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id       TEXT NOT NULL,
                source_table TEXT NOT NULL,
                source_key   TEXT,
                stage        TEXT NOT NULL,
                reason       TEXT NOT NULL,
                detail       TEXT,
                created_at   TEXT NOT NULL
            )
        """)
        conn.execute("DELETE FROM rejected_records WHERE source_table = ?", (SOURCE_TABLE,))
        conn.executemany(
            """
            INSERT INTO rejected_records
                (run_id, source_table, source_key, stage, reason, detail, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    run_id,
                    SOURCE_TABLE,
                    r["child_id"],
                    "lineage_validate",
                    r["reject_reason"],
                    r["raw_tag"],
                    now,
                )
                for r in rows
            ],
        )
    return len(rows)

def canonical_map(spark):
    """One row per lowercased model id, carrying the casing used in silver.models."""
    return (
        spark.read.format("delta").load(SILVER_MODELS)
        .select(
            F.lower(F.trim("model_id")).alias("lower_id"),
            F.trim("model_id").alias("canonical_id"),
        )
        .dropDuplicates(["lower_id"])
    )


def canonicalize(edges, canon):
    """Replace child_id and parent_id with the silver.models casing where a match exists.

    Parents of dataset edges are left alone: they point at datasets, not models.
    Unmatched ids keep their lowercase form and are rejected by validate().
    """
    child_map = canon.select(
        F.col("lower_id").alias("c_lower"),
        F.col("canonical_id").alias("child_canon"),
    )
    parent_map = canon.select(
        F.col("lower_id").alias("p_lower"),
        F.col("canonical_id").alias("parent_canon"),
    )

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

def verify(spark):
    edges = spark.read.format("delta").load(SILVER_EDGES)
    edges = canonicalize(edges, canonical_map(spark))    
    known = known_model_ids(spark)

    total = edges.count()
    distinct_keys = edges.select("child_id", "parent_id", "relation_type").distinct().count()
    self_refs = edges.filter(F.col("child_id") == F.col("parent_id")).count()

    orphan_children = edges.join(
        known, F.lower(F.col("child_id")) == F.col("known_id"), "left_anti"
    ).count()

    print(f"edge rows:                       {total}")
    print(f"distinct (child, parent, rel):   {distinct_keys}")
    print(f"duplicate edge rows:             {total - distinct_keys}")
    print(f"self-reference rows:             {self_refs}")
    print(f"child ids not in silver.models:  {orphan_children}")

    print("\nBy relation_type:")
    for r in edges.groupBy("relation_type").count().orderBy("relation_type").collect():
        print(f"  {r['relation_type']}: {r['count']}")

    print("\nTop parents:")
    for r in (
        edges.groupBy("parent_id", "relation_type").count()
        .orderBy(F.desc("count")).limit(10).collect()
    ):
        print(f"  {r['parent_id']} ({r['relation_type']}): {r['count']}")


def main():
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")

    spark = build_spark()
    print("Spark version:", spark.version)

    models = read_latest_models(spark)
    known = known_model_ids(spark)
    edges = extract_edges(models)
    edges = canonicalize(edges, canonical_map(spark))
    checked = validate(edges, known)
    valid, rejects = split_valid_and_rejects(checked)

    write_merge(spark, valid)
    rejected_count = write_rejects(rejects, run_id)
    print(f"Rejected edges written to state DB: {rejected_count}")

    verify(spark)
    spark.stop()


if __name__ == "__main__":
    main()