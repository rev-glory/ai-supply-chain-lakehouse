"""
Gold layer (Spark + Delta), built from Silver and config/licence_mapping.csv.

Tables (data/gold/<name>):
- dim_license_policy          one row per license key, plus '__unknown__'
- dim_author                  one row per author key
- fact_models                 one row per model, with license, author, format and gate fields
- bridge_model_lineage        closure over model-to-model lineage (depth cap 25, cycle flag)
- fact_model_daily_metrics    one snapshot per model per run date (MERGE on date and model)

Reports (data/gold/reports/<name>/, Spark CSV folders with one part file):
- serialization_risk          pickle-only models, ranked by downloads   (Output 1)
- license_conflicts           permissive models with a restricted ancestor (Output 2)

Dimensions, facts and the bridge are rebuilt from Silver on every run with
overwrite. That is deterministic, so reruns are idempotent. The daily metrics
table is the only MERGE target, because it accumulates one snapshot per day.

Run from the project root: python -m spark_jobs.gold_tables
"""

import os
from datetime import UTC, datetime

from delta import DeltaTable
from pyspark.sql import functions as F

from spark_jobs.silver_model_licenses import build_spark

SILVER_ROOT = os.path.join("data", "silver")
GOLD_ROOT = os.environ.get("GOLD_ROOT", os.path.join("data", "gold"))
REPORT_ROOT = os.path.join(GOLD_ROOT, "reports")
LICENSE_MAPPING = os.path.join("config", "licence_mapping.csv")

MAX_DEPTH = 25
UNKNOWN_LICENSE = "__unknown__"
RESTRICTED_BUCKETS = ["copyleft", "non_commercial", "custom_restricted"]
COMMERCIAL_BUCKETS = ["permissive", "copyleft"]


def silver_path(name):
    return os.path.join(SILVER_ROOT, name)


def gold_path(name):
    return os.path.join(GOLD_ROOT, name)


def read_silver(spark, name):
    return spark.read.format("delta").load(silver_path(name))


def overwrite(df, name):
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(gold_path(name))
    )


def read_license_mapping(spark):
    return (
        spark.read.option("header", "true").csv(LICENSE_MAPPING)
        .select(
            F.lower(F.trim("license")).alias("license_key"),
            F.trim("policy_bucket").alias("policy_bucket"),
        )
        .dropDuplicates(["license_key"])
    )


# ---------- dimensions ----------

def build_dim_license_policy(spark):
    unknown = spark.createDataFrame(
        [(UNKNOWN_LICENSE, "unknown")], ["license_key", "policy_bucket"]
    )
    base = read_license_mapping(spark).unionByName(unknown)

    return base.select(
        "license_key",
        "policy_bucket",
        F.col("policy_bucket").isin(COMMERCIAL_BUCKETS).alias("allows_commercial_use"),
        (F.col("policy_bucket") == "copyleft").alias("is_copyleft"),
        F.when(F.col("policy_bucket") == "permissive", F.lit("low"))
        .when(F.col("policy_bucket") == "copyleft", F.lit("medium"))
        .when(F.col("policy_bucket").isin("non_commercial", "custom_restricted"), F.lit("high"))
        .otherwise(F.lit("review"))
        .alias("risk_tier"),
    )


def build_dim_author(models):
    return (
        models.filter(F.col("author").isNotNull())
        .withColumn("author_key", F.lower(F.trim("author")))
        .groupBy("author_key")
        .agg(
            F.first("author").alias("author"),
            F.countDistinct("model_id").alias("model_count"),
        )
        .select("author_key", "author", "model_count")
    )


# ---------- fact ----------

def build_fact_models(models, licenses, dim_license):
    """Map each model's license key into the dimension. Keys absent from the
    dimension (rejected licenses) fall back to '__unknown__', so the foreign
    key always resolves."""
    dim_keys = dim_license.select(F.col("license_key").alias("dim_key"))

    model_license = (
        licenses.select("model_id", "license_key")
        .join(dim_keys, F.col("license_key") == F.col("dim_key"), "left")
        .select(
            "model_id",
            F.when(F.col("dim_key").isNotNull(), F.col("license_key"))
            .otherwise(F.lit(UNKNOWN_LICENSE))
            .alias("license_key"),
        )
    )

    return (
        models
        .withColumn("author_key", F.lower(F.trim("author")))
        .join(model_license, "model_id", "left")
        .withColumn("license_key", F.coalesce("license_key", F.lit(UNKNOWN_LICENSE)))
        .withColumn(
            "serialization_risk",
            F.col("has_pickle_weights") & ~F.col("has_safetensors"),
        )
        .select(
            "model_id",
            "author_key",
            "license_key",
            "is_private",
            "is_gated",
            "gate_type",
            "has_safetensors",
            "has_pickle_weights",
            "serialization_risk",
            "downloads",
            "downloads_all_time",
            "likes",
            "created_at",
            "last_modified",
        )
    )


# ---------- lineage bridge ----------

def build_bridge(edges, licenses):
    """Closure over model-to-model edges (dataset edges are excluded).

    Iterative breadth-first walk. Each row is (model_id, ancestor_id, hop_depth).
    A row whose new ancestor already appears on its path gets has_cycle = true
    and is not expanded further. Rows that reach MAX_DEPTH while the ancestor
    still has parents get truncated = true.
    """
    model_edges = (
        edges.filter(F.col("relation_type") != "dataset")
        .select("child_id", "parent_id")
    )
    children = model_edges.select(F.col("child_id").alias("child_key")).distinct()

    frontier = model_edges.select(
        F.col("child_id").alias("model_id"),
        F.col("parent_id").alias("ancestor_id"),
        F.lit(1).alias("hop_depth"),
        F.array("child_id", "parent_id").alias("path"),
        F.lit(False).alias("has_cycle"),
        F.lit(False).alias("truncated"),
    )

    closure = frontier
    current = frontier

    for depth in range(2, MAX_DEPTH + 1):
        if current.limit(1).count() == 0:
            break

        nxt = (
            current.alias("f")
            .join(model_edges.alias("e"), F.col("f.ancestor_id") == F.col("e.child_id"))
            .join(children, F.col("e.parent_id") == F.col("child_key"), "left")
            .select(
                F.col("f.model_id").alias("model_id"),
                F.col("e.parent_id").alias("ancestor_id"),
                F.lit(depth).alias("hop_depth"),
                F.concat(F.col("f.path"), F.array(F.col("e.parent_id"))).alias("path"),
                F.array_contains(F.col("f.path"), F.col("e.parent_id")).alias("has_cycle"),
                (
                    F.col("child_key").isNotNull()
                    & F.lit(depth == MAX_DEPTH)
                    & ~F.array_contains(F.col("f.path"), F.col("e.parent_id"))
                ).alias("truncated"),
            )
        )

        closure = closure.unionByName(nxt)
        current = nxt.filter(~F.col("has_cycle"))

    # Reduce to the grain (model_id, ancestor_id, hop_depth). The same ancestor
    # can be reached by more than one path at the same depth.
    grain = (
        closure.groupBy("model_id", "ancestor_id", "hop_depth")
        .agg(F.max("has_cycle").alias("has_cycle"), F.max("truncated").alias("truncated"))
    )

    buckets = licenses.select(
        F.col("model_id").alias("bkey"), F.col("policy_bucket").alias("bucket")
    )
    model_bucket = buckets.select(
        F.col("bkey").alias("model_id"), F.col("bucket").alias("model_bucket")
    )
    ancestor_bucket = buckets.select(
        F.col("bkey").alias("ancestor_id"), F.col("bucket").alias("ancestor_bucket")
    )

    return (
        grain
        .join(model_bucket, "model_id", "left")
        .join(ancestor_bucket, "ancestor_id", "left")
        .withColumn(
            "has_license_conflict",
            (F.col("model_bucket") == "permissive")
            & F.col("ancestor_bucket").isin(RESTRICTED_BUCKETS),
        )
        .select(
            "model_id",
            "ancestor_id",
            "hop_depth",
            "model_bucket",
            "ancestor_bucket",
            "has_cycle",
            "truncated",
            "has_license_conflict",
        )
    )


# ---------- daily snapshot ----------

def merge_daily_metrics(spark, models, run_date):
    """One snapshot per model per run date. Rerunning on the same day updates
    that day's rows instead of adding new ones. Day-over-day deltas need several
    snapshots, so they are not computed here."""
    snapshot = models.select(
        F.lit(run_date.isoformat()).cast("date").alias("snapshot_date"),
        "model_id",
        F.col("downloads").alias("downloads_30d"),
        "downloads_all_time",
        "likes",
    )

    path = gold_path("fact_model_daily_metrics")
    if DeltaTable.isDeltaTable(spark, path):
        (
            DeltaTable.forPath(spark, path).alias("t")
            .merge(
                snapshot.alias("s"),
                "t.snapshot_date = s.snapshot_date AND t.model_id = s.model_id",
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        snapshot.write.format("delta").mode("overwrite").save(path)


# ---------- reports ----------

def write_report(df, name):
    path = os.path.join(REPORT_ROOT, name)
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(path)
    return path


def build_serialization_report(fact):
    return (
        fact.filter(F.col("serialization_risk"))
        .select("model_id", "author_key", "license_key", "downloads", "downloads_all_time", "likes")
        .orderBy(F.desc("downloads"))
    )


def build_license_conflict_report(bridge):
    return (
        bridge.filter(F.col("has_license_conflict"))
        .select("model_id", "ancestor_id", "hop_depth", "model_bucket", "ancestor_bucket")
        .orderBy("model_id", "hop_depth")
    )


# ---------- verification printout ----------

def print_summary(spark, dim_license, dim_author, fact, bridge):
    def dup(df, keys):
        return df.count() - df.select(*keys).distinct().count()

    orphan_license = fact.join(
        dim_license.select("license_key").withColumnRenamed("license_key", "dk"),
        F.col("license_key") == F.col("dk"), "left_anti",
    ).count()
    orphan_author = fact.filter(F.col("author_key").isNotNull()).join(
        dim_author.select("author_key").withColumnRenamed("author_key", "ak"),
        F.col("author_key") == F.col("ak"), "left_anti",
    ).count()

    print("\n=== Gold summary ===")
    print(f"dim_license_policy rows:       {dim_license.count()}  duplicates: {dup(dim_license, ['license_key'])}")
    print(f"dim_author rows:               {dim_author.count()}  duplicates: {dup(dim_author, ['author_key'])}")
    print(f"fact_models rows:              {fact.count()}  duplicates: {dup(fact, ['model_id'])}")
    print(f"fact license keys not in dim:  {orphan_license}")
    print(f"fact author keys not in dim:   {orphan_author}")
    print(f"bridge rows:                   {bridge.count()}  duplicates: {dup(bridge, ['model_id', 'ancestor_id', 'hop_depth'])}")
    print(f"bridge rows truncated:         {bridge.filter(F.col('truncated')).count()}")
    print(f"bridge rows with cycle:        {bridge.filter(F.col('has_cycle')).count()}")
    print(f"serialization-risk models:     {fact.filter(F.col('serialization_risk')).count()}")
    print(f"license-conflict paths:        {bridge.filter(F.col('has_license_conflict')).count()}")


def main():
    spark = build_spark()
    print("Spark version:", spark.version)

    models = read_silver(spark, "models")
    licenses = read_silver(spark, "model_licenses")
    edges = read_silver(spark, "model_lineage_edges")

    dim_license = build_dim_license_policy(spark)
    dim_author = build_dim_author(models)
    fact = build_fact_models(models, licenses, dim_license)
    bridge = build_bridge(edges, licenses)

    overwrite(dim_license, "dim_license_policy")
    overwrite(dim_author, "dim_author")
    overwrite(fact, "fact_models")
    overwrite(bridge, "bridge_model_lineage")

    run_date = datetime.now(UTC).date()
    merge_daily_metrics(spark, models, run_date)

    serial_path = write_report(build_serialization_report(fact), "serialization_risk")
    conflict_path = write_report(build_license_conflict_report(bridge), "license_conflicts")
    print(f"\nReport written: {serial_path}")
    print(f"Report written: {conflict_path}")

    print_summary(spark, dim_license, dim_author, fact, bridge)

    spark.stop()


if __name__ == "__main__":
    main()