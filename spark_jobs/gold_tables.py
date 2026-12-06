# File: spark_jobs/gold_tables.py
# Purpose: Builds the Gold layer from Silver: dimensions, the models fact, the lineage bridge, the daily metrics snapshot, and two CSV reports.
# Contents: Path helpers, read/write helpers, build_dim_license_policy(), build_dim_author(), build_fact_models(), build_bridge(), merge_daily_metrics(), write_report(), build_serialization_report(), build_license_conflict_report(), print_summary(), main().
# Depends on: delta (DeltaTable), pyspark.sql.functions, spark_jobs.silver_model_licenses (build_spark), and the Silver Delta tables under data/silver.
# Used by: The Makefile target gold (direct build). The gated build in scripts/gates/gold_gate.py runs this module with GOLD_ROOT pointed at staging.

"""
Gold layer (Spark + Delta), built from Silver and config/license_mapping.csv.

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

# Root of the Silver Delta tables.
SILVER_ROOT = os.path.join("data", "silver")

# Root of the Gold tables. The gate sets GOLD_ROOT to a staging folder.
GOLD_ROOT = os.environ.get("GOLD_ROOT", os.path.join("data", "gold"))

# Folder for the CSV reports.
REPORT_ROOT = os.path.join(GOLD_ROOT, "reports")

# License mapping file. See the notes below: the file on disk is licence_mapping.csv.
LICENSE_MAPPING = os.path.join("config", "license_mapping.csv")

# Maximum lineage depth the bridge walks.
MAX_DEPTH = 25

# License key used when a model's license is missing or was rejected.
UNKNOWN_LICENSE = "__unknown__"

# Policy buckets that count as restricted for the license-conflict check.
RESTRICTED_BUCKETS = ["copyleft", "non_commercial", "custom_restricted"]

# Policy buckets that allow commercial use.
COMMERCIAL_BUCKETS = ["permissive", "copyleft"]


def silver_path(name):
    """Return the path of a Silver table.

    Args:
        name: Silver table folder name, for example "models".

    Returns:
        Path under SILVER_ROOT.
    """
    return os.path.join(SILVER_ROOT, name)


def gold_path(name):
    """Return the path of a Gold table.

    Args:
        name: Gold table folder name, for example "fact_models".

    Returns:
        Path under GOLD_ROOT.
    """
    return os.path.join(GOLD_ROOT, name)


def read_silver(spark, name):
    """Read a Silver Delta table.

    Args:
        spark: Active SparkSession.
        name: Silver table folder name.

    Returns:
        A Spark DataFrame.
    """
    return spark.read.format("delta").load(silver_path(name))


def overwrite(df, name):
    """Write a DataFrame to a Gold Delta table, replacing its contents and schema.

    Args:
        df: DataFrame to write.
        name: Gold table folder name.
    """
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(gold_path(name))
    )


def read_license_mapping(spark):
    """Read the license mapping CSV and normalize its keys.

    Args:
        spark: Active SparkSession.

    Returns:
        A DataFrame with columns license_key (lowercased, trimmed) and policy_bucket.
        Duplicate license keys are dropped, keeping one row per key.
    """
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
    """Build the license policy dimension, including the '__unknown__' row.

    Args:
        spark: Active SparkSession.

    Returns:
        A DataFrame with license_key, policy_bucket, allows_commercial_use, is_copyleft,
        and risk_tier.
    """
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
    """Build the author dimension from the Silver models table.

    Args:
        models: Silver models DataFrame.

    Returns:
        A DataFrame with author_key, author (first spelling seen), and model_count.
        Models with no author are excluded.
    """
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
    """Build the models fact: one row per model with its license, author, and format fields.

    Map each model's license key into the dimension. Keys absent from the
    dimension (rejected licenses) fall back to '__unknown__', so the foreign
    key always resolves.

    Args:
        models: Silver models DataFrame.
        licenses: Silver model_licenses DataFrame.
        dim_license: Output of build_dim_license_policy().

    Returns:
        A DataFrame with one row per model, including serialization_risk
        (has pickle weights and no safetensors).
    """
    dim_keys = dim_license.select(F.col("license_key").alias("dim_key"))

    # Keep only license keys that exist in the dimension; anything else becomes unknown.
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
        # Models with no license row get the unknown key.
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
    """Build the lineage closure: every model-to-ancestor pair with its hop depth.

    Iterative breadth-first walk. Each row is (model_id, ancestor_id, hop_depth).
    A row whose new ancestor already appears on its path gets has_cycle = true
    and is not expanded further. Rows that reach MAX_DEPTH while the ancestor
    still has parents get truncated = true. Dataset edges are not walked.

    Args:
        edges: Silver model_lineage_edges DataFrame.
        licenses: Silver model_licenses DataFrame, used to attach policy buckets.

    Returns:
        A DataFrame at the grain (model_id, ancestor_id, hop_depth) with
        has_license_conflict set when a permissive model has a restricted ancestor.
    """
    model_edges = (
        edges.filter(F.col("relation_type") != "dataset")
        .select("child_id", "parent_id")
    )
    # Set of model IDs that have at least one parent. Used to decide truncation.
    children = model_edges.select(F.col("child_id").alias("child_key")).distinct()

    # Depth 1: the direct parents of each model.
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

    # Each pass adds the next level of ancestors.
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
        # Paths that hit a cycle are not expanded further.
        current = nxt.filter(~F.col("has_cycle"))

    # Reduce to the grain (model_id, ancestor_id, hop_depth). The same ancestor
    # can be reached by more than one path at the same depth.
    grain = (
        closure.groupBy("model_id", "ancestor_id", "hop_depth")
        .agg(F.max("has_cycle").alias("has_cycle"), F.max("truncated").alias("truncated"))
    )

    # Attach each model's and each ancestor's policy bucket.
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
    """Write today's metrics snapshot, merging on (snapshot_date, model_id).

    Rerunning on the same day updates that day's rows instead of adding new ones.
    Day-over-day deltas need several snapshots, so they are not computed here.

    Args:
        spark: Active SparkSession.
        models: Silver models DataFrame.
        run_date: datetime.date for the snapshot.
    """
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
        # First run: create the table.
        snapshot.write.format("delta").mode("overwrite").save(path)


# ---------- reports ----------

def write_report(df, name):
    """Write a DataFrame as a single-part CSV folder under REPORT_ROOT.

    Args:
        df: DataFrame to write.
        name: Report folder name.

    Returns:
        The path of the report folder.
    """
    path = os.path.join(REPORT_ROOT, name)
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(path)
    return path


def build_serialization_report(fact):
    """Select pickle-only models, sorted by downloads, highest first.

    Args:
        fact: Output of build_fact_models().

    Returns:
        A DataFrame for the serialization_risk report.
    """
    return (
        fact.filter(F.col("serialization_risk"))
        .select("model_id", "author_key", "license_key", "downloads", "downloads_all_time", "likes")
        .orderBy(F.desc("downloads"))
    )


def build_license_conflict_report(bridge):
    """Select lineage paths with a license conflict, sorted by model and depth.

    Args:
        bridge: Output of build_bridge().

    Returns:
        A DataFrame for the license_conflicts report.
    """
    return (
        bridge.filter(F.col("has_license_conflict"))
        .select("model_id", "ancestor_id", "hop_depth", "model_bucket", "ancestor_bucket")
        .orderBy("model_id", "hop_depth")
    )


# ---------- verification printout ----------

def print_summary(spark, dim_license, dim_author, fact, bridge):
    """Print row counts, duplicate counts, orphan keys, and flag counts for the Gold tables.

    Args:
        spark: Active SparkSession. Not used in the body; kept for a consistent signature.
        dim_license: License policy dimension DataFrame.
        dim_author: Author dimension DataFrame.
        fact: Models fact DataFrame.
        bridge: Lineage bridge DataFrame.
    """
    def dup(df, keys):
        """Return the number of rows that repeat an existing key combination."""
        return df.count() - df.select(*keys).distinct().count()

    # Foreign keys in fact_models that have no matching dimension row.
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
    """Build all Gold tables and reports from Silver, then print the summary.

    Order: dimensions and fact, then the bridge, then the four overwrites, then the daily
    metrics merge, then the two reports. Stops the Spark session at the end.
    """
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