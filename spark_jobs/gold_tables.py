# File: spark_jobs/gold_tables.py
# Purpose: Builds the Gold layer from Silver: dimensions, the models fact, the lineage bridge, the daily metrics snapshot, and two CSV reports.
# Contents: Path helpers, read/write helpers, build_dim_license_policy(), build_dim_author(), build_fact_models(), build_bridge(), merge_daily_metrics(), write_report(), build_serialization_report(), build_license_conflict_report(), print_summary(), main().
# Depends on: delta (DeltaTable), pyspark.sql.functions, spark_jobs.silver_model_licenses (build_spark), and the Silver Delta tables under data/silver.
# Used by: The Makefile target gold (direct build). The gated build in scripts/gates/gold_gate.py runs this module with GOLD_ROOT pointed at staging.

"""
Gold layer (Spark + Delta), built incrementally from Silver Delta Change Data Feed.

Part 1: dimensions. dim_license_policy is rebuilt from the mapping CSV on every run
(small, deterministic). dim_author is merged per author_key from Silver CDF, with
SCD Type 2 history (see merge_dim_author).

Run from the project root: python -m spark_jobs.gold_tables
"""

import os
import json
from datetime import UTC, datetime

from delta import DeltaTable
from pyspark.sql import functions as F

from spark_jobs.common import delta_utils
from config.settings import GOLD_DELTA_ROOT, SILVER_DELTA_ROOT
from spark_jobs.common import cdf
from spark_jobs.common.session import build_spark
from ingestion.state_store import get_gold_watermark

# Root of the Silver Delta tables (S3).
SILVER_ROOT = SILVER_DELTA_ROOT

# Root of the Gold Delta tables. The gate points GOLD_DELTA_ROOT at staging.
GOLD_ROOT = os.environ.get("GOLD_DELTA_ROOT", GOLD_DELTA_ROOT)

# License mapping file, relative to the project root.
LICENSE_MAPPING = "config/license_mapping.csv"

# Maximum lineage depth the bridge walks.
MAX_DEPTH = 25

# License key used when a model's license is missing or was rejected.
UNKNOWN_LICENSE = "__unknown__"

# Policy buckets that count as restricted for the license-conflict check.
RESTRICTED_BUCKETS = ["copyleft", "non_commercial", "custom_restricted"]

# Policy buckets that allow commercial use.
COMMERCIAL_BUCKETS = ["permissive", "copyleft"]

# Watermark names in gold_watermarks.
DIM_AUTHOR_NAME = "gold.dim_author"
DIM_LICENSE_NAME = "gold.dim_license_policy"

FACT_NAME = "gold.fact_models"
LICENSES_NAME = "gold.fact_models.licenses"
BRIDGE_KEY = ["model_id", "ancestor_id", "hop_depth"]

REPORT_NAMES = {"serialization_risk", "license_conflicts"}


def silver_path(name):
    """Return the URI of a Silver table under SILVER_ROOT."""
    return f"{SILVER_ROOT.rstrip('/')}/{name}"


def gold_path(name):
    """Return the URI of a Gold table under GOLD_ROOT."""
    return f"{GOLD_ROOT.rstrip('/')}/{name}"


def read_silver(spark, name):
    """Read a Silver Delta table.

    Args:
        spark: Active SparkSession.
        name: Silver table folder name.

    Returns:
        A Spark DataFrame.
    """
    return spark.read.format("delta").load(silver_path(name))

def read_silver_at(spark, name, version):
    """Read a Silver Delta table at a pinned version, so one run sees one consistent input."""
    return (
        spark.read.format("delta")
        .option("versionAsOf", version)
        .load(silver_path(name))
    )

def read_dim_author(spark):
    """Read the current (open) rows of dim_author, for the summary printout."""
    return spark.read.format("delta").load(gold_path("dim_author")).filter("is_current = true")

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

def changed_model_ids(spark, table, watermark, end_version):
    """Return the model_ids changed in one Silver table between two versions, or None if no CDF is needed.

    Args:
        spark: Active SparkSession.
        table: Silver table folder name, for example "models".
        watermark: Last processed Silver version for this consumer, or None for a first run.
        end_version: Pinned Silver version for this run.

    Returns:
        A DataFrame with one column model_id, or None when every row must be treated as changed.
    """
    if watermark is None:
        return None
    changes = cdf.read_cdf(spark, silver_path(table), watermark, end_version)
    if changes is None:
        return spark.createDataFrame([], "model_id string")
    return changes.select("model_id").distinct()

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

AUTHOR_TRACKED_COLS = ["author"]
DIM_AUTHOR_SCHEMA_COLS = ["author_key", "author", "model_count", "valid_from", "valid_to", "is_current", "author_hash"]

def author_snapshot(models):
    """Return the current author state from silver.models: one row per author_key.

    Args:
        models: Silver models DataFrame (full or changed-subset).

    Returns:
        author_key, author, model_count, and author_hash over the tracked attributes.
    """
    base = build_dim_author(models)
    return base.withColumn(
        "author_hash", F.sha2(F.concat_ws("|", *AUTHOR_TRACKED_COLS), 256)
    )


def merge_dim_author(spark, models_changed, models_all, run_ts):
    """Apply SCD Type 2 to dim_author for the authors touched by changed models.

    For each author_key whose tracked attributes changed, the open row is closed
    (valid_to = run_ts, is_current = false) and a new open row is inserted.
    Unchanged authors are not touched. Rerunning with the same inputs is a no-op.

    Args:
        spark: Active SparkSession.
        models_changed: Silver models rows that changed since the watermark.
        models_all: Full Silver models table, used to compute the current author state.
        run_ts: Timestamp for valid_from and valid_to of this run.
    """
    path = gold_path("dim_author")
    current = author_snapshot(models_all)
    touched_keys = author_snapshot(models_changed).select("author_key").distinct()
    incoming = current.join(touched_keys, "author_key", "left_semi") \
        .withColumn("valid_from", F.lit(run_ts).cast("timestamp")) \
        .withColumn("valid_to", F.lit(None).cast("timestamp")) \
        .withColumn("is_current", F.lit(True))

    if not DeltaTable.isDeltaTable(spark, path):
        (incoming.select(*DIM_AUTHOR_SCHEMA_COLS).write.format("delta")
         .option("delta.enableChangeDataFeed", "true")
         .mode("overwrite").save(path))
        return

    target = DeltaTable.forPath(spark, path)
    open_rows = spark.read.format("delta").load(path).filter("is_current = true")
    changed = (
        incoming.alias("n")
        .join(open_rows.alias("o"), F.col("n.author_key") == F.col("o.author_key"))
        .filter(F.col("n.author_hash") != F.col("o.author_hash"))
        .select(F.col("n.author_key").alias("author_key"))
    )
    close_keys = changed.select("author_key").distinct()
    # New open rows for changed authors and for authors not yet in the dimension.
    to_insert = incoming.join(
        open_rows.select("author_key", "author_hash"), ["author_key", "author_hash"], "left_anti"
    )

    (
        target.alias("t")
        .merge(close_keys.alias("c"), "t.author_key = c.author_key AND t.is_current = true")
        .whenMatchedUpdate(set={"valid_to": F.lit(run_ts).cast("timestamp"), "is_current": F.lit(False)})
        .execute()
    )
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(to_insert.select(*DIM_AUTHOR_SCHEMA_COLS).alias("s"),
               "t.author_key = s.author_key AND t.valid_from = s.valid_from")
        .whenNotMatchedInsertAll()
        .execute()
    )


# ---------- fact ----------

def merge_fact_models(spark, fact_rows, model_ids):
    """MERGE fact rows on model_id. Rows for models not in the change set are untouched.

    On the first run (model_ids None) the table is created from all rows. Later runs
    delete only fact rows whose model is in the change set but missing from fact_rows,
    which happens when a model is removed from Silver.

    Args:
        spark: Active SparkSession.
        fact_rows: Output of build_fact_subset().
        model_ids: DataFrame of changed model_ids, or None for a full load.
    """
    path = gold_path("fact_models")
    if model_ids is None or not DeltaTable.isDeltaTable(spark, path):
        (fact_rows.write.format("delta")
         .option("delta.enableChangeDataFeed", "true")
         .option("overwriteSchema", "true")
         .mode("overwrite").save(path))
        return
    delta_utils.merge_scoped(
        spark, path, fact_rows,
        key_cols=["model_id"],
        scope_df=model_ids, scope_col="model_id",
    )

def build_fact_subset(models, licenses, dim_license, model_ids):
    """Build fact rows only for the given model_ids. model_ids None means all models."""
    if model_ids is not None:
        models = models.join(model_ids, "model_id", "left_semi")
        licenses = licenses.join(model_ids, "model_id", "left_semi")
    return build_fact_models(models, licenses, dim_license)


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

def merge_bridge(spark, bridge_rows):
    """Write the full lineage closure as a keyed MERGE on the bridge grain.

    Rows present in the new closure are updated or inserted. Rows in the table that
    are absent from the new closure are deleted, so removed lineage disappears.
    This is a full recompute of the closure, merged rather than overwritten, so
    Delta history records exactly which closure rows changed.

    Args:
        spark: Active SparkSession.
        bridge_rows: Output of build_bridge(), already materialized.
    """
    path = gold_path("bridge_model_lineage")
    if not DeltaTable.isDeltaTable(spark, path):
        (bridge_rows.write.format("delta")
         .option("delta.enableChangeDataFeed", "true")
         .mode("overwrite").save(path))
        return

    join = " AND ".join(f"t.{k} = s.{k}" for k in BRIDGE_KEY)
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(bridge_rows.alias("s"), join)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete()
        .execute()
    )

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

def report_path(name):
    """Return the URI of a report table under GOLD_ROOT/reports."""
    return f"{GOLD_ROOT.rstrip('/')}/reports/{name}"



def write_report(df, name):
    """Overwrite a report as a Delta table under GOLD_ROOT/reports.

    Reports are derived from the current fact and bridge, so they are fully
    rewritten each run rather than merged.

    Args:
        df: Report DataFrame.
        name: Report table name, one of REPORT_NAMES.

    Returns:
        The URI of the report table.
    """
    if name not in REPORT_NAMES:
        raise ValueError(f"unknown report: {name}")
    path = report_path(name)
    (df.write.format("delta")
     .option("overwriteSchema", "true")
     .mode("overwrite")
     .save(path))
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
    """Build Gold. Part 2: dimensions and facts are incremental; the bridge and reports rebuild."""
    spark = build_spark("gold-build")
    print("Spark version:", spark.version)

    pinned = os.environ.get("GOLD_PINNED_SILVER")
    if pinned:
        v = json.loads(pinned)
        v_models, v_licenses, v_edges = v["models"], v["model_licenses"], v["model_lineage_edges"]
    else:
        v_models = cdf.latest_version(spark, silver_path("models"))
        v_licenses = cdf.latest_version(spark, silver_path("model_licenses"))
        v_edges = cdf.latest_version(spark, silver_path("model_lineage_edges"))
    
    models = read_silver_at(spark, "models", v_models)
    licenses = read_silver_at(spark, "model_licenses", v_licenses)
    edges = read_silver_at(spark, "model_lineage_edges", v_edges)

    run_ts = datetime.now(UTC)

    # Dimension authors: changes to silver.models.
    author_last = get_gold_watermark(DIM_AUTHOR_NAME)
    author_changed = changed_model_ids(spark, "models", author_last, v_models)
    models_changed = models if author_changed is None else models.join(author_changed, "model_id", "left_semi")
    dim_license = build_dim_license_policy(spark)
    merge_dim_author(spark, models_changed, models, run_ts)

    # Fact: models changed, or licenses changed.
    fact_last = get_gold_watermark(FACT_NAME)
    lic_last = get_gold_watermark(LICENSES_NAME)
    m_ids = changed_model_ids(spark, "models", fact_last, v_models)
    l_ids = changed_model_ids(spark, "model_licenses", lic_last, v_licenses)
    if m_ids is None or l_ids is None:
        fact_scope = None
    else:
        fact_scope = m_ids.union(l_ids).distinct()

    fact_rows = build_fact_subset(models, licenses, dim_license, fact_scope)
    merge_fact_models(spark, fact_rows, fact_scope)

    # Bridge and reports: full rebuild for now (Part 3 and Part 4).
    bridge = delta_utils.materialize(spark, build_bridge(edges, licenses))
    overwrite(dim_license, "dim_license_policy")
    merge_bridge(spark, bridge)
    merge_daily_metrics(spark, models, run_ts.date())

    fact_all = spark.read.format("delta").load(gold_path("fact_models"))
    serial_path = write_report(build_serialization_report(fact_all), "serialization_risk")
    conflict_path = write_report(build_license_conflict_report(bridge), "license_conflicts")
    print(f"Report written: {serial_path}")
    print(f"Report written: {conflict_path}")
    print_summary(spark, dim_license, read_dim_author(spark), fact_all, bridge)

    spark.stop()

if __name__ == "__main__":
    main()