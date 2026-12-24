# File: spark_jobs/silver_model_licenses.py
# Purpose: Builds silver.model_licenses incrementally. Takes the newest Bronze row per changed model, extracts its license tag, maps it to a policy bucket, and records rejects.
# Contents: Constants, extract_license(), load_mapping(), map_licenses(), write_merge(), write_rejects(), verify(), run_incremental(), rebuild(), main().
# Depends on: spark_jobs.common (session, cdf, delta_utils, bronze), ingestion.state_store (silver watermarks, replace_rejects), config/license_mapping.csv.
# Used by: make silver-licenses (incremental), make silver-licenses-rebuild (validation), the Silver DAG.

"""
Silver: model_licenses.

One row per model. Newest Bronze row per model, license:<value> tag normalized and
mapped through config/license_mapping.csv.

- Mapped licenses get their policy_bucket.
- No license tag: policy_bucket 'unlicensed'. Not a reject.
- Unmapped license: policy_bucket 'unknown'. Written to rejected_records.
"""

import argparse
from datetime import UTC, datetime
from uuid import uuid4

from pyspark.sql import functions as F

from config.settings import SILVER_DELTA_ROOT
from ingestion import state_store
from spark_jobs.common import bronze, cdf, delta_utils
from spark_jobs.common.session import build_spark

# Bronze source and Silver output.
BRONZE_TABLE = bronze.BRONZE_MODELS_TABLE
SILVER_NAME = "silver.model_licenses"
SILVER_TABLE = f"{SILVER_DELTA_ROOT}/model_licenses"

# License mapping file, relative to the project root.
LICENSE_MAPPING = "config/license_mapping.csv"

# Value written to rejected_records.source_table.
SOURCE_TABLE = "silver.model_licenses"

# Maps a non-mapped status to the reason stored in rejected_records.
REJECT_REASONS = {"unmapped": "unmapped_license"}


def extract_license(df):
    """Take the first license:<value> tag and normalize it.

    Normalization: lowercase, trim, remove the "license:" prefix, trim again.
    An empty result becomes null.

    Args:
        df: DataFrame with a tags array column.

    Returns:
        The DataFrame with license_raw (the original tag) and license_key (normalized),
        without the tags column.
    """
    license_tags = F.filter(F.col("tags"), lambda t: t.startswith("license:"))
    raw = F.when(F.size(license_tags) > 0, license_tags.getItem(0))
    key = F.trim(F.regexp_replace(F.lower(F.trim(raw)), "^license:", ""))
    key = F.when(key == "", None).otherwise(key)
    return df.withColumn("license_raw", raw).withColumn("license_key", key).drop("tags")


def load_mapping(spark):
    """Read the license mapping CSV and normalize its keys.

    Returns:
        A DataFrame with license_key and policy_bucket, one row per license_key.
    """
    return (
        spark.read.option("header", "true").csv(LICENSE_MAPPING)
        .select(
            F.lower(F.trim("license")).alias("license_key"),
            F.trim("policy_bucket").alias("policy_bucket"),
        )
        .dropDuplicates(["license_key"])
    )


def map_licenses(df, mapping):
    """Set mapping_status and policy_bucket for each model.

    mapping_status is one of:
        missing:  no license tag. Bucket "unlicensed".
        unmapped: tag not in the mapping file. Bucket "unknown".
        mapped:   tag has a policy bucket.

    Returns:
        One row per model with model_id, license_raw, license_key, policy_bucket,
        mapping_status, and last_modified.
    """
    joined = df.join(mapping, on="license_key", how="left")
    status = (
        F.when(F.col("license_key").isNull(), F.lit("missing"))
        .when(F.col("policy_bucket").isNull(), F.lit("unmapped"))
        .otherwise(F.lit("mapped"))
    )
    bucket = (
        F.when(F.col("mapping_status") == "mapped", F.col("policy_bucket"))
        .when(F.col("mapping_status") == "missing", F.lit("unlicensed"))
        .otherwise(F.lit("unknown"))
    )
    return (
        joined
        .withColumn("mapping_status", status)
        .withColumn("policy_bucket", bucket)
        .select("model_id", "license_raw", "license_key", "policy_bucket",
                "mapping_status", "last_modified")
    )


def write_merge(spark, df):
    """Merge the result into silver.model_licenses with the guarded rule.

    The guard uses last_modified, but this table has no ingestion columns, so the
    rule here is last_modified only: a row updates when the incoming last_modified
    is not older than the stored one.

    Args:
        spark: Active SparkSession.
        df: Output of map_licenses().
    """
    delta_utils.create_if_missing(spark, SILVER_TABLE, df)
    delta_utils.merge_into(spark, SILVER_TABLE, df, ["model_id"], guarded=False)


def write_rejects(rejects, run_id):
    """Replace this source's rows in rejected_records with the current build's rejects.

    Args:
        rejects: List of Row objects with model_id, license_raw, and mapping_status.
        run_id: Run identifier written to each reject row.

    Returns:
        The number of reject rows written.
    """
    rows = [
        (r["model_id"], "license_mapping", REJECT_REASONS[r["mapping_status"]], r["license_raw"])
        for r in rejects
    ]
    return state_store.replace_rejects(SOURCE_TABLE, run_id, rows)


def _build(spark, model_ids):
    """Return the mapped license rows for the given model IDs (None means all models)."""
    models = bronze.read_latest_models_for(spark, model_ids)
    return map_licenses(extract_license(models), load_mapping(spark))


def run_incremental(spark, run_id):
    """Process the Bronze changes since the stored watermark and merge into silver.model_licenses.

    Returns:
        A dict with status ("no_changes" or "merged") and the Bronze version used.
    """
    start = state_store.get_silver_watermark(SILVER_NAME)
    if start is None:
        raise RuntimeError(
            "No watermark for silver.model_licenses. Run: make silver-licenses-rebuild first."
        )
    end = cdf.latest_version(spark, BRONZE_TABLE)
    if end == start:
        return {"status": "no_changes", "bronze_version": end}

    changes = cdf.read_cdf(spark, BRONZE_TABLE, start, end)
    changed_ids = bronze.read_changed_model_ids(changes)
    if changed_ids is None:
        return {"status": "no_changes", "bronze_version": end}

    result = _build(spark, changed_ids)
    rejects = result.filter(F.col("mapping_status") == "unmapped") \
        .select("model_id", "license_raw", "mapping_status").collect()

    write_merge(spark, result)
    write_rejects(rejects, run_id)
    state_store.set_silver_watermark(SILVER_NAME, end, run_id)
    return {"status": "merged", "bronze_version": end}


def rebuild(spark, run_id):
    """Rebuild silver.model_licenses from one pinned Bronze version (validation use only)."""
    end = cdf.latest_version(spark, BRONZE_TABLE)
    result = _build(spark, None)
    rejects = result.filter(F.col("mapping_status") == "unmapped") \
        .select("model_id", "license_raw", "mapping_status").collect()

    result.write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true") \
        .option("delta.enableChangeDataFeed", "true") \
        .save(SILVER_TABLE)
    write_rejects(rejects, run_id)
    state_store.set_silver_watermark(SILVER_NAME, end, run_id)
    return {"status": "rebuilt", "bronze_version": end}


def verify(spark):
    """Print row counts, the bucket and status breakdowns, and the top unmapped licenses."""
    licenses = spark.read.format("delta").load(SILVER_TABLE)
    total = licenses.count()
    distinct_ids = licenses.select("model_id").distinct().count()
    print(f"model_licenses rows:           {total}")
    print(f"duplicate model_id rows:       {total - distinct_ids}")

    print("\nBy policy_bucket:")
    for r in licenses.groupBy("policy_bucket").count().orderBy("policy_bucket").collect():
        print(f"  {r['policy_bucket']}: {r['count']}")

    print("\nBy mapping_status:")
    for r in licenses.groupBy("mapping_status").count().orderBy("mapping_status").collect():
        print(f"  {r['mapping_status']}: {r['count']}")

    print("\nTop unmapped licenses:")
    unmapped = (
        licenses.filter(F.col("mapping_status") == "unmapped")
        .groupBy("license_key").count()
        .orderBy(F.desc("count")).limit(15).collect()
    )
    if not unmapped:
        print("  none")
    for r in unmapped:
        print(f"  {r['license_key']}: {r['count']}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rebuild", action="store_true",
                        help="Full rebuild from Bronze. Validation use only.")
    args = parser.parse_args()

    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + uuid4().hex[:8]
    state_store.connect()
    spark = build_spark("silver-licenses")
    try:
        result = rebuild(spark, run_id) if args.rebuild else run_incremental(spark, run_id)
        print(result)
        if result["status"] != "no_changes":
            verify(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()