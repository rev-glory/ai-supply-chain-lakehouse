# File: scripts/checks/check_silver_model_licenses.py
# Purpose: Checks silver.model_licenses against Bronze, the license mapping CSV, and the rejected_records table. Prints PASS or FAIL per check and exits non-zero on failure.
# Contents: Path constants, record(), build_spark(), load_mapping(), newest_bronze_tags(), expected_license(), one check_* function per rule, main().
# Depends on: delta, pyspark.sql, config.settings (STATE_DB_PATH), config/license_mapping.csv, data/bronze/hf_models, data/silver/model_licenses and data/silver/models, and the rejected_records table in the state database.
# Used by: The Makefile target silver-check-licenses, which is part of silver-check.

"""
Checks silver.model_licenses against Bronze, the mapping CSV, and the
rejected_records table. Prints PASS/FAIL per check and exits non-zero on failure.

Run from the project root: python -m scripts.checks.check_silver_model_licenses
"""

import csv
import glob
import gzip
import json
import os
import sqlite3
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from config.settings import STATE_DB_PATH

# Bronze source for model records.
BRONZE_MODELS = os.path.join("data", "bronze", "hf_models")

# Silver table under test.
SILVER_LICENSES = os.path.join("data", "silver", "model_licenses")

# Silver models table, used for the row-count comparison.
SILVER_MODELS = os.path.join("data", "silver", "models")

# License mapping file. Note: the file on disk is licence_mapping.csv. See the notes below.
LICENSE_MAPPING = os.path.join("config", "license_mapping.csv")

# Value of rejected_records.source_table for this table.
SOURCE_TABLE = "silver.model_licenses"

# Every policy bucket the table may contain.
VALID_BUCKETS = {"permissive", "copyleft", "non_commercial", "custom_restricted", "unlicensed", "unknown"}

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
        .appName("check-silver-model-licenses")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def load_mapping():
    """Read the license mapping CSV into a plain dict.

    Returns:
        A dict from lowercased license key to policy bucket.
    """
    with open(LICENSE_MAPPING, newline="", encoding="utf-8") as f:
        return {r["license"].strip().lower(): r["policy_bucket"].strip()
                for r in csv.DictReader(f)}


def newest_bronze_tags():
    """Read Bronze model records and keep the newest payload per model, using the same rule as the job.

    Note: this compares lastModified as text, not as a timestamp. That is the same
    result for ISO strings with a consistent format.

    Returns:
        A dict from model_id to the list of tags in its newest payload.
    """
    latest = {}
    for path in glob.glob(f"{BRONZE_MODELS}/**/*.jsonl.gz", recursive=True):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            for line in f:
                payload = json.loads(json.loads(line)["_payload"])
                mid = payload.get("id")
                if mid is None:
                    continue
                cur = latest.get(mid)
                if cur is None or payload.get("lastModified", "") > cur.get("lastModified", ""):
                    latest[mid] = payload
    return {mid: p.get("tags") or [] for mid, p in latest.items()}


def expected_license(tags):
    """Return the license key the job should produce for a list of tags.

    Uses the first license: tag, lowercased, with the prefix removed.

    Args:
        tags: List of tag strings from one model.

    Returns:
        The license key, or None if there is no license tag or the value is empty.
    """
    for t in tags:
        if t.startswith("license:"):
            key = t[len("license:"):].strip().lower()
            return key or None
    return None


def check_coverage_and_uniqueness(silver, models_count):
    """Check for duplicate model IDs, and that the row count matches silver.models.

    Args:
        silver: silver.model_licenses DataFrame.
        models_count: Row count of silver.models.
    """
    total = silver.count()
    distinct = silver.select("model_id").distinct().count()
    record("no duplicate model_id", total == distinct, f"{total} rows, {distinct} distinct")
    record("row count matches silver.models", total == models_count,
           f"licenses={total}, models={models_count}")


def check_buckets_valid(silver):
    """Check that every policy_bucket is in VALID_BUCKETS.

    Args:
        silver: silver.model_licenses DataFrame.
    """
    buckets = {r["policy_bucket"] for r in silver.select("policy_bucket").distinct().collect()}
    bad = buckets - VALID_BUCKETS
    record("only allowed policy buckets", not bad, f"unexpected: {sorted(bad)}" if bad else "")


def check_mapped_rows_match_csv(silver, mapping):
    """Check that each mapped row's bucket equals the bucket in the CSV.

    Args:
        silver: silver.model_licenses DataFrame.
        mapping: Dict from load_mapping().
    """
    mapped = silver.filter(F.col("mapping_status") == "mapped").select("license_key", "policy_bucket").distinct().collect()
    wrong = [r for r in mapped if mapping.get(r["license_key"]) != r["policy_bucket"]]
    record("mapped rows agree with license_mapping.csv", not wrong,
           f"{len(wrong)} disagreements" if wrong else f"{len(mapped)} distinct keys checked")


def check_unmapped_are_unknown(silver):
    """Check that every row not marked mapped has the bucket 'unknown'.

    Args:
        silver: silver.model_licenses DataFrame.
    """
    bad = silver.filter(F.col("mapping_status") != "mapped").filter(F.col("policy_bucket") != "unknown").count()
    record("every non-mapped row is bucket 'unknown'", bad == 0, f"{bad} exceptions")


def check_mapping_status_consistent(silver, mapping):
    """Check that mapping_status agrees with whether the key is in the CSV.

    Expected pairs:
        missing: key is null, and not in the CSV.
        unmapped: key is set, and not in the CSV.
        mapped: key is set, and in the CSV.

    Args:
        silver: silver.model_licenses DataFrame.
        mapping: Dict from load_mapping().
    """
    rows = silver.select("license_key", "mapping_status").distinct().collect()
    problems = []
    for r in rows:
        key, status = r["license_key"], r["mapping_status"]
        in_csv = key in mapping if key is not None else False
        if status == "missing" and key is not None or status == "unmapped" and in_csv or status == "mapped" and not in_csv:
            problems.append((key, status))
    record("mapping_status agrees with the CSV", not problems,
           f"{len(problems)} inconsistent" if problems else "")


def check_against_bronze(silver, bronze_tags):
    """Recompute each model's license key from its raw Bronze tags and compare with Silver.

    Args:
        silver: silver.model_licenses DataFrame.
        bronze_tags: Dict from newest_bronze_tags().
    """
    silver_rows = {r["model_id"]: r["license_key"] for r in silver.select("model_id", "license_key").collect()}
    mismatches = []
    for mid, key in silver_rows.items():
        expected = expected_license(bronze_tags.get(mid, []))
        if expected != key:
            mismatches.append((mid, key, expected))
    record("license_key matches raw Bronze tags for every model", not mismatches,
           f"{len(mismatches)} mismatches, first: {mismatches[:3]}" if mismatches else f"{len(silver_rows)} models checked")


def check_reject_store(silver):
    """Check that rejected_records holds exactly the non-mapped models, with allowed reasons.

    Args:
        silver: silver.model_licenses DataFrame.
    """
    with sqlite3.connect(STATE_DB_PATH) as conn:
        rows = conn.execute(
            "SELECT source_key, reason FROM rejected_records WHERE source_table = ?",
            (SOURCE_TABLE,),
        ).fetchall()

    rejected_ids = {r[0] for r in rows}
    not_rejected = silver.filter(F.col("mapping_status") != "mapped").select("model_id").collect()
    silver_rejected_ids = {r["model_id"] for r in not_rejected}

    record("rejected_records count equals non-mapped rows",
           len(rows) == len(silver_rejected_ids),
           f"store={len(rows)}, silver={len(silver_rejected_ids)}")
    record("rejected_records ids match non-mapped models",
           rejected_ids == silver_rejected_ids,
           f"only in store: {len(rejected_ids - silver_rejected_ids)}, "
           f"only in silver: {len(silver_rejected_ids - rejected_ids)}")

    reasons = {r[1] for r in rows}
    allowed = {"missing_license_tag", "unmapped_license"}
    record("reject reasons are the expected set", reasons <= allowed,
           f"reasons seen: {sorted(reasons)}")


def main():
    """Run every check against the current Silver table, print the totals, and exit.

    Exits with status 1 if any check failed, and 0 otherwise.
    """
    spark = build_spark()
    silver = spark.read.format("delta").load(SILVER_LICENSES)
    models_count = spark.read.format("delta").load(SILVER_MODELS).count()

    mapping = load_mapping()
    bronze_tags = newest_bronze_tags()

    check_coverage_and_uniqueness(silver, models_count)
    check_buckets_valid(silver)
    check_mapped_rows_match_csv(silver, mapping)
    check_unmapped_are_unknown(silver)
    check_mapping_status_consistent(silver, mapping)
    check_against_bronze(silver, bronze_tags)
    check_reject_store(silver)

    spark.stop()

    failed = results.count(False)
    print(f"\n{len(results) - failed} passed, {failed} failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()