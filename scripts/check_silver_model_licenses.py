"""
Checks silver.model_licenses against Bronze, the mapping CSV, and the
rejected_records table. Prints PASS/FAIL per check and exits non-zero on failure.

Run from the project root: python -m scripts.check_silver_model_licenses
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

BRONZE_MODELS = os.path.join("data", "bronze", "hf_models")
SILVER_LICENSES = os.path.join("data", "silver", "model_licenses")
SILVER_MODELS = os.path.join("data", "silver", "models")
LICENSE_MAPPING = os.path.join("config", "licence_mapping.csv")
SOURCE_TABLE = "silver.model_licenses"
VALID_BUCKETS = {"permissive", "copyleft", "non_commercial", "custom_restricted", "unlicensed", "unknown"}

results = []


def record(name, ok, detail=""):
    results.append(ok)
    flag = "PASS" if ok else "FAIL"
    print(f"[{flag}] {name}" + (f"  ({detail})" if detail else ""))


def build_spark():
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
    with open(LICENSE_MAPPING, newline="", encoding="utf-8") as f:
        return {r["license"].strip().lower(): r["policy_bucket"].strip()
                for r in csv.DictReader(f)}


def newest_bronze_tags():
    """model_id -> list of tags from the newest Bronze payload (lastModified rule)."""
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
    """Same rule as the job: first license: tag, lowercased, prefix removed."""
    for t in tags:
        if t.startswith("license:"):
            key = t[len("license:"):].strip().lower()
            return key or None
    return None


def check_coverage_and_uniqueness(silver, models_count):
    total = silver.count()
    distinct = silver.select("model_id").distinct().count()
    record("no duplicate model_id", total == distinct, f"{total} rows, {distinct} distinct")
    record("row count matches silver.models", total == models_count,
           f"licenses={total}, models={models_count}")


def check_buckets_valid(silver):
    buckets = {r["policy_bucket"] for r in silver.select("policy_bucket").distinct().collect()}
    bad = buckets - VALID_BUCKETS
    record("only allowed policy buckets", not bad, f"unexpected: {sorted(bad)}" if bad else "")


def check_mapped_rows_match_csv(silver, mapping):
    mapped = silver.filter(F.col("mapping_status") == "mapped").select("license_key", "policy_bucket").distinct().collect()
    wrong = [r for r in mapped if mapping.get(r["license_key"]) != r["policy_bucket"]]
    record("mapped rows agree with license_mapping.csv", not wrong,
           f"{len(wrong)} disagreements" if wrong else f"{len(mapped)} distinct keys checked")


def check_unmapped_are_unknown(silver):
    bad = silver.filter(F.col("mapping_status") != "mapped").filter(F.col("policy_bucket") != "unknown").count()
    record("every non-mapped row is bucket 'unknown'", bad == 0, f"{bad} exceptions")


def check_mapping_status_consistent(silver, mapping):
    """A row marked 'mapped' must have a key in the CSV; 'missing' must have no key;
    'unmapped' must have a key that is not in the CSV."""
    rows = silver.select("license_key", "mapping_status").distinct().collect()
    problems = []
    for r in rows:
        key, status = r["license_key"], r["mapping_status"]
        in_csv = key in mapping if key is not None else False
        if status == "missing" and key is not None:
            problems.append((key, status))
        elif status == "unmapped" and in_csv:
            problems.append((key, status))
        elif status == "mapped" and not in_csv:
            problems.append((key, status))
    record("mapping_status agrees with the CSV", not problems,
           f"{len(problems)} inconsistent" if problems else "")


def check_against_bronze(silver, bronze_tags):
    """Recompute each model's license key from raw Bronze tags and compare."""
    silver_rows = {r["model_id"]: r["license_key"] for r in silver.select("model_id", "license_key").collect()}
    mismatches = []
    for mid, key in silver_rows.items():
        expected = expected_license(bronze_tags.get(mid, []))
        if expected != key:
            mismatches.append((mid, key, expected))
    record("license_key matches raw Bronze tags for every model", not mismatches,
           f"{len(mismatches)} mismatches, first: {mismatches[:3]}" if mismatches else f"{len(silver_rows)} models checked")


def check_reject_store(silver):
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