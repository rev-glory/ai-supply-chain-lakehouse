# File: scripts/checks/spot_check_silver_models.py
# Purpose: Spot-checks silver.models against raw Bronze payloads. Picks a few random models, compares their Silver columns with values computed from the raw JSON, and checks that gate_type only holds expected values.
# Contents: Constants (paths, sample size, allowed gate types, extensions), read_bronze_payloads(), expected_from_payload(), build_spark(), check_gate_values(), spot_check(), main().
# Depends on: delta, pyspark.sql, data/bronze/hf_models, and data/silver/models.
# Used by: The Makefile target silver-check-models, which is part of silver-check.

"""
Spot-check silver.models against the raw Bronze payloads.

Picks a few models, compares Silver columns with values derived directly
from the Bronze JSON, and confirms gate_type holds only expected values.
Run from the project root: python -m scripts.checks.spot_check_silver_models
"""

import glob
import gzip
import json
import os
import random

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Bronze source for model records.
BRONZE_MODELS = os.path.join("data", "bronze", "hf_models")

# Silver table under test.
SILVER_MODELS = os.path.join("data", "silver", "models")

# Number of random models compared in full.
SAMPLE_SIZE = 3

# Gate values the table may hold. None means no gate.
ALLOWED_GATE_TYPES = {"auto", "manual", None}

# File extensions that mark safetensors and pickle-based weights.
SAFETENSORS_EXTS = (".safetensors",)
PICKLE_EXTS = (".bin", ".pt", ".pth", ".pkl", ".ckpt")


def read_bronze_payloads():
    """Read Bronze model records and keep the newest payload per model.

    Newest is judged by lastModified as text, matching the rule the Silver job uses.

    Returns:
        A dict from model_id to the parsed payload dict.
    """
    latest = {}
    for path in glob.glob(f"{BRONZE_MODELS}/**/*.jsonl.gz", recursive=True):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            for line in f:
                row = json.loads(line)
                payload = json.loads(row["_payload"])
                mid = payload.get("id")
                if mid is None:
                    continue
                current = latest.get(mid)
                if current is None or payload.get("lastModified", "") > current.get("lastModified", ""):
                    latest[mid] = payload
    return latest


def expected_from_payload(p):
    """Compute the values Silver should hold for one model, directly from its raw JSON.

    Args:
        p: Parsed payload dict for one model.

    Returns:
        A dict with downloads, likes, is_private, is_gated, gate_type, has_safetensors,
        and has_pickle_weights.
    """
    names = [s.get("rfilename", "").lower() for s in (p.get("siblings") or [])]
    gated = p.get("gated")
    return {
        "downloads": p.get("downloads"),
        "likes": p.get("likes"),
        "is_private": p.get("private") is True,
        "is_gated": gated in (True, "auto", "manual"),
        "gate_type": gated if gated in ("auto", "manual") else None,
        "has_safetensors": any(n.endswith(SAFETENSORS_EXTS) for n in names),
        "has_pickle_weights": any(n.endswith(PICKLE_EXTS) for n in names),
    }


def build_spark():
    """Create a local SparkSession with Delta Lake enabled. Log level is WARN.

    Returns:
        An active SparkSession.
    """
    builder = (
        SparkSession.builder
        .appName("spot-check-silver-models")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def check_gate_values(silver):
    """Print the gate_type counts, and check for unexpected values and for is_gated disagreeing with gate_type.

    Args:
        silver: silver.models DataFrame.
    """
    print("\n=== gate_type values in silver.models ===")
    rows = silver.groupBy("gate_type").count().collect()
    unexpected = []
    for r in rows:
        print(f"  {r['gate_type']!r}: {r['count']}")
        if r["gate_type"] not in ALLOWED_GATE_TYPES:
            unexpected.append(r["gate_type"])

    # is_gated must be true exactly when gate_type is set.
    bad_combo = silver.filter(
        (F.col("is_gated") & F.col("gate_type").isNull()) |
        (~F.col("is_gated") & F.col("gate_type").isNotNull())
    ).count()
    print(f"  rows where is_gated disagrees with gate_type: {bad_combo}")

    if unexpected or bad_combo:
        print("  RESULT: FAIL")
    else:
        print("  RESULT: PASS")


def spot_check(silver, bronze):
    """Compare a random sample of Silver rows with values computed from their raw Bronze payloads.

    Prints each field as ok or DIFF. Random sampling means a different sample on each run.

    Args:
        silver: silver.models DataFrame.
        bronze: Dict from read_bronze_payloads().
    """
    print("\n=== spot check: Silver vs raw Bronze payload ===")
    ids = [r["model_id"] for r in silver.select("model_id").collect()]
    sample = random.sample(ids, min(SAMPLE_SIZE, len(ids)))

    mismatches = 0
    for mid in sample:
        srow = silver.filter(F.col("model_id") == mid).collect()[0].asDict()
        expected = expected_from_payload(bronze[mid])
        print(f"\n  model: {mid}")
        for key, exp in expected.items():
            got = srow.get(key)
            ok = got == exp
            mismatches += 0 if ok else 1
            flag = "ok  " if ok else "DIFF"
            print(f"    {flag} {key}: silver={got!r} bronze={exp!r}")

    print(f"\n  RESULT: {'PASS' if mismatches == 0 else 'FAIL'} ({mismatches} mismatches)")


def main():
    """Run the gate-value check and the spot check against the current Silver table.

    The random seed is left unset, so each run samples different models.
    """
    random.seed(None)
    spark = build_spark()
    silver = spark.read.format("delta").load(SILVER_MODELS)

    bronze = read_bronze_payloads()
    check_gate_values(silver)
    spot_check(silver, bronze)

    spark.stop()


if __name__ == "__main__":
    main()