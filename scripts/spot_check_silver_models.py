"""
Spot-check silver.models against the raw Bronze payloads.

Picks a few models, compares Silver columns with values derived directly
from the Bronze JSON, and confirms gate_type holds only expected values.
Run from the project root: python -m scripts.spot_check_silver_models
"""

import glob
import gzip
import json
import os
import random

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BRONZE_MODELS = os.path.join("data", "bronze", "hf_models")
SILVER_MODELS = os.path.join("data", "silver", "models")
SAMPLE_SIZE = 3
ALLOWED_GATE_TYPES = {"auto", "manual", None}
SAFETENSORS_EXTS = (".safetensors",)
PICKLE_EXTS = (".bin", ".pt", ".pth", ".pkl", ".ckpt")


def read_bronze_payloads():
    """Return {model_id: parsed payload} for the newest row per model.
    Newest is judged by lastModified, which matches the Silver rule."""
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
    """Compute the values Silver should hold, directly from raw JSON."""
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
    print("\n=== gate_type values in silver.models ===")
    rows = silver.groupBy("gate_type").count().collect()
    unexpected = []
    for r in rows:
        print(f"  {r['gate_type']!r}: {r['count']}")
        if r["gate_type"] not in ALLOWED_GATE_TYPES:
            unexpected.append(r["gate_type"])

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
    random.seed(None)  # different sample each run
    spark = build_spark()
    silver = spark.read.format("delta").load(SILVER_MODELS)

    bronze = read_bronze_payloads()
    check_gate_values(silver)
    spot_check(silver, bronze)

    spark.stop()


if __name__ == "__main__":
    main()