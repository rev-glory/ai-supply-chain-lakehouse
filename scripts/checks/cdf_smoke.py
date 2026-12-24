# File: scripts/checks/cdf_smoke.py
# Purpose: Proves the Spark S3A and Delta CDF setup works against SeaweedFS. Writes a small table, appends, and reads the change feed.
# Contents: main().
# Depends on: spark_jobs.common.session, spark_jobs.common.cdf.
# Used by: operators, once, before Silver code is run. Exits non-zero on failure.

import sys
import uuid

from delta import DeltaTable
from pyspark.sql import Row

from spark_jobs.common.cdf import latest_version, read_cdf
from spark_jobs.common.session import build_spark

BUCKET_PATH = "s3a://lakehouse/checks/cdf_smoke"


def main():
    spark = build_spark("cdf-smoke")
    path = f"{BUCKET_PATH}/{uuid.uuid4().hex[:8]}"
    failures = []

    spark.createDataFrame([Row(id="a", v=1)]).write.format("delta") \
        .option("delta.enableChangeDataFeed", "true").save(path)
    v0 = latest_version(spark, path)

    spark.createDataFrame([Row(id="b", v=2)]).write.format("delta").mode("append").save(path)
    DeltaTable.forPath(spark, path).update("id = 'a'", {"v": "10"})
    v1 = latest_version(spark, path)

    cdf = read_cdf(spark, path, v0, v1)
    types = sorted(r["_change_type"] for r in cdf.collect()) if cdf else []

    if types != ["insert", "update_postimage"]:
        failures.append(f"expected [insert, update_postimage], got {types}")
    if read_cdf(spark, path, v1, v1) is not None:
        failures.append("empty range should return None")

    spark.stop()
    if failures:
        for f in failures:
            print(f"[FAIL] {f}")
        sys.exit(1)
    print("[OK] S3A, Delta, and CDF work against SeaweedFS")


if __name__ == "__main__":
    main()