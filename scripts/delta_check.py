"""
Delta check: confirms Delta Lake can write, read, and MERGE locally.
Writes to data/delta_check (a scratch folder), not to Bronze or Silver.
Run from the project root: python -m scripts.delta_check
"""

import os
import shutil

from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import SparkSession

TEST_PATH = os.path.join("data", "delta_check")

def build_spark():
    builder = (
        SparkSession.builder
        .appName("delta-check")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main():
    if os.path.exists(TEST_PATH):
        shutil.rmtree(TEST_PATH)

    spark = build_spark()
    print("Spark version:", spark.version)

    # 1. Write a small table
    initial = spark.createDataFrame(
        [("model/a", "mit", 10), ("model/b", "apache-2.0", 20)],
        ["id", "license", "downloads"],
    )
    initial.write.format("delta").mode("overwrite").save(TEST_PATH)

    # 2. Read it back and check
    read_back = spark.read.format("delta").load(TEST_PATH)
    print("Rows after write:", read_back.count())
    assert read_back.count() == 2, "write/read row count mismatch"

    # 3. MERGE: update model/a, insert model/c, leave model/b alone
    updates = spark.createDataFrame(
        [("model/a", "mit", 99), ("model/c", "gpl-3.0", 5)],
        ["id", "license", "downloads"],
    )
    target = DeltaTable.forPath(spark, TEST_PATH)
    (
        target.alias("t")
        .merge(updates.alias("s"), "t.id = s.id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

    # 4. Check the merge result
    result = spark.read.format("delta").load(TEST_PATH).orderBy("id").collect()
    print("Rows after merge:", len(result))
    for row in result:
        print(f"  {row['id']}  {row['license']}  {row['downloads']}")

    expected = {"model/a": 99, "model/b": 20, "model/c": 5}
    actual = {row["id"]: row["downloads"] for row in result}
    assert actual == expected, f"merge result mismatch: {actual}"

    print("Delta check passed: write, read, and MERGE all work.")
    spark.stop()


if __name__ == "__main__":
    main()