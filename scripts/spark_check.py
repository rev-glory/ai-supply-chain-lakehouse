"""
Spark read check: confirms Java, PySpark, and local Spark can read Bronze.
Run from the project root: python -m scripts.spark_check
"""

import os

from pyspark.sql import SparkSession

BRONZE_MODELS = os.path.join("data", "bronze", "hf_models")


def main():
    spark = (
        SparkSession.builder
        .appName("silver-check")
        .master("local[*]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("Spark version:", spark.version)

    df = (
        spark.read
        .option("recursiveFileLookup", "true")
        .json(BRONZE_MODELS)
    )

    print("Bronze model envelope rows:", df.count())
    print("Bronze columns:", df.columns)

    spark.stop()


if __name__ == "__main__":
    main()