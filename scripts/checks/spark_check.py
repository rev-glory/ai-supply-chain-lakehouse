# File: scripts/checks/spark_check.py
# Purpose: Confirms that Java, PySpark, and local Spark can read the Bronze model folder. Prints the Spark version, the row count, and the column names.
# Contents: BRONZE_MODELS path, main().
# Depends on: pyspark.sql (SparkSession), a Java runtime, and the data/bronze/hf_models folder.
# Used by: Run by hand when setting up the environment: python -m scripts.checks.spark_check

"""
Spark read check: confirms Java, PySpark, and local Spark can read Bronze.
Run from the project root: python -m scripts.checks.spark_check
"""

import os

from pyspark.sql import SparkSession

# Bronze source for model records.
BRONZE_MODELS = os.path.join("data", "bronze", "hf_models")


def main():
    """Start a local Spark session, read the Bronze model folder, and print its size and columns.

    This script does not use Delta Lake, so it does not configure the Delta extensions.
    """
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