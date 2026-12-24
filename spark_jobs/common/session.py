# File: spark_jobs/common/session.py
# Purpose: One SparkSession builder for every Spark job. Configures Delta Lake and S3A for the local SeaweedFS object store.
# Contents: build_spark(), s3a_settings().
# Depends on: delta (configure_spark_with_delta_pip), pyspark.sql, python-dotenv, environment S3_* variables.
# Used by: spark_jobs/silver_*.py, scripts/checks/*, tests/spark/.

import os
from pathlib import Path

from delta import configure_spark_with_delta_pip
from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv(Path(__file__).resolve().parents[2] / ".env")


def s3a_settings():
    """Return the Hadoop S3A settings for the local SeaweedFS endpoint.

    Returns:
        A dict of Spark config keys and values.

    Raises:
        RuntimeError: If S3 credentials are not set.
    """
    access_key = os.environ.get("S3_ACCESS_KEY")
    secret_key = os.environ.get("S3_SECRET_KEY")
    if not access_key or not secret_key:
        raise RuntimeError("S3_ACCESS_KEY and S3_SECRET_KEY must be set (see .env.example)")
    return {
        "spark.hadoop.fs.s3a.endpoint": os.environ.get("S3_ENDPOINT_URL", "http://127.0.0.1:8333"),
        "spark.hadoop.fs.s3a.access.key": access_key,
        "spark.hadoop.fs.s3a.secret.key": secret_key,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    }


def build_spark(app_name="lakehouse"):
    """Create a local SparkSession with Delta Lake and S3A configured.

    Args:
        app_name: Name shown in the Spark UI.

    Returns:
        An active SparkSession with log level WARN.
    """
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    for key, value in s3a_settings().items():
        builder = builder.config(key, value)

    spark = configure_spark_with_delta_pip(
        builder,
        extra_packages=["org.apache.hadoop:hadoop-aws:3.3.4"],
    ).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark