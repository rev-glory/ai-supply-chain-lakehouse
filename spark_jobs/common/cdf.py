# File: spark_jobs/common/cdf.py
# Purpose: The only module that reads Delta Change Data Feed. Pins versions, drops pre-images, and fails clearly when history is missing.
# Contents: latest_version(), read_cdf(), RetentionError.
# Depends on: delta (DeltaTable), pyspark.sql.
# Used by: spark_jobs/silver_*.py (Silver reads Bronze CDF), spark_jobs/gold_*.py (later, Silver CDF).

from delta import DeltaTable


class RetentionError(RuntimeError):
    """Raised when the requested start version is older than the table's retained history."""


def latest_version(spark, path):
    """Return the latest committed version of a Delta table.

    Args:
        spark: Active SparkSession.
        path: Table path, for example s3a://lakehouse/bronze/hf_models.

    Returns:
        The integer version number.
    """
    return DeltaTable.forPath(spark, path).history(1).select("version").first()["version"]


def read_cdf(spark, path, start_version, end_version):
    """Read Change Data Feed rows for versions (start_version, end_version].

    The start version is exclusive: rows committed in start_version are not returned,
    because the watermark already covers them. Pre-image rows are dropped, so each
    update appears once, as its post-image.

    Args:
        spark: Active SparkSession.
        path: Table path.
        start_version: Watermark from the last successful run, exclusive.
        end_version: Version pinned for this run, inclusive. Use latest_version() first.

    Returns:
        A DataFrame with the table's columns plus _change_type, _commit_version, _commit_timestamp.
        _change_type is one of insert, update_postimage, delete.

    Raises:
        RetentionError: If start_version + 1 is no longer in the table's history.
        ValueError: If end_version is less than start_version.
    """
    if end_version < start_version:
        raise ValueError(f"end_version {end_version} is before start_version {start_version}")
    if end_version == start_version:
        return None

    first_needed = start_version + 1
    earliest = (
        DeltaTable.forPath(spark, path).history()
        .selectExpr("min(version) as v").first()["v"]
    )
    if earliest is None or first_needed < earliest:
        raise RetentionError(
            f"{path}: CDF needed from version {first_needed}, but history starts at {earliest}. "
            "Rebuild the downstream table from scratch."
        )

    df = (
        spark.read.format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", first_needed)
        .option("endingVersion", end_version)
        .load(path)
    )
    return df.filter("_change_type != 'update_preimage'")