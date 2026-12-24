# File: spark_jobs/common/bronze.py
# Purpose: Shared reads of Bronze hf_models rows. Parses the payload and keeps the newest row per model.
# Contents: BRONZE_MODELS_TABLE, TAGS_SCHEMA, parse_models(), latest_per_model(), read_latest_models_for(), read_changed_model_ids().
# Depends on: pyspark.sql, spark_jobs.common.cdf, config.settings (BRONZE_SPARK_ROOT).
# Used by: spark_jobs/silver_models.py, spark_jobs/silver_model_licenses.py, spark_jobs/silver_model_lineage_edges.py.

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

from config.settings import BRONZE_SPARK_ROOT

BRONZE_MODELS_TABLE = f"{BRONZE_SPARK_ROOT}/hf_models"

TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS'X'"
TAGS_SCHEMA = ArrayType(StringType())


def parse_models(df):
    """Extract model_id, last_modified, tags, and the ordering metadata from payloads.

    Args:
        df: DataFrame with _payload, _ingested_at_utc, _payload_sha256 columns.

    Returns:
        One row per input row with model_id, last_modified, tags, source_ingested_at,
        and source_payload_sha256.
    """
    def field(path):
        return F.get_json_object("_payload", path)

    return df.select(
        field("$.id").alias("model_id"),
        F.coalesce(
            F.to_timestamp(field("$.lastModified"), TS_FORMAT),
            F.to_timestamp(field("$.lastModified")),
        ).alias("last_modified"),
        F.from_json(field("$.tags"), TAGS_SCHEMA).alias("tags"),
        F.coalesce(
            F.to_timestamp("_ingested_at_utc", TS_FORMAT),
            F.to_timestamp("_ingested_at_utc"),
        ).alias("source_ingested_at"),
        F.col("_payload_sha256").alias("source_payload_sha256"),
    )


def latest_per_model(df):
    """Keep the newest row per model_id: latest last_modified, then ingestion time, then hash.

    Args:
        df: Output of parse_models().

    Returns:
        One row per model_id.
    """
    window = Window.partitionBy("model_id").orderBy(
        F.col("last_modified").desc_nulls_last(),
        F.col("source_ingested_at").desc_nulls_last(),
        F.col("source_payload_sha256").desc_nulls_last(),
    )
    return (
        df.filter(F.col("model_id").isNotNull())
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def read_changed_model_ids(changes):
    """Return the distinct model IDs present in a CDF change DataFrame.

    Args:
        changes: Raw CDF rows from cdf.read_cdf(), or None.

    Returns:
        A DataFrame with one column, model_id, or None if changes is None.
    """
    if changes is None:
        return None
    return parse_models(changes).select("model_id").distinct()


def read_latest_models_for(spark, model_ids):
    """Read the full current Bronze state for the given model IDs, then keep the newest row per model.

    Re-reading all rows for these IDs (not just the changed ones) is what makes the
    newest-row rule hold when an older version arrives after a newer one.

    Args:
        spark: Active SparkSession.
        model_ids: DataFrame with one model_id column, or None for all models.

    Returns:
        One row per model_id with model_id, last_modified, and tags.
    """
    raw = spark.read.format("delta").load(BRONZE_MODELS_TABLE)
    parsed = parse_models(raw)
    if model_ids is not None:
        parsed = parsed.join(model_ids, on="model_id", how="left_semi")
    return latest_per_model(parsed).select("model_id", "last_modified", "tags")