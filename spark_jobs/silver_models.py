# File: spark_jobs/silver_models.py
# Purpose: Builds silver.models incrementally from Bronze hf_models Change Data Feed. Parses payloads, derives format and gate fields, and merges with the guarded rule.
# Contents: BRONZE_TABLE, SILVER_TABLE, SILVER_NAME, read_increment(), parse_payload(), add_format_flags(), deduplicate(), run_incremental(), rebuild(), main().
# Depends on: spark_jobs.common (session, cdf, delta_utils), ingestion.state_store (silver watermarks, run metrics), config.settings.
# Used by: make silver-models (incremental), make silver-models-rebuild (validation only), the Silver DAG.

import argparse
from datetime import UTC, datetime
from uuid import uuid4

from pyspark.sql import functions as F
from pyspark.sql import Window

from config.settings import BRONZE_SPARK_ROOT, SILVER_DELTA_ROOT
from ingestion import state_store
from spark_jobs.common import cdf, delta_utils
from spark_jobs.common.session import build_spark
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

BRONZE_TABLE = f"{BRONZE_SPARK_ROOT}/hf_models"
SILVER_NAME = "silver.models"
SILVER_TABLE = f"{SILVER_DELTA_ROOT}/models"

# Timestamp pattern for Bronze values with a literal X suffix, e.g. 2026-12-03T11:06:56.000Z.
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS'X'"

# Schema of the siblings array (list of files in the repo).
SIBLINGS_SCHEMA = ArrayType(StructType([StructField("rfilename", StringType())]))

# File extensions that mark a model as using safetensors weights.
SAFETENSORS_EXTS = (".safetensors",)

# File extensions that mark a model as using pickle-based weights.
PICKLE_EXTS = (".bin", ".pt", ".pth", ".pkl", ".ckpt")

def _ends_with_any(name, exts):
    """Return a Spark condition that is true when name ends with any of exts.

    Args:
        name: A Spark column holding a file name.
        exts: Tuple of extensions, for example (".bin", ".pt").

    Returns:
        A Spark boolean column expression.
    """
    cond = None
    for ext in exts:
        part = name.endswith(ext)
        cond = part if cond is None else (cond | part)
    return cond

def parse_payload(df):
    """Extract typed columns from the JSON payload.

    Fields are read as text with get_json_object, then cast as needed. That avoids
    failures on fields that change type between records, such as gated (boolean or string).

    gate_type is set only for "auto" or "manual" gates. is_gated is true for any gate.

    Args:
        df: DataFrame with a _payload column (JSON text).

    Returns:
        A DataFrame with model_id, author, created_at, last_modified, downloads,
        downloads_all_time, likes, is_private, is_gated, gate_type, siblings, and
        source metadata columns.
    """

    def field(path):
        """Return one JSON field from the payload, as text."""
        return F.get_json_object("_payload", path)

    def ts(col_name):
        """Parse a timestamp, trying the literal-X format first, then plain ISO format."""
        return F.coalesce(
            F.to_timestamp(col_name, TS_FORMAT),
            F.to_timestamp(col_name),
        )

    gated_raw = field("$.gated")

    return df.select(
        field("$.id").alias("model_id"),
        field("$.author").alias("author"),
        ts(field("$.createdAt")).alias("created_at"),
        ts(field("$.lastModified")).alias("last_modified"),
        field("$.downloads").cast("long").alias("downloads"),
        field("$.downloadsAllTime").cast("long").alias("downloads_all_time"),
        field("$.likes").cast("long").alias("likes"),
        (field("$.private") == "true").alias("is_private"),
        F.coalesce(gated_raw.isin("true", "auto", "manual"), F.lit(False)).alias("is_gated"),
        F.when(gated_raw.isin("auto", "manual"), gated_raw).alias("gate_type"),
        F.from_json(field("$.siblings"), SIBLINGS_SCHEMA).alias("siblings"),
        ts("_ingested_at_utc").alias("source_ingested_at"),
        F.col("_payload_sha256").alias("source_payload_sha256"),
        F.col("_run_id").alias("source_run_id"),
    )


def add_format_flags(df):
    """Add has_safetensors and has_pickle_weights, based on the sibling file names.

    The siblings column is dropped afterwards.

    Args:
        df: Output of parse_payload().

    Returns:
        The DataFrame with two boolean columns added and siblings removed.
    """
    names = F.transform("siblings", lambda s: F.lower(s["rfilename"]))
    return (
        df
        .withColumn(
            "has_safetensors",
            F.coalesce(F.exists(names, lambda n: _ends_with_any(n, SAFETENSORS_EXTS)), F.lit(False)),
        )
        .withColumn(
            "has_pickle_weights",
            F.coalesce(F.exists(names, lambda n: _ends_with_any(n, PICKLE_EXTS)), F.lit(False)),
        )
        .drop("siblings")
    )


def deduplicate(df):
    """Keep one row per model_id.

    The winning row has the latest last_modified. Ties go to the latest ingestion time,
    then to the payload hash, so the result is deterministic.

    Args:
        df: Output of add_format_flags().

    Returns:
        One row per model_id, with rows missing model_id removed.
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




def read_increment(spark, start_version, end_version):
    """Return Bronze hf_models CDF rows for the pinned version range, or None if none."""
    return cdf.read_cdf(spark, BRONZE_TABLE, start_version, end_version)


def run_incremental(spark, run_id):
    """Process the Bronze changes since the stored watermark and merge them into silver.models.

    Order: pin the end version, read CDF, transform, MERGE, then advance the watermark.
    The watermark moves only after the MERGE commits. A failed run leaves it unchanged,
    and the next run re-reads the same range, which the guarded MERGE tolerates.

    Returns:
        A dict with status ("no_changes" or "merged") and the versions used.
    """
    start = state_store.get_silver_watermark(SILVER_NAME)
    end = cdf.latest_version(spark, BRONZE_TABLE)
    if start is None:
        raise RuntimeError(
            "No silver watermark for silver.models. Run: make silver-models-rebuild first."
        )
    if end == start:
        return {"status": "no_changes", "bronze_version": end}

    changes = read_increment(spark, start, end)
    if changes is None:
        return {"status": "no_changes", "bronze_version": end}

    parsed = deduplicate(add_format_flags(parse_payload(changes)))
    delta_utils.create_if_missing(spark, SILVER_TABLE, parsed)
    delta_utils.merge_into(spark, SILVER_TABLE, parsed, ["model_id"])

    state_store.set_silver_watermark(SILVER_NAME, end, run_id)
    return {"status": "merged", "bronze_version": end}


def rebuild(spark, run_id):
    """Rebuild silver.models from one pinned Bronze version (validation use only)."""
    end = cdf.latest_version(spark, BRONZE_TABLE)
    full = (
        spark.read.format("delta")
        .option("versionAsOf", end)
        .load(BRONZE_TABLE)
    )
    parsed = deduplicate(add_format_flags(parse_payload(full)))
    parsed.write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true") \
        .option("delta.enableChangeDataFeed", "true") \
        .save(SILVER_TABLE)
    state_store.set_silver_watermark(SILVER_NAME, end, run_id)
    return {"status": "rebuilt", "bronze_version": end}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rebuild", action="store_true",
                        help="Full rebuild from Bronze. Validation use only.")
    args = parser.parse_args()

    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + uuid4().hex[:8]
    state_store.connect()
    spark = build_spark("silver-models")
    try:
        result = rebuild(spark, run_id) if args.rebuild else run_incremental(spark, run_id)
        print(result)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()