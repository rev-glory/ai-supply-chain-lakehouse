# File: spark_jobs/silver_models.py
# Purpose: Builds the Silver models table from Bronze hf_models rows. Parses each JSON payload, keeps one row per model, derives format and gate flags, and merges into Delta.
# Contents: Path and format constants, build_spark(), read_bronze(), read_changed_bronze(), parse_payload(), _ends_with_any(), add_format_flags(), deduplicate(), write_merge(), verify(), main().
# Depends on: delta (DeltaTable, configure_spark_with_delta_pip), pyspark.sql, data/bronze/hf_models, data/consumed/hf.models.changes.jsonl (for incremental mode), and data/silver/models.
# Used by: The Makefile targets silver-models (full rebuild, used by the DAG) and silver-models-events (incremental), and by silver_model_licenses and silver_model_lineage_edges, which expect this table to exist.

"""
Silver: models.

Reads Bronze hf_models rows, parses the JSON payload, keeps one row per
model id, derives format and gate fields, and MERGEs into a Delta table.
Rerunning on the same Bronze data leaves the table unchanged.

Run from the project root: python -m spark_jobs.silver_models
"""

import argparse
import os

from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

# Bronze source for model records.
BRONZE_MODELS = os.path.join("data", "bronze", "hf_models")

# Output Delta table for this module.
SILVER_MODELS = os.path.join("data", "silver", "models")

# Event feed written by the Kafka consumer. Used by incremental mode.
EVENTS_MODELS = os.path.join("data", "consumed", "hf.models.changes.jsonl")

# Timestamp pattern for Bronze values with a literal X suffix, e.g. 2026-12-03T11:06:56.000Z.
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS'X'"

# Schema of the siblings array (list of files in the repo).
SIBLINGS_SCHEMA = ArrayType(StructType([StructField("rfilename", StringType())]))

# Schema of the tags array.
TAGS_SCHEMA = ArrayType(StringType())

# File extensions that mark a model as using safetensors weights.
SAFETENSORS_EXTS = (".safetensors",)

# File extensions that mark a model as using pickle-based weights.
PICKLE_EXTS = (".bin", ".pt", ".pth", ".pkl", ".ckpt")


def build_spark():
    """Create a local SparkSession with Delta Lake enabled.

    Returns:
        An active SparkSession. The log level is set to WARN.
    """
    builder = (
        SparkSession.builder
        .appName("silver-models")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_bronze(spark):
    """Read every Bronze hf_models row.

    Args:
        spark: Active SparkSession.

    Returns:
        A DataFrame with _payload, _ingested_at_utc, _payload_sha256, and _run_id.
    """
    return (
        spark.read
        .option("recursiveFileLookup", "true")
        .json(BRONZE_MODELS)
        .select("_payload", "_ingested_at_utc", "_payload_sha256", "_run_id")
    )


def read_changed_bronze(spark, events_path=EVENTS_MODELS):
    """Read only the Bronze rows that match the event feed.

    A row matches when both its model id and its run id appear in the event file.
    Every event must match a Bronze row. If any do not, the function raises, because
    Silver would otherwise skip data without warning.

    Args:
        spark: Active SparkSession.
        events_path: Path to the consumed event file for models.

    Returns:
        A DataFrame with the same columns as read_bronze().

    Raises:
        FileNotFoundError: If the event file does not exist.
        RuntimeError: If some events have no matching Bronze row.
    """
    if not os.path.exists(events_path):
        raise FileNotFoundError(f"{events_path} missing. Run `make consume` first, or use --full.")

    events = (
        spark.read.json(events_path)
        .select(F.col("id").alias("ev_id"), F.col("run_id").alias("ev_run_id"))
        .distinct()
        .cache()
    )
    event_count = events.count()

    bronze = (
        spark.read.option("recursiveFileLookup", "true").json(BRONZE_MODELS)
        .select(
            F.get_json_object("_payload", "$.id").alias("ev_id"),
            F.col("_run_id").alias("ev_run_id"),
            "_payload", "_ingested_at_utc", "_payload_sha256", "_run_id",
        )
    )

    # left_semi keeps only Bronze rows with a matching event, without adding event columns.
    matched = bronze.join(events, ["ev_id", "ev_run_id"], "left_semi").cache()
    matched_count = matched.count()

    if matched_count < event_count:
        raise RuntimeError(
            f"{event_count - matched_count} events have no Bronze row. "
            "Run scripts/checks/reconcile_events.py to find them."
        )

    return matched.drop("ev_id", "ev_run_id")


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


def write_merge(spark, df):
    """Write the models to the Silver Delta table, merging on model_id.

    On the first run the table is created. On later runs, matching rows are updated and new
    rows are inserted.

    Args:
        spark: Active SparkSession.
        df: Output of deduplicate().
    """
    if DeltaTable.isDeltaTable(spark, SILVER_MODELS):
        (
            DeltaTable.forPath(spark, SILVER_MODELS).alias("t")
            .merge(df.alias("s"), "t.model_id = s.model_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        df.write.format("delta").mode("overwrite").save(SILVER_MODELS)


def verify(spark):
    """Print row counts and format breakdowns for the Silver models table.

    Args:
        spark: Active SparkSession.
    """
    silver = spark.read.format("delta").load(SILVER_MODELS)
    total = silver.count()
    distinct_ids = silver.select("model_id").distinct().count()
    null_modified = silver.filter(F.col("last_modified").isNull()).count()
    no_format = silver.filter(~F.col("has_safetensors") & ~F.col("has_pickle_weights")).count()

    print(f"silver.models rows:            {total}")
    print(f"distinct model_id:             {distinct_ids}")
    print(f"duplicate model_id rows:       {total - distinct_ids}")
    print(f"null last_modified:            {null_modified}")
    print(f"models with no weight format:  {no_format}")
    print(f"safetensors models:            {silver.filter('has_safetensors').count()}")
    print(f"pickle-weight models:          {silver.filter('has_pickle_weights').count()}")


def main():
    """Command-line entry point.

    Flags:
        --full: Rebuild from all of Bronze instead of the event feed.

    Pipeline: read Bronze, parse payloads, add format flags, deduplicate, merge into Silver,
    then print the verification summary.
    """
    parser = argparse.ArgumentParser()
    parser.add_argument("--full", action="store_true",
                        help="Rebuild from all of Bronze instead of the event feed.")
    args = parser.parse_args()
    full_rebuild = args.full

    spark = build_spark()
    print("Spark version:", spark.version)

    bronze = read_bronze(spark) if full_rebuild else read_changed_bronze(spark)
    parsed = parse_payload(bronze)
    flagged = add_format_flags(parsed)
    deduped = deduplicate(flagged)

    write_merge(spark, deduped)
    verify(spark)

    spark.stop()


if __name__ == "__main__":
    main()