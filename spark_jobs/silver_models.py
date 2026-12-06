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

BRONZE_MODELS = os.path.join("data", "bronze", "hf_models")
SILVER_MODELS = os.path.join("data", "silver", "models")

EVENTS_MODELS = os.path.join("data", "consumed", "hf.models.changes.jsonl")

TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS'X'"  # e.g. 2026-12-03T11:06:56.000Z
SIBLINGS_SCHEMA = ArrayType(StructType([StructField("rfilename", StringType())]))
TAGS_SCHEMA = ArrayType(StringType())

SAFETENSORS_EXTS = (".safetensors",)
PICKLE_EXTS = (".bin", ".pt", ".pth", ".pkl", ".ckpt")

def build_spark():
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
    return (
        spark.read
        .option("recursiveFileLookup", "true")
        .json(BRONZE_MODELS)
        .select("_payload", "_ingested_at_utc", "_payload_sha256", "_run_id")
    )


def read_changed_bronze(spark, events_path=EVENTS_MODELS):
    """Return only the Bronze rows whose (model id, run id) appears in the event feed."""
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

    matched = bronze.join(events, ["ev_id", "ev_run_id"], "left_semi").cache()
    matched_count = matched.count()

    # Every event must match a Bronze row. A gap means Silver would silently skip data.
    if matched_count < event_count:
        raise RuntimeError(
            f"{event_count - matched_count} events have no Bronze row. "
            "Run scripts/reconcile_events.py to find them."
        )

    return matched.drop("ev_id", "ev_run_id")

def parse_payload(df):
    """Extract typed columns. get_json_object returns text for every type,
    which avoids failures on mixed-type fields such as gated (bool or str)."""

    def field(path):
        return F.get_json_object("_payload", path)

    def ts(col_name):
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

def derive_format_flags(df):
    """Flags come from sibling file names. Null or empty siblings give False."""
    names = F.transform("siblings", lambda s: F.lower(s["rfilename"]))

    has_safetensors = F.exists(
        names, lambda n: F.reduce_or(n, SAFETENSORS_EXTS)
    )
    return df

def _ends_with_any(name, exts):
    cond = None
    for ext in exts:
        part = name.endswith(ext)
        cond = part if cond is None else (cond | part)
    return cond

def add_format_flags(df):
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
    """One row per model_id. Latest last_modified wins, then latest ingestion,
    then payload hash as the final deterministic tie-break."""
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
    parser = argparse.ArgumentParser()
    parser.add_argument("--full", action="store_true",
                        help="Rebuild from all of Bronze instead of the event feed.")
    args = parser.parse_args()
    full_rebuild = args.full
    
    spark = build_spark()
    print("Spark version:", spark.version)

    # bronze = read_bronze(spark)
    bronze = read_bronze(spark) if full_rebuild else read_changed_bronze(spark)
    parsed = parse_payload(bronze)
    flagged = add_format_flags(parsed)
    deduped = deduplicate(flagged)

    write_merge(spark, deduped)
    verify(spark)

    spark.stop()


if __name__ == "__main__":
    main()