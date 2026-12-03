"""
Silver: model_licenses.

One row per model. Uses the newest Bronze row per model (same rule as
silver.models), reads the license:<value> tag, normalizes it, and maps it
through config/license_mapping.csv.

- Mapped licenses get their policy_bucket.
- Models with no license tag get policy_bucket 'unknown'.
- Unmapped licenses get policy_bucket 'unknown'.
- Both cases are written to rejected_records in the SQLite state DB.

Rerunning on the same Bronze data leaves the Delta table unchanged.

Run from the project root: python -m spark_jobs.silver_model_licenses
"""

import os
import sqlite3
from datetime import UTC, datetime

from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

from config.settings import STATE_DB_PATH

BRONZE_MODELS = os.path.join("data", "bronze", "hf_models")
SILVER_LICENSES = os.path.join("data", "silver", "model_licenses")
SILVER_MODELS = os.path.join("data", "silver", "models")
LICENSE_MAPPING = os.path.join("config", "licence_mapping.csv")

SOURCE_TABLE = "silver.model_licenses"
TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS'X'"
TAGS_SCHEMA = ArrayType(StringType())

REJECT_REASONS = {
    "missing": "missing_license_tag",
    "unmapped": "unmapped_license",
}


def build_spark():
    builder = (
        SparkSession.builder
        .appName("silver-model-licenses")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_latest_models(spark):
    """Newest Bronze row per model_id, using the same rule as silver.models:
    latest last_modified, then latest ingestion, then payload hash."""
    raw = (
        spark.read
        .option("recursiveFileLookup", "true")
        .json(BRONZE_MODELS)
        .select("_payload", "_ingested_at_utc", "_payload_sha256")
    )

    def field(path):
        return F.get_json_object("_payload", path)

    parsed = raw.select(
        field("$.id").alias("model_id"),
        F.coalesce(
            F.to_timestamp(field("$.lastModified"), TS_FORMAT),
            F.to_timestamp(field("$.lastModified")),
        ).alias("last_modified"),
        F.to_timestamp("_ingested_at_utc").alias("source_ingested_at"),
        F.col("_payload_sha256").alias("source_payload_sha256"),
        F.from_json(field("$.tags"), TAGS_SCHEMA).alias("tags"),
    )

    window = Window.partitionBy("model_id").orderBy(
        F.col("last_modified").desc_nulls_last(),
        F.col("source_ingested_at").desc_nulls_last(),
        F.col("source_payload_sha256").desc_nulls_last(),
    )
    return (
        parsed.filter(F.col("model_id").isNotNull())
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "source_ingested_at", "source_payload_sha256")
    )


def extract_license(df):
    """Take the first license:<value> tag, then normalize it:
    lowercase, trim, remove the prefix, trim again. Empty becomes null."""
    license_tags = F.filter(F.col("tags"), lambda t: t.startswith("license:"))

    raw = F.when(F.size(license_tags) > 0, license_tags.getItem(0))

    key = F.trim(F.regexp_replace(F.lower(F.trim(raw)), "^license:", ""))
    key = F.when(key == "", None).otherwise(key)

    return (
        df.withColumn("license_raw", raw)
        .withColumn("license_key", key)
        .drop("tags")
    )


def load_mapping(spark):
    return (
        spark.read
        .option("header", "true")
        .csv(LICENSE_MAPPING)
        .select(
            F.lower(F.trim("license")).alias("license_key"),
            F.trim("policy_bucket").alias("policy_bucket"),
        )
        .dropDuplicates(["license_key"])
    )


def map_licenses(df, mapping):
    joined = df.join(mapping, on="license_key", how="left")

    status = (
        F.when(F.col("license_key").isNull(), F.lit("missing"))
        .when(F.col("policy_bucket").isNull(), F.lit("unmapped"))
        .otherwise(F.lit("mapped"))
    )

    return (
        joined
        .withColumn("mapping_status", status)
        .withColumn(
            "policy_bucket",
            F.when(F.col("mapping_status") == "mapped", F.col("policy_bucket"))
            .otherwise(F.lit("unknown")),
        )
        .select(
            "model_id",
            "license_raw",
            "license_key",
            "policy_bucket",
            "mapping_status",
            "last_modified",
        )
    )


def write_merge(spark, df):
    if DeltaTable.isDeltaTable(spark, SILVER_LICENSES):
        (
            DeltaTable.forPath(spark, SILVER_LICENSES).alias("t")
            .merge(df.alias("s"), "t.model_id = s.model_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        df.write.format("delta").mode("overwrite").save(SILVER_LICENSES)


def write_rejects(rejects, run_id):
    """Replace this table's previous rejects with the current run's rejects,
    so reruns don't pile up duplicate rows."""
    os.makedirs(os.path.dirname(STATE_DB_PATH), exist_ok=True)
    now = datetime.now(UTC).isoformat()

    with sqlite3.connect(STATE_DB_PATH) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS rejected_records (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id       TEXT NOT NULL,
                source_table TEXT NOT NULL,
                source_key   TEXT,
                stage        TEXT NOT NULL,
                reason       TEXT NOT NULL,
                detail       TEXT,
                created_at   TEXT NOT NULL
            )
        """)
        conn.execute("DELETE FROM rejected_records WHERE source_table = ?", (SOURCE_TABLE,))
        conn.executemany(
            """
            INSERT INTO rejected_records
                (run_id, source_table, source_key, stage, reason, detail, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    run_id,
                    SOURCE_TABLE,
                    r["model_id"],
                    "license_mapping",
                    REJECT_REASONS[r["mapping_status"]],
                    r["license_raw"],
                    now,
                )
                for r in rejects
            ],
        )
    return len(rejects)


def verify(spark):
    licenses = spark.read.format("delta").load(SILVER_LICENSES)
    total = licenses.count()
    distinct_ids = licenses.select("model_id").distinct().count()

    print(f"model_licenses rows:           {total}")
    print(f"distinct model_id:             {distinct_ids}")
    print(f"duplicate model_id rows:       {total - distinct_ids}")

    if os.path.exists(SILVER_MODELS):
        models = spark.read.format("delta").load(SILVER_MODELS).count()
        print(f"silver.models rows:            {models}")
        print(f"matches silver.models count:   {models == distinct_ids}")

    print("\nBy policy_bucket:")
    for r in licenses.groupBy("policy_bucket").count().orderBy("policy_bucket").collect():
        print(f"  {r['policy_bucket']}: {r['count']}")

    print("\nBy mapping_status:")
    for r in licenses.groupBy("mapping_status").count().orderBy("mapping_status").collect():
        print(f"  {r['mapping_status']}: {r['count']}")

    print("\nTop unmapped licenses:")
    unmapped = (
        licenses.filter(F.col("mapping_status") == "unmapped")
        .groupBy("license_key").count()
        .orderBy(F.desc("count"))
        .limit(15)
        .collect()
    )
    if not unmapped:
        print("  none")
    for r in unmapped:
        print(f"  {r['license_key']}: {r['count']}")


def main():
    run_id = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")

    spark = build_spark()
    print("Spark version:", spark.version)

    models = read_latest_models(spark)
    with_license = extract_license(models)
    mapping = load_mapping(spark)
    result = map_licenses(with_license, mapping)

    rejects = (
        result.filter(F.col("mapping_status") != "mapped")
        .select("model_id", "license_raw", "mapping_status")
        .collect()
    )

    write_merge(spark, result)
    rejected_count = write_rejects(rejects, run_id)
    print(f"Rejected records written to state DB: {rejected_count}")

    verify(spark)
    spark.stop()


if __name__ == "__main__":
    main()