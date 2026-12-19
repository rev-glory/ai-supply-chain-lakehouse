import pytest
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from spark_jobs.silver_model_licenses import build_spark, map_licenses

MODEL_SCHEMA = StructType([
    StructField("model_id", StringType(), False),
    StructField("license_raw", StringType(), True),
    StructField("license_key", StringType(), True),
    StructField("last_modified", TimestampType(), True),
])

MAPPING_SCHEMA = StructType([
    StructField("license_key", StringType(), False),
    StructField("policy_bucket", StringType(), False),
])


@pytest.fixture(scope="module")
def spark():
    s = build_spark()
    yield s
    s.stop()


def models(spark, rows):
    """Build the models DataFrame with an explicit schema."""
    return spark.createDataFrame(rows, schema=MODEL_SCHEMA)


def mapping(spark, rows):
    """Build the mapping DataFrame with an explicit schema."""
    return spark.createDataFrame(rows, schema=MAPPING_SCHEMA)

def test_missing_tag_is_unlicensed_not_reject(spark):
    df = models(spark, [("org/a", None, None, None)])
    m = mapping(spark, [("mit", "permissive")])

    row = map_licenses(df, m).collect()[0]

    assert row["mapping_status"] == "missing"
    assert row["policy_bucket"] == "unlicensed"


def test_unmapped_tag_is_unknown(spark):
    df = models(spark, [("org/b", "license:other", "other", None)])
    m = mapping(spark, [("mit", "permissive")])

    row = map_licenses(df, m).collect()[0]

    assert row["mapping_status"] == "unmapped"
    assert row["policy_bucket"] == "unknown"


def test_mapped_tag_gets_its_bucket(spark):
    df = models(spark, [("org/c", "license:mit", "mit", None)])
    m = mapping(spark, [("mit", "permissive")])

    row = map_licenses(df, m).collect()[0]

    assert row["mapping_status"] == "mapped"
    assert row["policy_bucket"] == "permissive"

    