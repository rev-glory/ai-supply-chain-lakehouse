# File: tests/spark/test_licenses_incremental.py
# Purpose: Verifies incremental licenses: a changed model's bucket is updated and unchanged models keep theirs.
# Contents: spark fixture, paths fixture, test functions.
# Depends on: spark_jobs.common.session, spark_jobs.silver_model_licenses, spark_jobs.common.bronze.
# Used by: make test-spark.

import json

import pytest
from pyspark.sql import Row

from spark_jobs import silver_model_licenses as lic
from spark_jobs.common import bronze, cdf
from spark_jobs.common.session import build_spark


@pytest.fixture(scope="module")
def spark():
    s = build_spark("test-licenses-incremental")
    yield s
    s.stop()


def _bronze_row(model_id, tags, last_modified, sha):
    return Row(
        _payload=json.dumps({"id": model_id, "tags": tags, "lastModified": last_modified}),
        _ingested_at_utc=last_modified.replace("Z", "X"),
        _payload_sha256=sha,
        _run_id="r",
    )


def test_changed_model_bucket_updates_and_others_keep_theirs(spark, tmp_path, monkeypatch):
    bronze_path = str(tmp_path / "bronze" / "hf_models")
    monkeypatch.setattr(bronze, "BRONZE_MODELS_TABLE", bronze_path)
    monkeypatch.setattr(lic, "BRONZE_TABLE", bronze_path)
    monkeypatch.setattr(lic, "SILVER_TABLE", str(tmp_path / "silver" / "model_licenses"))
    monkeypatch.setattr(lic, "LICENSE_MAPPING", "config/license_mapping.csv")

    ts = "2026-01-01T00:00:00.000Z"
    spark.createDataFrame([
        _bronze_row("org/a", ["license:mit"], ts, "a1"),
        _bronze_row("org/b", ["license:mit"], ts, "b1"),
    ]).write.format("delta").option("delta.enableChangeDataFeed", "true") \
        .mode("overwrite").save(bronze_path)

    all_ids = bronze.read_changed_model_ids(
        cdf.read_cdf(spark, bronze_path, 0, cdf.latest_version(spark, bronze_path)))
    lic.write_merge(spark, lic._build(spark, all_ids))

    spark.createDataFrame([
        _bronze_row("org/a", ["license:gpl-3.0"], "2026-02-01T00:00:00.000Z", "a2"),
    ]).write.format("delta").option("delta.enableChangeDataFeed", "true") \
        .mode("append").save(bronze_path)

    v_old = cdf.latest_version(spark, bronze_path) - 1
    changes = cdf.read_cdf(spark, bronze_path, v_old, cdf.latest_version(spark, bronze_path))
    changed = bronze.read_changed_model_ids(changes)
    lic.write_merge(spark, lic._build(spark, changed))

    result = {r["model_id"]: r["license_key"] for r in
              spark.read.format("delta").load(lic.SILVER_TABLE).collect()}
    assert result == {"org/a": "gpl-3.0", "org/b": "mit"}