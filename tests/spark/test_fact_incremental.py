# File: tests/spark/test_fact_incremental.py
# Purpose: Verifies incremental fact_models: an incremental merge equals a full build, and rows for unchanged models are not touched.
# Contents: spark fixture, paths fixture, _models(), _licenses(), _dim(), test functions.
# Depends on: spark_jobs.common.session, spark_jobs.common.delta_utils, spark_jobs.gold_tables.
# Used by: make test-spark.

import pytest
from pyspark.sql import Row

from spark_jobs import gold_tables as gt
from spark_jobs.common import delta_utils
from spark_jobs.common.session import build_spark


@pytest.fixture(scope="module")
def spark():
    s = build_spark("test-fact-incremental")
    yield s
    s.stop()


@pytest.fixture
def paths(tmp_path, monkeypatch):
    """Point Gold at a temp root so the test never touches S3."""
    root = str(tmp_path / "gold")
    monkeypatch.setattr(gt, "GOLD_ROOT", root)
    return root


def _models(spark, rows):
    return spark.createDataFrame(rows, (
        "model_id string, author string, is_private boolean, is_gated boolean, "
        "gate_type string, has_safetensors boolean, has_pickle_weights boolean, "
        "downloads long, downloads_all_time long, likes long, "
        "created_at timestamp, last_modified timestamp"
    ))


def _licenses(spark, rows):
    return spark.createDataFrame(rows, "model_id string, license_key string")


def _dim(spark):
    return spark.createDataFrame(
        [("mit", "permissive"), ("gpl-3.0", "copyleft"), (gt.UNKNOWN_LICENSE, "unknown")],
        "license_key string, policy_bucket string",
    ).withColumn("allows_commercial_use", F_true()).withColumn("is_copyleft", F_false()) \
     .withColumn("risk_tier", F_low())


def F_true():
    from pyspark.sql import functions as F
    return F.lit(True)


def F_false():
    from pyspark.sql import functions as F
    return F.lit(False)


def F_low():
    from pyspark.sql import functions as F
    return F.lit("low")


def _fact_as_map(spark, path):
    return {r["model_id"]: (r["license_key"], r["downloads"])
            for r in spark.read.format("delta").load(path).collect()}

def _bridge_licenses(spark, rows):
    """Licenses with the policy_bucket column that build_bridge reads from Silver."""
    return spark.createDataFrame(rows, "model_id string, policy_bucket string")


MODELS_V1 = [
    ("org/a", "org", False, False, None, True, False, 10, 10, 1, None, None),
    ("org/b", "org", False, False, None, True, False, 20, 20, 2, None, None),
]
LICENSES_V1 = [("org/a", "mit"), ("org/b", "mit")]


def test_incremental_equals_full_build(spark, paths):
    """Changing one model's license and merging only that model gives the same table as a full build."""
    dim = _dim(spark)
    models = _models(spark, MODELS_V1)
    licenses = _licenses(spark, LICENSES_V1)

    # Initial full load.
    gt.merge_fact_models(spark, gt.build_fact_subset(models, licenses, dim, None), None)

    # org/a changes license to gpl-3.0. Only org/a is in the change set.
    licenses_v2 = _licenses(spark, [("org/a", "gpl-3.0"), ("org/b", "mit")])
    scope = spark.createDataFrame([Row(model_id="org/a")])
    scope = delta_utils.materialize(spark, scope)
    gt.merge_fact_models(spark, gt.build_fact_subset(models, licenses_v2, dim, scope), scope)
    incremental = _fact_as_map(spark, gt.gold_path("fact_models"))

    # Full rebuild from the same inputs, into a separate table.
    full_path = gt.gold_path("fact_models_full")
    gt.build_fact_subset(models, licenses_v2, dim, None).write.format("delta") \
        .mode("overwrite").save(full_path)
    full = _fact_as_map(spark, full_path)

    assert incremental == full


def test_unchanged_models_are_not_touched(spark, paths):
    """A model outside the change set keeps its existing row, even when its source data differs."""
    dim = _dim(spark)
    models = _models(spark, MODELS_V1)
    licenses = _licenses(spark, LICENSES_V1)
    gt.merge_fact_models(spark, gt.build_fact_subset(models, licenses, dim, None), None)

    # Change org/b's downloads in Silver, but only include org/a in the change set.
    models_v2 = _models(spark, [
        ("org/a", "org", False, False, None, True, False, 10, 10, 1, None, None),
        ("org/b", "org", False, False, None, True, False, 999, 999, 2, None, None),
    ])
    scope = delta_utils.materialize(spark, spark.createDataFrame([Row(model_id="org/a")]))
    gt.merge_fact_models(spark, gt.build_fact_subset(models_v2, licenses, dim, scope), scope)

    result = _fact_as_map(spark, gt.gold_path("fact_models"))
    assert result["org/b"] == ("mit", 20)  # still the old value

def test_bridge_merge_removes_stale_rows(spark, paths):
    """A lineage edge removed from Silver disappears from the bridge after a merge."""
    edges_v1 = spark.createDataFrame([("org/a", "org/p", "base")],
                                     "child_id string, parent_id string, relation_type string")
    lic = _bridge_licenses(spark, [("org/a", "permissive"), ("org/p", "permissive")])
    gt.merge_bridge(spark, delta_utils.materialize(spark, gt.build_bridge(edges_v1, lic)))

    edges_v2 = spark.createDataFrame([], "child_id string, parent_id string, relation_type string")
    gt.merge_bridge(spark, delta_utils.materialize(spark, gt.build_bridge(edges_v2, lic)))

    rows = spark.read.format("delta").load(gt.gold_path("bridge_model_lineage")).collect()
    assert rows == []

def test_report_write_is_delta_and_overwrites(spark, paths):
    """A report is written as Delta and a second write replaces its rows."""
    df1 = spark.createDataFrame([("a", 1)], "model_id string, downloads long")
    df2 = spark.createDataFrame([("b", 2)], "model_id string, downloads long")
    gt.write_report(df1, "serialization_risk")
    gt.write_report(df2, "serialization_risk")
    rows = spark.read.format("delta").load(gt.report_path("serialization_risk")).collect()
    assert [r["model_id"] for r in rows] == ["b"]