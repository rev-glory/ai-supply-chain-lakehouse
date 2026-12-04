"""
Checks the Gold layer against Silver, the dimensions, the bridge and the reports.
Prints PASS/FAIL per check and exits non-zero on failure.

Run from the project root: python -m scripts.check_gold
"""

import os
import sys

from pyspark.sql import functions as F

from spark_jobs.gold_tables import (
    MAX_DEPTH,
    RESTRICTED_BUCKETS,
    UNKNOWN_LICENSE,
    gold_path,
)
from spark_jobs.silver_model_licenses import build_spark

REPORTS = os.path.join(os.environ.get("GOLD_ROOT", os.path.join("data", "gold")), "reports")
ALLOWED_RISK_TIERS = {"low", "medium", "high", "review"}

results = []


def record(name, ok, detail=""):
    results.append(ok)
    flag = "PASS" if ok else "FAIL"
    print(f"[{flag}] {name}" + (f"  ({detail})" if detail else ""))


def silver_path(name):
    return os.path.join("data", "silver", name)


def load(spark, path):
    return spark.read.format("delta").load(path)


def check_dim_license(dim):
    total = dim.count()
    distinct = dim.select("license_key").distinct().count()
    record("dim_license_policy: no duplicate license_key",
           total == distinct, f"{total} rows, {distinct} distinct")

    unknown = dim.filter(F.col("license_key") == UNKNOWN_LICENSE).count()
    record("dim_license_policy: __unknown__ row exists exactly once",
           unknown == 1, f"{unknown} rows")

    tiers = {r["risk_tier"] for r in dim.select("risk_tier").distinct().collect()}
    record("dim_license_policy: risk tiers are allowed",
           tiers <= ALLOWED_RISK_TIERS, f"seen: {sorted(tiers)}")


def check_dim_author(dim):
    total = dim.count()
    distinct = dim.select("author_key").distinct().count()
    record("dim_author: no duplicate author_key",
           total == distinct, f"{total} rows, {distinct} distinct")


def check_fact_grain(fact, models):
    total = fact.count()
    distinct = fact.select("model_id").distinct().count()
    silver_count = models.select("model_id").distinct().count()
    record("fact_models: one row per model_id", total == distinct,
           f"{total} rows, {distinct} distinct")
    record("fact_models: row count equals silver.models", total == silver_count,
           f"fact={total}, silver={silver_count}")


def check_fact_foreign_keys(fact, dim_license, dim_author):
    orphan_license = fact.join(
        dim_license.select(F.col("license_key").alias("dk")),
        F.col("license_key") == F.col("dk"), "left_anti",
    ).count()
    record("fact_models: every license_key exists in dim_license_policy",
           orphan_license == 0, f"{orphan_license} missing")

    orphan_author = (
        fact.filter(F.col("author_key").isNotNull())
        .join(dim_author.select(F.col("author_key").alias("ak")),
              F.col("author_key") == F.col("ak"), "left_anti")
        .count()
    )
    record("fact_models: every author_key exists in dim_author",
           orphan_author == 0, f"{orphan_author} missing")


def check_fact_license_matches_silver(fact, licenses):
    expected = licenses.select(
        "model_id",
        F.when(F.col("mapping_status") == "mapped", F.col("license_key"))
        .otherwise(F.lit(UNKNOWN_LICENSE))
        .alias("expected_key"),
    )
    joined = fact.select("model_id", "license_key").join(expected, "model_id")
    wrong = joined.filter(F.col("license_key") != F.col("expected_key")).count()
    missing = fact.count() - joined.count()
    record("fact_models: license_key matches silver.model_licenses",
           wrong == 0 and missing == 0, f"{wrong} wrong, {missing} without a license row")


def check_serialization_flag(fact, models):
    joined = (
        fact.select("model_id", "serialization_risk")
        .join(models.select("model_id", "has_safetensors", "has_pickle_weights"), "model_id")
    )
    expected = F.col("has_pickle_weights") & ~F.col("has_safetensors")
    wrong = joined.filter(F.col("serialization_risk") != expected).count()
    record("fact_models: serialization_risk matches the format flags",
           wrong == 0, f"{wrong} mismatches")


def check_bridge_grain(bridge):
    total = bridge.count()
    distinct = bridge.select("model_id", "ancestor_id", "hop_depth").distinct().count()
    record("bridge: no duplicate (model, ancestor, depth)",
           total == distinct, f"{total} rows, {distinct} distinct")


def check_bridge_depth(bridge):
    bad = bridge.filter((F.col("hop_depth") < 1) | (F.col("hop_depth") > MAX_DEPTH)).count()
    record(f"bridge: hop_depth between 1 and {MAX_DEPTH}", bad == 0, f"{bad} out of range")


def check_bridge_models_exist(bridge, fact):
    missing = bridge.join(
        fact.select(F.col("model_id").alias("fm")),
        F.col("model_id") == F.col("fm"), "left_anti",
    ).count()
    record("bridge: every model_id exists in fact_models", missing == 0, f"{missing} missing")


def check_bridge_self_rows_are_cycles(bridge):
    bad = bridge.filter(
        (F.col("model_id") == F.col("ancestor_id")) & ~F.col("has_cycle")
    ).count()
    record("bridge: self-ancestor rows are flagged as cycles", bad == 0, f"{bad} unflagged")


def check_bridge_conflict_rule(bridge):
    expected = (F.col("model_bucket") == "permissive") & F.col("ancestor_bucket").isin(RESTRICTED_BUCKETS)
    wrong = bridge.filter(
        F.coalesce(F.col("has_license_conflict"), F.lit(False))
        != F.coalesce(expected, F.lit(False))
    ).count()
    record("bridge: has_license_conflict follows the policy rule", wrong == 0, f"{wrong} mismatches")


def check_serialization_report(spark, fact):
    report = (
        spark.read.option("header", "true").option("inferSchema", "true")
        .csv(os.path.join(REPORTS, "serialization_risk"))
    )
    flagged = fact.filter(F.col("serialization_risk"))

    record("serialization report: row count matches fact",
           report.count() == flagged.count(),
           f"report={report.count()}, fact={flagged.count()}")

    extra = report.select("model_id").join(
        flagged.select("model_id"), "model_id", "left_anti"
    ).count()
    record("serialization report: every model is pickle-only in fact",
           extra == 0, f"{extra} not flagged in fact")

    downloads = [r["downloads"] or 0 for r in report.select("downloads").collect()]
    record("serialization report: sorted by downloads, highest first",
           downloads == sorted(downloads, reverse=True))


def check_conflict_report(spark, bridge):
    report = (
        spark.read.option("header", "true").option("inferSchema", "true")
        .csv(os.path.join(REPORTS, "license_conflicts"))
    )
    expected = bridge.filter(F.col("has_license_conflict")).count()
    record("license_conflicts report: row count matches bridge",
           report.count() == expected, f"report={report.count()}, bridge={expected}")


def check_daily_metrics(spark, fact):
    daily = load(spark, gold_path("fact_model_daily_metrics"))

    total = daily.count()
    distinct = daily.select("snapshot_date", "model_id").distinct().count()
    record("daily metrics: one row per (snapshot_date, model_id)",
           total == distinct, f"{total} rows, {distinct} distinct")

    latest = daily.agg(F.max("snapshot_date")).collect()[0][0]
    latest_rows = daily.filter(F.col("snapshot_date") == F.lit(latest)).count()
    fact_rows = fact.count()
    record("daily metrics: latest snapshot covers every model",
           latest_rows == fact_rows, f"snapshot {latest}: {latest_rows}, fact: {fact_rows}")


def main():
    spark = build_spark()
    spark.sparkContext.setLogLevel("ERROR")

    models = load(spark, silver_path("models"))
    licenses = load(spark, silver_path("model_licenses"))
    fact = load(spark, gold_path("fact_models"))
    dim_license = load(spark, gold_path("dim_license_policy"))
    dim_author = load(spark, gold_path("dim_author"))
    bridge = load(spark, gold_path("bridge_model_lineage"))

    check_dim_license(dim_license)
    check_dim_author(dim_author)
    check_fact_grain(fact, models)
    check_fact_foreign_keys(fact, dim_license, dim_author)
    check_fact_license_matches_silver(fact, licenses)
    check_serialization_flag(fact, models)
    check_bridge_grain(bridge)
    check_bridge_depth(bridge)
    check_bridge_models_exist(bridge, fact)
    check_bridge_self_rows_are_cycles(bridge)
    check_bridge_conflict_rule(bridge)
    check_serialization_report(spark, fact)
    check_conflict_report(spark, bridge)
    check_daily_metrics(spark, fact)

    spark.stop()

    failed = results.count(False)
    print(f"\n{len(results) - failed} passed, {failed} failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()