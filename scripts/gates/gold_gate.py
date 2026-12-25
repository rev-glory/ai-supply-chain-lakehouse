# File: scripts/gates/gold_gate.py
# Purpose: Promotion gate for the Gold layer. Builds Gold into a staging folder, runs the Gold checks against it, and promotes it to the published folder only if everything passes.
# Contents: PUBLISHED, STAGING, PREVIOUS paths, BLOCKED_EXIT_CODE, decide(), count_failures(), run_step(), seed_daily_metrics(), break_staging_row(), promote(), record_run(), finish(), main().
# Depends on: delta (DeltaTable), ingestion.state_store (record_gold_run), spark_jobs.silver_model_licenses (build_spark), and the modules spark_jobs.gold_tables and scripts.checks.check_gold, which run as subprocesses.
# Used by: The Makefile targets gold-gate and gold-gate-demo, the Airflow DAG (gold_gate task), and tests/unit/test_gold_gate.py.

"""
Promotion gate for Gold (S3).

1. Clear the staging root and seed staging with the published daily metrics history.
2. Build Gold into staging (GOLD_DELTA_ROOT points at staging, in a child process).
3. If GOLD_GATE_BREAK=1, delete one row from the staging fact table (demo only).
4. Run scripts.checks.check_gold against staging.
5. Promote staging to published (part 5b). Blocked runs never touch published Gold.
6. Record the run in gold_runs.

Run: python -m scripts.gates.gold_gate
"""

import os
import json
import re
import subprocess
import sys
import uuid
from datetime import UTC, datetime

from delta import DeltaTable

from ingestion.kafka_producer import make_producer, publish_records
from ingestion.state_store import record_gold_run, set_gold_watermark
from spark_jobs.gold_tables import DIM_AUTHOR_NAME, FACT_NAME, LICENSES_NAME

from config.settings import GOLD_DELTA_ROOT, SILVER_DELTA_ROOT
from spark_jobs.common import cdf
from spark_jobs.common.session import build_spark

# Published Gold root. Readers use this location.
PUBLISHED = GOLD_DELTA_ROOT

# Staging root. The build and checks write here; published is untouched until promotion.
STAGING = GOLD_DELTA_ROOT.rstrip("/") + "_staging"


# Daily metrics table, merged on each run, so staging is seeded with published history.
DAILY_METRICS = "fact_model_daily_metrics"

# Exit code returned when the gate blocks promotion. The Airflow DAG treats this as a skip.
BLOCKED_EXIT_CODE = 99

# Matches a check output line that reports a failure.
FAIL_LINE = re.compile(r"^\[FAIL\]")

GOLD_TABLES = [
    "dim_license_policy", "dim_author", "fact_models",
    "bridge_model_lineage", DAILY_METRICS,
]

# Promotion order: dimensions first, then facts, bridge, metrics, reports last.
PROMOTE_ORDER = [
    "dim_license_policy", "dim_author", "fact_models",
    "bridge_model_lineage", DAILY_METRICS,
]

REPORT_TABLES = ["reports/serialization_risk", "reports/license_conflicts"]


def decide(exit_code):
    """Turn a check exit code into a gate decision.

    Args:
        exit_code: Exit code of the check process.

    Returns:
        "promoted" if the exit code is 0, otherwise "blocked".
    """
    return "promoted" if exit_code == 0 else "blocked"


def count_failures(output):
    """Count the [FAIL] lines in the check output.

    Args:
        output: Text printed by the check process.

    Returns:
        The number of lines that start with [FAIL].
    """
    return sum(1 for line in output.splitlines() if FAIL_LINE.match(line))

def pin_silver_versions():
    """Read the current Silver versions once, for the whole gate run."""
    spark = build_spark("gold-gate-pin")
    versions = {
        "models": cdf.latest_version(spark, f"{SILVER_DELTA_ROOT}/models"),
        "model_licenses": cdf.latest_version(spark, f"{SILVER_DELTA_ROOT}/model_licenses"),
        "model_lineage_edges": cdf.latest_version(spark, f"{SILVER_DELTA_ROOT}/model_lineage_edges"),
    }
    spark.stop()
    return versions


def run_step(module, root, extra_env=None):
    """Run a Python module as a subprocess with GOLD_DELTA_ROOT set to root.

    Its stdout and stderr are echoed to this process's output.

    Args:
        module: Dotted module name, for example "spark_jobs.gold_tables".
        root: Value for GOLD_DELTA_ROOT in the child process.

    Returns:
        The completed subprocess result (returncode, stdout, stderr).
    """
    env = {**os.environ, "GOLD_DELTA_ROOT": root, **(extra_env or {})}
    proc = subprocess.run(
        [sys.executable, "-m", module], env=env, capture_output=True, text=True, check=False,
    )
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    return proc

def clear_staging():
    """Delete the staging Delta tables so the build starts from an empty root.

    Uses the Spark Hadoop filesystem so it works on S3A. Published is never a target.
    """
    if STAGING == PUBLISHED:
        raise RuntimeError("staging and published roots are the same; refusing to clear")
    spark = build_spark("gold-gate-clear")
    jvm = spark.sparkContext._jvm
    hconf = spark.sparkContext._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(STAGING)
    fs = path.getFileSystem(hconf)
    if fs.exists(path):
        fs.delete(path, True)
    spark.stop()

def seed_staging_from_published():
    """Copy every published Gold table into staging, so incremental builds start from current state."""
    spark = build_spark("gold-gate-seed")
    for name in GOLD_TABLES:
        src = f"{PUBLISHED.rstrip('/')}/{name}"
        dst = f"{STAGING.rstrip('/')}/{name}"
        if DeltaTable.isDeltaTable(spark, src):
            (spark.read.format("delta").load(src)
             .write.format("delta").mode("overwrite")
             .option("overwriteSchema", "true")
             .option("delta.enableChangeDataFeed", "true")
             .save(dst))
    spark.stop()


def break_staging_row():
    """Demo only: delete one fact row from the staging copy so the checks must fail.

    Only the staging root is changed. Published is never touched.
    """
    spark = build_spark("gold-gate-break")
    path = f"{STAGING.rstrip('/')}/fact_models"
    victim = spark.read.format("delta").load(path).select("model_id").limit(1).collect()[0]["model_id"]
    escaped = victim.replace("'", "''")
    DeltaTable.forPath(spark, path).delete(f"model_id = '{escaped}'")
    spark.stop()
    print(f"[DEMO] removed fact_models row for {victim} in staging")


def copy_table(spark, name):
    """Overwrite one published table with its staging version, keeping CDF enabled.

    Args:
        spark: Active SparkSession.
        name: Table path relative to the Gold root, for example "fact_models".
    """
    src = f"{STAGING.rstrip('/')}/{name}"
    dst = f"{PUBLISHED.rstrip('/')}/{name}"
    (spark.read.format("delta").load(src)
     .write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true")
     .option("delta.enableChangeDataFeed", "true")
     .save(dst))

def promote_tables():
    """Copy every staged table to published, in PROMOTE_ORDER, then the reports.

    Returns:
        The list of table names copied, in order. If a copy fails, the exception
        propagates and the list so far is lost, so the caller records the failure
        with the table name in the detail.

    Raises:
        Exception: The first copy that fails. The message names the table.
    """
    spark = build_spark("gold-gate-promote")
    copied = []
    try:
        for name in PROMOTE_ORDER + REPORT_TABLES:
            try:
                copy_table(spark, name)
            except Exception as exc:
                raise RuntimeError(
                    f"promotion failed at {name} after copying {copied}: {exc}"
                ) from exc
            copied.append(name)
    finally:
        spark.stop()
    return copied


def advance_watermarks(run_id, silver_versions):
    """Advance Gold watermarks to the Silver versions the staged build read.

    Called only after every table copy succeeded.
    """
    set_gold_watermark(DIM_AUTHOR_NAME, silver_versions["models"], run_id)
    set_gold_watermark(FACT_NAME, silver_versions["models"], run_id)
    set_gold_watermark(LICENSES_NAME, silver_versions["model_licenses"], run_id)


def publish_gold_notice(run_id, silver_versions, tables):
    """Publish one gold.changes notice per promoted table (v4 section 5.6).

    Args:
        run_id: Gate run identifier.
        silver_versions: Pinned Silver versions used by the build.
        tables: Names of the promoted tables.
    """
    producer = make_producer()
    events = [
        {
            "layer": "gold",
            "table": f"gold.{name}",
            "input_versions": silver_versions,
            "run_id": run_id,
            "committed_at_utc": datetime.now(UTC).isoformat(),
        }
        for name in tables
    ]
    publish_records(producer, "gold.changes", events, key_field="table")

def record_run(run_id, started, finished, status, stage, failed_checks, detail):
    """Write one row to gold_runs in Postgres.

    Args:
        run_id: Unique run identifier.
        started: ISO timestamp of the run start.
        finished: ISO timestamp of the run end.
        status: "promoted" or "blocked".
        stage: Where the run ended: "build", "checks", or "promotion".
        failed_checks: Number of failed checks.
        detail: Short text explaining the outcome.
    """
    record_gold_run(
        run_id,
        datetime.fromisoformat(started),
        datetime.fromisoformat(finished),
        status,
        stage,
        failed_checks,
        detail,
    )


def finish(run_id, started, status, stage, failed_checks, detail):
    """Record the run, print the result, and exit.

    Exits with 0 when promoted, or BLOCKED_EXIT_CODE when blocked.

    Args:
        run_id: Unique run identifier.
        started: ISO timestamp of the run start.
        status: "promoted" or "blocked".
        stage: Where the run ended.
        failed_checks: Number of failed checks.
        detail: Short text explaining the outcome.
    """
    finished = datetime.now(UTC).isoformat()
    record_run(run_id, started, finished, status, stage, failed_checks, detail)
    print(f"\nGate result: {status} (stage: {stage}, failed checks: {failed_checks})")
    sys.exit(0 if status == "promoted" else BLOCKED_EXIT_CODE)


def main():
    """Build into staging, check, and promote only if every step passes."""
    run_id = f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    started = datetime.now(UTC).isoformat()

    clear_staging()
    seed_staging_from_published()

    versions = pin_silver_versions()
    build = run_step("spark_jobs.gold_tables", STAGING,
                     {"GOLD_PINNED_SILVER": json.dumps(versions)})
    if build.returncode != 0:
        finish(run_id, started, "blocked", "build", 0, "gold build failed")

    if os.environ.get("GOLD_GATE_BREAK") == "1":
        break_staging_row()

    check = run_step("scripts.checks.check_gold", STAGING)
    failed = count_failures(check.stdout)
    if decide(check.returncode) == "blocked":
        finish(run_id, started, "blocked", "checks", failed, f"{failed} check(s) failed")

    try:
        copied = promote_tables()
    except RuntimeError as exc:
        finish(run_id, started, "blocked", "promotion", 0, str(exc))

    advance_watermarks(run_id, versions)
    publish_gold_notice(run_id, versions, copied)
    finish(run_id, started, "promoted", "promotion", 0, f"promoted {len(copied)} tables")


if __name__ == "__main__":
    main()