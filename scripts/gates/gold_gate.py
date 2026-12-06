# File: scripts/gates/gold_gate.py
# Purpose: Promotion gate for the Gold layer. Builds Gold into a staging folder, runs the Gold checks against it, and promotes it to the published folder only if everything passes.
# Contents: PUBLISHED, STAGING, PREVIOUS paths, BLOCKED_EXIT_CODE, decide(), count_failures(), run_step(), seed_daily_metrics(), break_staging_row(), promote(), record_run(), finish(), main().
# Depends on: delta (DeltaTable), config.settings (STATE_DB_PATH), spark_jobs.silver_model_licenses (build_spark), and the modules spark_jobs.gold_tables and scripts.checks.check_gold, which run as subprocesses.
# Used by: The Makefile targets gold-gate and gold-gate-demo, the Airflow DAG (gold_gate task), and tests/unit/test_gold_gate.py.

"""
Promotion gate for Gold.

1. Clear data/gold_staging and seed it with the published daily metrics history.
2. Build Gold into staging (GOLD_ROOT points at staging).
3. If GOLD_GATE_BREAK=1, delete one row from staging to simulate a failure.
4. Run scripts.checks.check_gold against staging.
5. Promote staging to data/gold only if the build and every check pass.
6. Record the run in gold_runs in the state DB.

Run: python -m scripts.gates.gold_gate
"""

import os
import re
import shutil
import sqlite3
import subprocess
import sys
import uuid
from datetime import UTC, datetime

from delta import DeltaTable

from config.settings import STATE_DB_PATH
from spark_jobs.silver_model_licenses import build_spark

# Published Gold folder. Readers use this path.
PUBLISHED = os.path.join("data", "gold")

# Folder the build writes into before the checks pass.
STAGING = os.path.join("data", "gold_staging")

# Folder that holds the previous published Gold during the swap. Removed after a successful swap.
PREVIOUS = os.path.join("data", "gold_previous")

# Name of the snapshot table, which is copied into staging so history carries over.
DAILY_METRICS = "fact_model_daily_metrics"

# Exit code returned when the gate blocks promotion. The Airflow DAG treats this as a skip.
BLOCKED_EXIT_CODE = 99

# Matches a check output line that reports a failure.
FAIL_LINE = re.compile(r"^\[FAIL\]")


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


def run_step(module, root):
    """Run a Python module as a subprocess with GOLD_ROOT set to root.

    Its stdout and stderr are echoed to this process's output.

    Args:
        module: Dotted module name, for example "spark_jobs.gold_tables".
        root: Value for GOLD_ROOT in the child process.

    Returns:
        The completed subprocess result (returncode, stdout, stderr).
    """
    env = {**os.environ, "GOLD_ROOT": root}
    proc = subprocess.run(
        [sys.executable, "-m", module], env=env, capture_output=True, text=True, check=False,
    )
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    return proc


def seed_daily_metrics():
    """Copy the published daily metrics table into staging, if one exists.

    The metrics table is merged on each run, so starting from the published history keeps
    earlier snapshots. Without this, staging would hold only today's snapshot.
    """
    src = os.path.join(PUBLISHED, DAILY_METRICS)
    dst = os.path.join(STAGING, DAILY_METRICS)
    if os.path.exists(src):
        shutil.copytree(src, dst)


def break_staging_row():
    """Demo only: delete one fact row from the staging copy so the checks must fail.

    Only the staging folder is changed. The published folder is never touched.
    """
    spark = build_spark()
    path = os.path.join(STAGING, "fact_models")
    victim = spark.read.format("delta").load(path).select("model_id").limit(1).collect()[0]["model_id"]
    DeltaTable.forPath(spark, path).delete(f"model_id = '{victim.replace(chr(39), chr(39) * 2)}'")
    spark.stop()
    print(f"[DEMO] removed fact_models row for {victim} in staging")


def promote(staging=STAGING, published=PUBLISHED, previous=PREVIOUS):
    """Replace the published Gold folder with staging.

    The old published folder is first renamed to previous. If the rename of staging into
    place fails, the old folder is put back. The previous folder is removed on success.

    Args:
        staging: Folder holding the new Gold build.
        published: Folder readers use.
        previous: Temporary folder for the old published copy.

    Raises:
        OSError: If the staging rename fails. The published folder is restored first.
    """
    if os.path.exists(previous):
        shutil.rmtree(previous)
    had_published = os.path.exists(published)
    if had_published:
        os.rename(published, previous)
    try:
        os.rename(staging, published)
    except OSError:
        if had_published:
            os.rename(previous, published)
        raise
    if os.path.exists(previous):
        shutil.rmtree(previous)


def record_run(run_id, started, finished, status, stage, failed_checks, detail):
    """Write one row to the gold_runs table in the state database, creating the table if needed.

    Args:
        run_id: Unique run identifier.
        started: ISO timestamp of the run start.
        finished: ISO timestamp of the run end.
        status: "promoted" or "blocked".
        stage: Where the run ended: "build", "checks", or "promotion".
        failed_checks: Number of failed checks.
        detail: Short text explaining the outcome.
    """
    os.makedirs(os.path.dirname(STATE_DB_PATH), exist_ok=True)
    with sqlite3.connect(STATE_DB_PATH) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS gold_runs (
                run_id        TEXT PRIMARY KEY,
                started_at    TEXT NOT NULL,
                finished_at   TEXT NOT NULL,
                status        TEXT NOT NULL,
                stage         TEXT NOT NULL,
                failed_checks INTEGER NOT NULL,
                detail        TEXT
            )
        """)
        conn.execute(
            "INSERT INTO gold_runs VALUES (?, ?, ?, ?, ?, ?, ?)",
            (run_id, started, finished, status, stage, failed_checks, detail),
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
    """Run the gate: clear and seed staging, build, optionally break a row, check, promote.

    Exits through finish(), so this function never returns normally.
    """
    run_id = f"{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    started = datetime.now(UTC).isoformat()

    if os.path.exists(STAGING):
        shutil.rmtree(STAGING)
    seed_daily_metrics()

    build = run_step("spark_jobs.gold_tables", STAGING)
    if build.returncode != 0:
        finish(run_id, started, "blocked", "build", 0, "gold build failed")

    if os.environ.get("GOLD_GATE_BREAK") == "1":
        break_staging_row()

    check = run_step("scripts.checks.check_gold", STAGING)
    failed = count_failures(check.stdout)
    if decide(check.returncode) == "blocked":
        finish(run_id, started, "blocked", "checks", failed, f"{failed} check(s) failed")

    promote()
    finish(run_id, started, "promoted", "promotion", 0, "all checks passed")


if __name__ == "__main__":
    main()