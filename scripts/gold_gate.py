"""
Promotion gate for Gold.

1. Clear data/gold_staging and seed it with the published daily metrics history.
2. Build Gold into staging (GOLD_ROOT points at staging).
3. If GOLD_GATE_BREAK=1, delete one row from staging to simulate a failure.
4. Run scripts.check_gold against staging.
5. Promote staging to data/gold only if the build and every check pass.
6. Record the run in gold_runs in the state DB.

Run: python -m scripts.gold_gate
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

PUBLISHED = os.path.join("data", "gold")
STAGING = os.path.join("data", "gold_staging")
PREVIOUS = os.path.join("data", "gold_previous")
DAILY_METRICS = "fact_model_daily_metrics"

BLOCKED_EXIT_CODE = 99

FAIL_LINE = re.compile(r"^\[FAIL\]")

def decide(exit_code):
    return "promoted" if exit_code == 0 else "blocked"

def count_failures(output):
    return sum(1 for line in output.splitlines() if FAIL_LINE.match(line))

def run_step(module, root):
    env = {**os.environ, "GOLD_ROOT": root}
    proc = subprocess.run(
        [sys.executable, "-m", module], env=env, capture_output=True, text=True
    )
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    return proc

def seed_daily_metrics():
    """Keep the snapshot history: copy the published daily metrics into staging,
    so the MERGE appends to it instead of starting from nothing."""
    src = os.path.join(PUBLISHED, DAILY_METRICS)
    dst = os.path.join(STAGING, DAILY_METRICS)
    if os.path.exists(src):
        shutil.copytree(src, dst)



def break_staging_row():
    """Demo only: remove one fact row from staging so the checks must fail.
    Never touches the published folder."""
    spark = build_spark()
    path = os.path.join(STAGING, "fact_models")
    victim = spark.read.format("delta").load(path).select("model_id").limit(1).collect()[0]["model_id"]
    DeltaTable.forPath(spark, path).delete(f"model_id = '{victim.replace(chr(39), chr(39) * 2)}'")
    spark.stop()
    print(f"[DEMO] removed fact_models row for {victim} in staging")



def promote(staging=STAGING, published=PUBLISHED, previous=PREVIOUS):
    """Swap staging into place. If the swap fails, the published folder is restored."""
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
    finished = datetime.now(UTC).isoformat()
    record_run(run_id, started, finished, status, stage, failed_checks, detail)
    print(f"\nGate result: {status} (stage: {stage}, failed checks: {failed_checks})")
    sys.exit(0 if status == "promoted" else BLOCKED_EXIT_CODE)



def main():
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

    check = run_step("scripts.check_gold", STAGING)
    failed = count_failures(check.stdout)
    if decide(check.returncode) == "blocked":
        finish(run_id, started, "blocked", "checks", failed, f"{failed} check(s) failed")

    promote()
    finish(run_id, started, "promoted", "promotion", 0, "all checks passed")


if __name__ == "__main__":
    main()

    

