# File: dags/lakehouse_pipeline_dag.py
# Purpose: Airflow DAG that runs the daily lakehouse pipeline: Kafka check, bounded ingestion, Silver builds and checks, then the gated Gold build.
# Contents: REPO path, BLOCKED_EXIT_CODE, make_task() helper, and the lakehouse_pipeline DAG with its tasks and dependencies.
# Depends on: Airflow 2.x, the Makefile targets, and the modules ingestion.ingest_catalog and scripts.gates.gold_gate.
# Used by: The Airflow scheduler. Setup steps are in docs/AIRFLOW_SETUP.md.

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

# Project root. Set LAKEHOUSE_REPO if the DAG file is not inside the repo's dags/ folder.
REPO = os.environ.get("LAKEHOUSE_REPO", str(Path(__file__).resolve().parent.parent))

# Exit code scripts/gates/gold_gate.py uses when the gate blocks promotion.
BLOCKED_EXIT_CODE = 99


def make_task(task_id, target, retries=0, timeout_hours=2):
    """Create a BashOperator that runs one Makefile target from the project root.

    Args:
        task_id: Airflow task ID.
        target: Makefile target to run, for example "silver-models".
        retries: Number of Airflow retries for this task.
        timeout_hours: Maximum runtime before Airflow stops the task.

    Returns:
        A configured BashOperator.
    """
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {REPO} && make {target}",
        retries=retries,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(hours=timeout_hours),
    )


with DAG(
    dag_id="lakehouse_pipeline",
    description="Daily: ensure Kafka, ingest a bounded HF sample, build Silver, gate Gold.",
    start_date=datetime(2026, 12, 1),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse"],
    params={
        "max_pages": Param(3, type="integer", minimum=1),
        "max_repos": Param(50, type="integer", minimum=1),
    },
) as dag:

    # Start Kafka if it is not running. Retried twice in case the container is slow to start.
    ensure_kafka = make_task("ensure_kafka", "up", retries=2)

    # Bounded Hugging Face sample, no OSV. A full catalog run is a separate manual `make ingest`.
    # Not retried: a retry would append duplicate Bronze parts.
    ingest = BashOperator(
        task_id="ingest",
        bash_command=(
            f"cd {REPO} && python -m ingestion.ingest_catalog "
            "--max-pages {{ params.max_pages }} --max-repos {{ params.max_repos }} --skip-osv"
        ),
        retries=0,
        execution_timeout=timedelta(hours=1),
    )

    # Silver builds. Each is retried once; a rebuild from Bronze is safe to repeat.
    silver_models = make_task("silver_models", "silver-models", retries=1)
    silver_licenses = make_task("silver_licenses", "silver-licenses", retries=1)
    silver_lineage = make_task("silver_lineage", "silver-lineage", retries=1)

    # Checks are deterministic, so a retry would give the same answer. Not retried.
    silver_check = make_task("silver_check", "silver-check", retries=0)

    # Calls the gate directly so its exit code is seen. Exit 99 (blocked) is marked as skipped, not failed.
    gold_gate = BashOperator(
        task_id="gold_gate",
        bash_command=f"cd {REPO} && python -m scripts.gates.gold_gate",
        skip_on_exit_code=BLOCKED_EXIT_CODE,
        retries=0,
        execution_timeout=timedelta(hours=1),
    )

    # Run order: Kafka, ingest, Silver (models, licenses, lineage), Silver checks, Gold gate.
    ensure_kafka >> ingest >> silver_models >> silver_licenses >> silver_lineage >> silver_check >> gold_gate