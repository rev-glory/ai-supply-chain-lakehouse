import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

REPO = os.environ.get("LAKEHOUSE_REPO", str(Path(__file__).resolve().parent.parent))
BLOCKED_EXIT_CODE = 99  # scripts/gold_gate.py exits with this when the gate blocks


def make_task(task_id, target, retries=0, timeout_hours=2):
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
    schedule="0 2 * * * ",
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse"],
    params={
        "max_pages": Param(3, type="integer", minimum=1),
        "max_repos": Param(50, type="integer", minimum=1),
    },
) as dag:

    ensure_kafka = make_task("ensure_kafka", "up", retries=2)

    # Bounded HF sample, no OSV. A full catalog run is a separate manual `make ingest`.
    ingest = BashOperator(
        task_id="ingest",
        bash_command=(
            f"cd {REPO} && python -m ingestion.ingest_catalog "
            "--max-pages {{ params.max_pages }} --max-repos {{ params.max_repos }} --skip-osv"
        ),
        retries=0,  # a retry would append duplicate Bronze parts
        execution_timeout=timedelta(hours=1),
    )

    silver_models = make_task("silver_models", "silver-models", retries=1)
    silver_licenses = make_task("silver_licenses", "silver-licenses", retries=1)
    silver_lineage = make_task("silver_lineage", "silver-lineage", retries=1)

    # Deterministic check: a retry gives the same answer, so no retries.
    silver_check = make_task("silver_check", "silver-check", retries=0)

    # Calls the gate directly so exit code 99 is seen. A block becomes a skip, not a failure.
    gold_gate = BashOperator(
        task_id="gold_gate",
        bash_command=f"cd {REPO} && python -m scripts.gold_gate",
        skip_on_exit_code=BLOCKED_EXIT_CODE,
        retries=0,
        execution_timeout=timedelta(hours=1),
    )

    ensure_kafka >> ingest >> silver_models >> silver_licenses >> silver_lineage >> silver_check >> gold_gate