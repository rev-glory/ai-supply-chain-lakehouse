import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator

REPO = os.environ.get("LAKEHOUSE_REPO", str(Path(__file__).resolve().parent.parent))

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
    description="Ingest to Bronze, build Silver, then gate Gold promotion.",
    start_date=datetime(2026, 1, 1),
    schedule=None,          # manual trigger for the demo
    catchup=False,
    max_active_runs=1,      # never two runs writing the same state at once
    tags=["lakehouse"],
) as dag:

    # Retries off: a retry re-fetches everything and appends duplicate Bronze parts.
    ingest = make_task("ingest", "ingest", retries=0, timeout_hours=3)

    silver_models = make_task("silver_models", "silver-models", retries=1)
    silver_licenses = make_task("silver_licenses", "silver-licenses", retries=1)
    silver_lineage = make_task("silver_lineage", "silver-lineage", retries=1)
    silver_check = make_task("silver_check", "silver-check", retries=1)

    # Retries off: a blocked gate must stay blocked until someone looks at why.
    gold_gate = make_task("gold_gate", "gold-gate", retries=0)

    ingest >> silver_models >> silver_licenses >> silver_lineage >> silver_check >> gold_gate