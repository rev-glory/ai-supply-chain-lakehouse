# File: scripts/checks/run_counts.py
# Purpose: Print the counts needed to verify a rerun: recent runs from Postgres,
#          Bronze rows, and Silver rows and distinct model IDs. Output is JSON.
# Contents: recent_runs(), count_bronze_and_silver(), main().
# Depends on: ingestion.db, spark_jobs.silver_models (build_spark, BRONZE_MODELS, SILVER_MODELS), delta, pyspark.
# Used by: make run-counts.

import json
import os

from ingestion import db
from spark_jobs.silver_models import BRONZE_MODELS, SILVER_MODELS, build_spark


def recent_runs(limit: int = 5) -> list[dict]:
    """Return the most recent rows from the runs table, newest first."""
    with db.transaction() as conn:
        rows = conn.execute(
            "SELECT run_id, entity, status, rows_in, rows_out, started_at "
            "FROM runs ORDER BY started_at DESC LIMIT %s",
            (limit,),
        ).fetchall()
    return [
        {
            "run_id": r[0],
            "entity": r[1],
            "status": r[2],
            "rows_in": r[3],
            "rows_out": r[4],
            "started_at": r[5].isoformat(),
        }
        for r in rows
    ]


def count_bronze_and_silver(spark) -> dict:
    """Count Bronze payload rows and Silver model rows (total and distinct model_id)."""
    bronze_rows = spark.read.option("recursiveFileLookup", "true").json(BRONZE_MODELS).count()

    silver = {"rows": None, "distinct_model_id": None}
    if os.path.isdir(SILVER_MODELS):
        silver_df = spark.read.format("delta").load(SILVER_MODELS)
        silver["rows"] = silver_df.count()
        silver["distinct_model_id"] = silver_df.select("model_id").distinct().count()

    return {"bronze_rows": bronze_rows, "silver": silver}


def main() -> int:
    spark = build_spark()
    try:
        counts = count_bronze_and_silver(spark)
    finally:
        spark.stop()

    report = {"runs": recent_runs(), **counts}
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())