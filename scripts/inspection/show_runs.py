# File: scripts/inspection/show_runs.py
# Purpose: Prints every ingestion run from Postgres, oldest first: run ID, entity, status, rows in, and rows out.
# Contents: Module-level query and print loop. No functions.
# Depends on: ingestion.db (transaction).
# Used by: Run by hand: python -m scripts.inspection.show_runs

"""
Show all ingestion runs recorded in the state database, oldest first.
"""

from ingestion import db

with db.transaction() as conn:
    rows = conn.execute(
        "SELECT run_id, entity, status, rows_in, rows_out FROM runs ORDER BY started_at"
    ).fetchall()

for row in rows:
    print(row)