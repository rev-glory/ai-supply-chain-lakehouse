# File: scripts/inspection/show_runs.py
# Purpose: Prints every ingestion run from the state database, oldest first: run ID, entity, status, rows in, and rows out.
# Contents: Module-level query and print loop. No functions.
# Depends on: config.settings (STATE_DB_PATH), Python standard library (sqlite3). Reads the runs table in the state database.
# Used by: Run by hand to review ingestion history: python -m scripts.inspection.show_runs

"""
Show all ingestion runs recorded in the state database, oldest first.
"""

import sqlite3

from config.settings import STATE_DB_PATH

# Read-only query. The connection is closed when the with-block ends.
with sqlite3.connect(STATE_DB_PATH) as conn:
    for row in conn.execute(
        "SELECT run_id, entity, status, rows_in, rows_out FROM runs ORDER BY started_at"
    ):
        print(row)