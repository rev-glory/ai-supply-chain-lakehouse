# File: scripts/debug/check_run.py
# Purpose: Prints the three most recent OSV advisory runs: run ID, status, rows in, and rows out.
# Contents: Module-level query and print. No functions.
# Depends on: ingestion.db (transaction).
# Used by: Run by hand: python -m scripts.debug.check_run

"""
Debug helper: show the three most recent OSV advisory runs.
"""

from ingestion import db

with db.transaction() as conn:
    rows = conn.execute(
        "SELECT run_id, status, rows_in, rows_out FROM runs "
        "WHERE entity = 'osv_pypi_advisories' ORDER BY started_at DESC LIMIT 3"
    ).fetchall()

for row in rows:
    print(row)