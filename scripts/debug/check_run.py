# File: scripts/debug/check_runs.py
# Purpose: Prints the three most recent OSV advisory runs from the state database: run ID, status, rows in, and rows out.
# Contents: Module-level query and print. No functions.
# Depends on: Python standard library (sqlite3). Reads data/state/state.db, table runs.
# Used by: Run by hand when checking OSV ingestion: python scripts/debug/check_runs.py

"""
Debug helper: show the three most recent OSV advisory runs from the state database.
"""

import sqlite3

# Connection to the state database. Read-only use; no changes are written.
c = sqlite3.connect("data/state/state.db")

# Latest three runs for the OSV source, newest first.
rows = c.execute(
    "select run_id, status, rows_in, rows_out from runs "
    "where entity = 'osv_pypi_advisories' order by started_at desc limit 3"
).fetchall()
print(rows)