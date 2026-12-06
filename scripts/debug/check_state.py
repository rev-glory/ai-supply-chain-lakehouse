# File: scripts/debug/check_state.py
# Purpose: Prints the three most recent OSV advisory runs and the stored OSV watermark from the state database.
# Contents: Module-level queries and prints. No functions.
# Depends on: Python standard library (sqlite3). Reads data/state/state.db, tables runs and watermarks.
# Used by: Run by hand when checking OSV ingestion: python scripts/debug/check_state.py

"""
Debug helper: show recent OSV advisory runs and the OSV watermark from the state database.
"""

import sqlite3

# Connection to the state database. Read-only use; no changes are written.
c = sqlite3.connect("data/state/state.db")

# Latest three OSV runs, newest first.
print(c.execute(
    "select run_id, status, rows_in, rows_out from runs "
    "where entity = 'osv_pypi_advisories' order by started_at desc limit 3"
).fetchall())

# Stored watermark for the OSV source, if one exists.
print(c.execute(
    "select entity, last_modified from watermarks where entity = 'osv_pypi_advisories'"
).fetchall())