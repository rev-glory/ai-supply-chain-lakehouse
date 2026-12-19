# File: scripts/debug/check_state.py
# Purpose: Prints the three most recent OSV advisory runs and the stored OSV watermark.
# Contents: Module-level queries and prints. No functions.
# Depends on: ingestion.db (transaction).
# Used by: Run by hand: python -m scripts.debug.check_state

"""
Debug helper: show recent OSV advisory runs and the OSV watermark.
"""

from ingestion import db

with db.transaction() as conn:
    runs = conn.execute(
        "SELECT run_id, status, rows_in, rows_out FROM runs "
        "WHERE entity = 'osv_pypi_advisories' ORDER BY started_at DESC LIMIT 3"
    ).fetchall()
    watermark = conn.execute(
        "SELECT entity, last_modified FROM watermarks WHERE entity = 'osv_pypi_advisories'"
    ).fetchall()

print(runs)
print(watermark)