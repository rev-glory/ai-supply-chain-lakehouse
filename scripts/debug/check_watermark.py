# File: scripts/debug/check_watermark.py
# Purpose: Prints the stored watermarks for the Hugging Face models, Hugging Face datasets, and OSV advisory sources, and the OSV bootstrap marker.
# Contents: Module-level query and print. No functions.
# Depends on: ingestion.db (transaction).
# Used by: Run by hand: python -m scripts.debug.check_watermark

"""
Debug helper: show the stored watermark for each ingestion source, and the OSV bootstrap marker.

A missing row means the source has not completed a successful run yet.
"""

from ingestion import db

with db.transaction() as conn:
    rows = conn.execute(
        "SELECT entity, last_modified FROM watermarks "
        "WHERE entity IN ('hf_models', 'hf_datasets', 'osv_pypi_advisories', 'osv_pypi_bootstrap') "
        "ORDER BY entity"
    ).fetchall()

for entity, value in rows:
    print(f"{entity}: {value}")