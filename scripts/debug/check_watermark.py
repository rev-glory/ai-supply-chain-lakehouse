# File: scripts/debug/check_watermark.py
# Purpose: Prints the stored watermarks for the Hugging Face models, Hugging Face datasets, and OSV advisory sources.
# Contents: Module-level query and print. No functions.
# Depends on: Python standard library (sqlite3). Reads data/state/state.db, table watermarks.
# Used by: Run by hand when checking where each ingestion source left off: python scripts/debug/check_watermark.py

"""
Debug helper: show the stored watermark for each ingestion source.

A missing row means the source has not completed a successful run yet.
"""

import sqlite3

# Connection to the state database. Read-only use; no changes are written.
c = sqlite3.connect("data/state/state.db")

# Watermark for each of the three ingestion sources.
print(c.execute(
    "select entity, last_modified from watermarks where entity in ('hf_models','hf_datasets','osv_pypi_advisories')"
).fetchall())