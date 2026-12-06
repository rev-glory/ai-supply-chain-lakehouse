# File: scripts/inspection/count_bronze.py
# Purpose: Counts Bronze rows by table and source. Optionally limits the count to specific run IDs.
# Contents: Module-level loop over all Bronze gzip files, with an optional run-ID filter from the command line. No functions.
# Depends on: Python standard library (gzip, json, sys, collections, pathlib). Reads data/bronze.
# Used by: Run by hand to see how many rows each Bronze table holds: python -m scripts.inspection.count_bronze [RUN_ID ...]

"""
Count Bronze rows by table and source.

Usage:
    python -m scripts.inspection.count_bronze               # all runs
    python -m scripts.inspection.count_bronze RUN_ID [...]  # only the given runs
"""

import gzip
import json
import sys
from collections import Counter
from pathlib import Path

# Root folder for Bronze tables.
BRONZE = Path("data/bronze")

# Run IDs given on the command line. Empty means count every run.
run_filter = set(sys.argv[1:])

# Row count keyed by (table name, _source value).
counts = Counter()
for path in BRONZE.rglob("*.jsonl.gz"):
    # The first folder under data/bronze is the table name.
    table = path.relative_to(BRONZE).parts[0]
    with gzip.open(path, "rt", encoding="utf-8") as f:
        for line in f:
            row = json.loads(line)
            if run_filter and row["_run_id"] not in run_filter:
                continue
            counts[(table, row["_source"])] += 1

# One line per table and source, sorted by name.
for (table, source), n in sorted(counts.items()):
    print(f"{table:30} {source:15} {n}")