# File: scripts/debug/check_gz_integrity.py
# Purpose: Opens every Bronze .jsonl.gz file and counts its lines, to find truncated or corrupt files.
# Contents: Module-level loop over glob results. No functions.
# Depends on: Python standard library (glob, gzip). Reads data/bronze.
# Used by: Run by hand when a Bronze read fails: python scripts/debug/check_gz_integrity.py

"""
Debug helper: check that every Bronze .jsonl.gz file can be read to the end.

Prints OK with the line count for each readable file, and BAD with the error for
each file that is truncated or corrupt.
"""

import glob
import gzip

# Scan every Bronze gzip file, at any depth.
for f in glob.glob("data/bronze/**/*.jsonl.gz", recursive=True):
    try:
        with gzip.open(f, "rt", encoding="utf-8") as fh:
            count = sum(1 for _ in fh)
        print("OK ", count, f)
    except (OSError, EOFError, UnicodeDecodeError) as exc:
        print("BAD", f, type(exc).__name__, exc)