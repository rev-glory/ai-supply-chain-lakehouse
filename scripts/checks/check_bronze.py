# File: scripts/checks/check_bronze.py
# Purpose: Counts duplicate rows in Bronze across runs, and checks that repeated model payloads are identical.
# Contents: read_rows(), plus top-level code that loads model and file rows and prints duplicate counts.
# Depends on: Python standard library (glob, gzip, json, collections). Reads data/bronze gzip JSON Lines files.
# Used by: Run directly: python -m scripts.checks.check_bronze

"""
Checks the Bronze layer for duplicate ingestion across runs.

Overlap-window re-reads are expected, so duplicates are normal in Bronze.
Silver MERGE is what removes them. This script confirms that the duplicates
are exact copies (same payload hash), not silently different data.
"""

import glob
import gzip
import json
from collections import Counter


def read_rows(pattern):
    """Read every JSON Lines row from the gzip files that match a glob pattern.

    Args:
        pattern: Glob pattern for .jsonl.gz files, supports ** for subfolders.

    Returns:
        A list of dicts, one per line in the matched files.
    """
    rows = []
    for path in glob.glob(pattern, recursive=True):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            rows.extend(json.loads(line) for line in f)
    return rows


# Load all model and repo-file rows from Bronze.
models = read_rows("data/bronze/hf_models/**/*.jsonl.gz")
files = read_rows("data/bronze/hf_repo_files/**/*.jsonl.gz")

# Total rows in each Bronze table, across all runs.
print("model rows:", len(models))
print("file rows:", len(files))

# Model rows written by each run.
by_run = Counter(result["_run_id"] for result in models)
print("model rows per run:", dict(by_run))

# Extra copies of identical model payloads. Expected when the overlap window re-reads a record.
model_dupes = Counter(result["_payload_sha256"] for result in models)
print("identical model payloads:", sum(c - 1 for c in model_dupes.values() if c > 1))

# Extra copies of identical repo files (same repo, filename, and content hash).
file_keys = Counter((result["repo_id"], result["filename"], result["_payload_sha256"]) for result in files)
print("identical file payloads", sum(c - 1 for c in file_keys.values() if c > 1))

# Number of model IDs that appear in more than one Bronze row.
model_ids = Counter(json.loads(result["_payload"])["id"] for result in models)
multi = {k: v for k, v in model_ids.items() if v > 1}
print("models appearing in more than one row:", len(multi))

# Models that have more than one distinct payload hash. Expected when a model
# changed between runs, such as a new download count or lastModified value.
hashes_per_model = {}
for row in models:
    model_id = json.loads(row["_payload"])["id"]
    hashes_per_model.setdefault(model_id, set()).add(row["_payload_sha256"])
print("Models with more than one distinct payload:", sum(1 for hs in hashes_per_model.values() if len(hs) > 1))