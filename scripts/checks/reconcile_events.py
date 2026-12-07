# File: scripts/checks/reconcile_events.py
# Purpose: Compares consumed Kafka model events with Bronze model rows, run by run, in both directions. Exits non-zero if any run has a mismatch.
# Contents: BRONZE_MODELS and EVENTS_PATH paths, bronze_by_run(), events_by_run(), main().
# Depends on: Python standard library (glob, gzip, json, os, sys, collections). Reads data/bronze/hf_models and data/consumed/hf.models.changes.jsonl.
# Used by: The Makefile target reconcile (python -m scripts.checks.reconcile_events). Also referenced in the error message of silver_models.read_changed_bronze().

"""
Reconcile consumed Kafka events against Bronze, per run_id, in both directions.

Exit code 0: every event has a Bronze row, and every Bronze row has an event.
Exit code 1: at least one mismatch.
"""

import glob
import gzip
import json
import os
import sys
from collections import defaultdict

# Bronze source for model records.
BRONZE_MODELS = os.path.join("data", "bronze", "hf_models")

# Consumed event file for model changes.
EVENTS_PATH = os.path.join("data", "consumed", "hf.models.changes.jsonl")


def bronze_by_run(root):
    """Group Bronze model IDs by the run that wrote them.

    Args:
        root: Bronze folder for hf_models, searched recursively.

    Returns:
        A dict from run_id to the set of model IDs in that run.
    """
    out = defaultdict(set)
    for path in glob.glob(f"{root}/**/*.jsonl.gz", recursive=True):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            for line in f:
                row = json.loads(line)
                model_id = json.loads(row["_payload"])["id"]
                out[row["_run_id"]].add(model_id)
    return out


def events_by_run(path):
    """Group consumed event IDs by run.

    Args:
        path: Path to the consumed event file (JSON Lines).

    Returns:
        A dict from run_id to the set of model IDs in that run. Repeated events for the
        same model collapse into one entry.
    """
    out = defaultdict(set)
    with open(path, encoding="utf-8") as f:
        for line in f:
            event = json.loads(line)
            out[event["run_id"]].add(event["id"])
    return out


def main():
    """Compare Bronze and events for every run, print one line per run, and exit.

    Prints up to five example IDs for each side of a mismatch. Exits with status 1 if the
    event file is missing or any run has a mismatch, and 0 otherwise.
    """
    if not os.path.exists(EVENTS_PATH):
        print(f"FAIL: {EVENTS_PATH} not found. Run `make consume` first.")
        sys.exit(1)

    bronze = bronze_by_run(BRONZE_MODELS)
    events = events_by_run(EVENTS_PATH)

    mismatches = 0
    for run_id in sorted(set(bronze) | set(events)):
        b, e = bronze.get(run_id, set()), events.get(run_id, set())
        only_bronze, only_events = b - e, e - b
        status = "ok" if not only_bronze and not only_events else "MISMATCH"
        print(f"{status:9} run={run_id} bronze={len(b)} events={len(e)} "
              f"bronze_only={len(only_bronze)} events_only={len(only_events)}")
        if status != "ok":
            mismatches += 1
            for model_id in sorted(only_events)[:5]:
                print(f"    event without bronze row: {model_id}")
            for model_id in sorted(only_bronze)[:5]:
                print(f"    bronze row without event: {model_id}")

    print(f"\nruns checked: {len(set(bronze) | set(events))}  mismatched: {mismatches}")
    sys.exit(1 if mismatches else 0)


if __name__ == "__main__":
    main()