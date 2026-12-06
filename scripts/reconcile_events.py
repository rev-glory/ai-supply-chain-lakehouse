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

BRONZE_MODELS = os.path.join("data", "bronze", "hf_models")
EVENTS_PATH = os.path.join("data", "consumed", "hf.models.changes.jsonl")

def bronze_by_run(root):
    """Return {run_id: set of model ids} from Bronze hf_models."""
    out = defaultdict(set)
    for path in glob.glob(f"{root}/**/*.jsonl.gz", recursive=True):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            for line in f:
                row = json.loads(line)
                model_id = json.loads(row["_payload"])["id"]
                out[row["_run_id"]].add(model_id)
    return out


def events_by_run(path):
    """Return {run_id: set of model ids} from consumed events. Duplicates collapse in the set."""
    out = defaultdict(set)
    with open(path, encoding="utf-8") as f:
        for line in f:
            event = json.loads(line)
            out[event["run_id"]].add(event["id"])
    return out


def main():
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

