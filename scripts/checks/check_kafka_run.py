# File: scripts/checks/check_kafka_run.py
# Purpose: Checks one ingest run end to end: Bronze model rows, Bronze repo-file rows, and the matching Kafka events in the consumed file. Exits non-zero on failure.
# Contents: BRONZE and CONSUMED paths, ENTITIES config, iter_bronze(), bronze_ids(), bronze_files(), event_ids(), check(), main().
# Depends on: Python standard library (argparse, glob, gzip, json, os, sys, collections). Reads data/bronze and data/consumed.
# Used by: Run by hand after an ingest run: python -m scripts.checks.check_kafka_run --entity models --run-id <RUN_ID> --expected N

"""
End-to-end check for one ingest run: Bronze rows, Kafka events, and their match.

Usage:
  python -m scripts.checks.check_kafka_run --entity models --run-id <RUN_ID> --expected 20 --max-repos 20
"""

import argparse
import glob
import gzip
import json
import os
import sys
from collections import Counter

# Root folder for Bronze tables.
BRONZE = os.path.join("data", "bronze")

# Folder holding the consumed event files.
CONSUMED = os.path.join("data", "consumed")

# Per-entity names: Bronze table for model rows, Bronze table for repo files, and the consumed event file.
ENTITIES = {
    "models": {"bronze": "hf_models", "files": "hf_models_repo_files",
               "topic_file": "hf.models.changes.jsonl"},
    "datasets": {"bronze": "hf_datasets", "files": "hf_datasets_repo_files",
                 "topic_file": "hf.datasets.changes.jsonl"},
}


def iter_bronze(table):
    """Yield every row from all .jsonl.gz files under one Bronze table.

    Args:
        table: Bronze table folder name, for example "hf_models".

    Yields:
        One parsed dict per line.
    """
    pattern = os.path.join(BRONZE, table, "**", "*.jsonl.gz")
    for path in glob.glob(pattern, recursive=True):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            for line in f:
                yield json.loads(line)


def bronze_ids(table, run_id):
    """Return the model IDs of all Bronze rows written by one run.

    Args:
        table: Bronze model table folder name.
        run_id: Run identifier to match.

    Returns:
        A list of model ID strings, one per row. Rows repeat if the table has duplicates.
    """
    return [json.loads(r["_payload"])["id"]
            for r in iter_bronze(table) if r["_run_id"] == run_id]


def bronze_files(table, run_id):
    """Return the repo-file rows written by one run.

    Args:
        table: Bronze repo-file table folder name.
        run_id: Run identifier to match.

    Returns:
        A list of Bronze row dicts.
    """
    return [r for r in iter_bronze(table) if r["_run_id"] == run_id]


def event_ids(topic_file, run_id):
    """Read the consumed event file and collect the IDs for one run.

    Args:
        topic_file: File name inside data/consumed.
        run_id: Run identifier to match.

    Returns:
        A tuple (ids, total). ids is the list of event IDs for the run. total is the number
        of lines for the run, which can be higher than len(ids) when a replay wrote duplicates.

    Raises:
        FileNotFoundError: If the consumed file does not exist.
    """
    ids, total = [], 0
    with open(os.path.join(CONSUMED, topic_file), encoding="utf-8") as f:
        for line in f:
            event = json.loads(line)
            if event.get("run_id") == run_id:
                ids.append(event["id"])
                total += 1
    return ids, total


def check(name, ok, detail=""):
    """Print one PASS or FAIL line.

    Args:
        name: Description of the check.
        ok: True if the check passed.
        detail: Optional text printed after the name.

    Returns:
        The value of ok, so results can be collected.
    """
    print(f"[{'PASS' if ok else 'FAIL'}] {name}  {detail}")
    return ok


def main():
    """Command-line entry point. Runs every check for one run and exits with 0 on pass, 1 on fail.

    Flags:
        --entity: "models" or "datasets".
        --run-id: Run identifier to check.
        --expected: Number of records the run collected.
        --max-repos: Repo limit used for the run, if any. Changes the expected file-row count.
    """
    p = argparse.ArgumentParser()
    p.add_argument("--entity", choices=ENTITIES, required=True)
    p.add_argument("--run-id", required=True)
    p.add_argument("--expected", type=int, required=True, help="records collected for this run")
    p.add_argument("--max-repos", type=int, default=None)
    a = p.parse_args()
    cfg = ENTITIES[a.entity]
    results = []

    # Bronze: model rows and repo file rows for this run.
    b_ids = bronze_ids(cfg["bronze"], a.run_id)
    results.append(check("bronze model rows == expected",
                         len(b_ids) == a.expected, f"{len(b_ids)} vs {a.expected}"))

    # Each repo produces two file rows: README.md and config.json.
    files = bronze_files(cfg["files"], a.run_id)
    repos = min(a.expected, a.max_repos) if a.max_repos else a.expected
    results.append(check("bronze file rows == 2 x repos",
                         len(files) == 2 * repos, f"{len(files)} vs {2 * repos}"))
    unique_files = {(r["repo_id"], r["filename"]) for r in files}
    results.append(check("no duplicate (repo, filename) in run",
                         len(unique_files) == len(files)))
    results.append(check("ok files have a payload",
                         all(r["_payload"] is not None for r in files if r["status"] == "ok")))
    print("  file statuses:", dict(Counter(r["status"] for r in files)))

    # Kafka: events for this run in the consumed file.
    try:
        e_ids, e_total = event_ids(cfg["topic_file"], a.run_id)
    except FileNotFoundError:
        results.append(check("consumed file exists", False, cfg["topic_file"]))
        e_ids, e_total = [], 0
    else:
        results.append(check("events for run == expected",
                             len(set(e_ids)) == a.expected,
                             f"{len(set(e_ids))} vs {a.expected}"))
        results.append(check("events match bronze ids exactly",
                             set(e_ids) == set(b_ids),
                             f"only_events={len(set(e_ids) - set(b_ids))} "
                             f"only_bronze={len(set(b_ids) - set(e_ids))}"))
        print(f"  event lines for run: {e_total} (repeats come from earlier replays)")

    passed = all(results)
    print("RESULT:", "PASS" if passed else "FAIL")
    sys.exit(0 if passed else 1)


if __name__ == "__main__":
    main()