# File: scripts/bootstrap_state.py
# Purpose: Create the Postgres state database and its tables (watermarks, runs, known_ids,
#          lineage_queue, rejected_records, gold_runs). Safe to rerun.
# Contents: main().
# Depends on: ingestion.db (ensure_schema), Postgres running (make up).
# Used by: make bootstrap.

from ingestion import db


def main() -> int:
    db.ensure_schema()
    print("State schema ready.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())