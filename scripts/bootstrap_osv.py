# File: scripts/bootstrap_osv.py
# Purpose: One-time load of the OSV PyPI all.zip into Bronze. Publishes one event per advisory, then sets the incremental watermark.
# Contents: main().
# Depends on: config.logging_setup, ingestion.kafka_producer (make_producer), ingestion.osv_client (run_osv_bootstrap), ingestion.ingest_catalog (build_osv_session).
# Used by: make bootstrap-osv and make bootstrap-osv-force. Never run by the Airflow DAG.

import argparse

from config.logging_setup import configure
from ingestion.ingest_catalog import build_osv_session
from ingestion.kafka_producer import make_producer
from ingestion.osv_client import run_osv_bootstrap


def main(argv=None):
    """Run the OSV bootstrap once.

    Flags:
        --force: Run the bootstrap again even if it already completed.

    Returns:
        Exit code 0 on success.
    """
    parser = argparse.ArgumentParser()
    parser.add_argument("--force", action="store_true",
                        help="Run the bootstrap again even if it already completed.")
    args = parser.parse_args(argv)

    configure()
    count = run_osv_bootstrap(build_osv_session(), producer=make_producer(), force=args.force)

    if count is None:
        print("OSV bootstrap already completed. Use --force to run it again.")
    else:
        print(f"OSV bootstrap done: {count} advisories loaded and published.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())