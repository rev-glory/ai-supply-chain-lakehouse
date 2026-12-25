# File: config/settings.py
# Purpose: Central configuration. Reads runtime settings from environment variables, with defaults.
# Contents: _int() helper, Postgres settings, and module-level constants for paths, Hugging Face fetch settings, and OSV fetch settings.
# Depends on: Python standard library (os). Environment variables, optionally loaded from .env by the Makefile.
# Used by: ingestion/ modules, the Spark jobs, and any code that needs the database, paths, or concurrency limits.

import os


def _int(name: str, default: int) -> int:
    """Read an integer environment variable.

    Args:
        name: Environment variable name.
        default: Value used when the variable is not set.

    Returns:
        The variable's value as an int.

    Raises:
        ValueError: If the variable is set but is not a valid integer.
    """
    return int(os.environ.get(name, default))


# Watermark overlap: each HF run re-reads this many minutes before the last watermark.
OVERLAP_MINUTES = _int("OVERLAP_MINUTES", 15)

# Root folder for Bronze Delta/JSONL output.
BRONZE_ROOT = os.environ.get("BRONZE_ROOT", "data/bronze")

# Postgres connection for watermarks, run metrics, quality results, and rejected records.
POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "127.0.0.1")
POSTGRES_PORT = _int("POSTGRES_PORT", 5432)
POSTGRES_DB = os.environ.get("POSTGRES_DB", "lakehouse")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "lakehouse")

# No default for the password. It must come from the environment (.env), never from source code.
# The connection code reports a clear error when it is missing.
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "")

# Separate database for tests, so tests never touch the real audit data.
TEST_POSTGRES_DB = os.environ.get("TEST_POSTGRES_DB", "lakehouse_test")

# Hugging Face access token. None if not set; unauthenticated access still works, with lower rate limits.
HF_TOKEN = os.environ.get("HF_TOKEN")

# Number of worker threads that fetch README.md and config.json per repo.
HF_REPO_FETCH_CONCURRENCY = _int("HF_REPO_FETCH_CONCURRENCY", 16)

# Number of repos per Bronze part file. Each chunk is written once it completes.
HF_REPO_FETCH_CHUNK = _int("HF_REPO_FETCH_CHUNK", 500)

# Seconds to wait between file fetches. Can be a float. Default is 0 (no delay).
HF_FILE_FETCH_DELAY_S = float(os.environ.get("HF_FILE_FETCH_DELAY_S", "0"))

# Number of worker threads that fetch OSV advisories.
OSV_FETCH_CONCURRENCY = _int("OSV_FETCH_CONCURRENCY", 8)

# Days of overlap when reading modified_id.csv for OSV incremental sync.
OSV_OVERLAP_DAYS = _int("OSV_OVERLAP_DAYS", 1)

# Lineage parent ingestion. Maximum parent fetches per run, across models and datasets.
LINEAGE_FETCH_BUDGET = _int("LINEAGE_FETCH_BUDGET", 200)

# Maximum hops from a catalog model when queuing ancestors. Matches the Gold bridge depth cap.
LINEAGE_MAX_HOPS = _int("LINEAGE_MAX_HOPS", 25)

# Bronze Delta root on the object store. Layer prefix per v4 section 3.
BRONZE_DELTA_ROOT = os.environ.get("BRONZE_DELTA_ROOT", "s3://lakehouse/bronze")

# Retention for Bronze Delta, in days. Must exceed the slowest downstream lag (v4 section 5.4).
DELTA_RETENTION_DAYS = _int("DELTA_RETENTION_DAYS", 14)
# Hash-based change detection looks back this many days for the latest stored hash per key.

# Silver Delta root on the object store.
SILVER_DELTA_ROOT = os.environ.get("SILVER_DELTA_ROOT", "s3a://lakehouse/silver")

# Bronze Delta root as Spark sees it. Spark uses s3a://, delta-rs uses s3://.
BRONZE_SPARK_ROOT = os.environ.get("BRONZE_SPARK_ROOT", "s3a://lakehouse/bronze")

# Gold Delta root on the object store (v4 section 3). The gate points this at staging.
GOLD_DELTA_ROOT = os.environ.get("GOLD_DELTA_ROOT", "s3a://lakehouse/gold")