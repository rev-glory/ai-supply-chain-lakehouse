# File: config/settings.py
# Purpose: Central configuration. Reads runtime settings from environment variables, with defaults.
# Contents: _int() helper, and module-level constants for paths, Hugging Face fetch settings, and OSV fetch settings.
# Depends on: Python standard library (os). Environment variables, optionally loaded from .env by the Makefile.
# Used by: ingestion/ modules and other code that needs paths or concurrency limits.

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

# SQLite file for watermarks, run records, and rejected records.
STATE_DB_PATH = os.environ.get("STATE_DB_PATH", "data/state/state.db")

# Hugging Face access token. None if not set; unauthenticated access still works, with lower rate limits.
HF_TOKEN = os.environ.get("HF_TOKEN")

# Number of worker threads that fetch README.md and config.json per repo.
HF_REPO_FETCH_CONCURRENCY = _int("HF_REPO_FETCH_CONCURRENCY", 8)

# Number of repos per Bronze part file. Each chunk is written once it completes.
HF_REPO_FETCH_CHUNK = _int("HF_REPO_FETCH_CHUNK", 500)

# Seconds to wait between file fetches. Can be a float. Default is 0 (no delay).
HF_FILE_FETCH_DELAY_S = float(os.environ.get("HF_FILE_FETCH_DELAY_S", "0"))

# Number of worker threads that fetch OSV advisories.
OSV_FETCH_CONCURRENCY = _int("OSV_FETCH_CONCURRENCY", 8)