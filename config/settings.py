import os


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))

OVERLAP_MINUTES = _int("OVERLAP_MINUTES", 15)
BRONZE_ROOT = os.environ.get("BRONZE_ROOT","data/bronze")
STATE_DB_PATH = os.environ.get("STATE_DB_PATH", "data/state/state.db")
HF_TOKEN = os.environ.get("HF_TOKEN")

HF_REPO_FETCH_CONCURRENCY = _int("HF_REPO_FETCH_CONCURRENCY" , 8)
HF_REPO_FETCH_CHUNK = _int("HF_REPO_FETCH_CHUNK", 500) # repos per Bronze part file
HF_FILE_FETCH_DELAY_S = float(os.environ.get("HF_FILE_FETCH_DELAY_S", "0"))   # replaces hard-coded 0.2

OSV_FETCH_CONCURRENCY = _int("OSV_FETCH_CONCURRENCY", 8)