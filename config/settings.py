import os


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))

OVERLAP_MINUTES = _int("OVERLAP_MINUTES", 15)
BRONZE_ROOT = os.environ.get("BRONZE_ROOT","data/bronze")
STATE_DB_PATH = os.environ.get("STATE_DB_PATH", "data/state/state.db")
HF_REPO_FETCH_CONCURRENCY = _int("HF_REPO_FETCH_CONCURRENCY" , 16)
HF_TOKEN = os.environ.get("HF_TOKEN")