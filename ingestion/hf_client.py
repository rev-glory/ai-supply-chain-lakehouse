# File: ingestion/hf_client.py
# Purpose: Hugging Face Hub API client. Pages through the model and dataset catalogs and fetches repo files with retries and rate-limit handling.
# Contents: MAX_RETRIES, HUB_ROOT, Entity dataclass, MODELS and DATASETS entity definitions, RateGate, next_link(), fetch_catalog_pages(), fetch_file().
# Depends on: requests, and the Python standard library (random, threading, time, dataclasses).
# Used by: ingestion/ingest_catalog.py.

import random
import threading
import time
from dataclasses import dataclass

import requests

# Maximum attempts for one file fetch before giving up.
MAX_RETRIES = 5

# Base URL for the Hugging Face website and API.
HUB_ROOT = "https://huggingface.co"


@dataclass(frozen=True)
class Entity:
    """Describes one type of Hub entity (models or datasets)."""

    name: str
    api_url: str
    id_field: str
    bronze_dir: str
    repo_type: str


# Hub model entity: API listing URL, ID field, Bronze folder name, and repo type.
MODELS = Entity(
    name="hf_models",
    api_url=f"{HUB_ROOT}/api/models",
    id_field="id",
    bronze_dir="hf_models",
    repo_type="model",
)

# Hub dataset entity: API listing URL, ID field, Bronze folder name, and repo type.
DATASETS = Entity(
    name="hf_datasets",
    api_url=f"{HUB_ROOT}/api/datasets",
    id_field="id",
    bronze_dir="hf_datasets",
    repo_type="dataset",
)


class RateGate:
    """Shared pause point for worker threads.

    When one worker receives a 429, it calls pause(). Every worker that calls wait()
    then blocks until the pause ends.
    """

    def __init__(self):
        """Create the gate with no pause in effect."""
        self._lock = threading.Lock()
        self._resume_at = 0.0

    def wait(self):
        """Block until any active pause has ended. Returns immediately if none is active."""
        while True:
            with self._lock:
                remaining = self._resume_at - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(remaining)

    def pause(self, seconds):
        """Extend the pause so that workers wait at least `seconds` from now.

        Args:
            seconds: Length of the pause, measured from now.

        A shorter pause never shortens one that is already active.
        """
        with self._lock:
            self._resume_at = max(self._resume_at, time.monotonic() + seconds)


def next_link(response):
    """Return the URL of the next catalog page, or None if this is the last page.

    Args:
        response: A requests response whose headers may contain a Link header.

    Returns:
        The "next" URL from the Link header, or None.
    """
    nxt = response.links.get("next")
    return nxt["url"] if nxt else None


def fetch_catalog_pages(session, entity, params, max_pages=None):
    """Yield the JSON body of each catalog page, following Link headers.

    Args:
        session: requests.Session used for the HTTP calls.
        entity: Entity to list (MODELS or DATASETS).
        params: Query parameters for the first request. Ignored after the first page,
            because the next URL already includes them.
        max_pages: Stop after this many pages. None means read every page.

    Yields:
        The parsed JSON list for one page.

    Raises:
        RuntimeError: If any page returns a status other than 200.
    """
    url = entity.api_url
    page_number = 0

    while True:
        page_number += 1
        response = session.get(url, params=params, timeout=30)

        if response.status_code != 200:
            raise RuntimeError(f"{entity.name} page {page_number} failed : {response.status_code}")
        yield response.json()

        if max_pages is not None and page_number >= max_pages:
            return

        url = next_link(response)
        # The next URL carries its own query string, so the original params are dropped.
        params = None
        if url is None:
            return


def fetch_file(session, repo_id, filename, repo_type="model", gate=None):
    """Download one file from a Hub repo, with retries and rate-limit handling.

    Retry behavior:
        - 200: returns content with status "ok".
        - 401 or 403: returns status "gated". No retry.
        - 404: returns status "not_found". No retry.
        - Other 4xx (except 429): returns status "unavailable". No retry.
        - 429 and 5xx, or a network error: retried with exponential backoff, capped at 300 s.
          A Retry-After header in seconds is used when present.
        - After MAX_RETRIES attempts: returns status "retry_exhausted".

    Args:
        session: requests.Session used for the HTTP call.
        repo_id: Hub repo ID, for example "org/name".
        filename: File to fetch, for example "README.md".
        repo_type: "model" or "dataset". Selects the URL path.
        gate: Optional RateGate. When given, a 429 pauses all workers sharing it.

    Returns:
        A dict with repo_id, filename, repo_type, file_url, status, http_code, and content.
        content is the raw bytes on success, otherwise None.
    """
    if repo_type == "model":
        file_url = f"{HUB_ROOT}/{repo_id}/resolve/main/{filename}"
    else:
        file_url = f"{HUB_ROOT}/datasets/{repo_id}/resolve/main/{filename}"

    max_retries = MAX_RETRIES

    result = {
        "repo_id": repo_id,
        "filename": filename,
        "repo_type": repo_type,
        "file_url": file_url,
        "status": None,
        "http_code": None,
        "content": None,
    }

    for attempt in range(1, max_retries + 1):
        retry_after = None
        rate_limited = False

        # Hold this attempt if another worker has paused the gate.
        if gate is not None:
            gate.wait()

        try:
            response = session.get(file_url, timeout=30)
        except requests.RequestException:
            # Network error: treated like a retryable failure below.
            response = None

        if response is not None:
            http_status = response.status_code
            result["http_code"] = http_status

            if http_status == 200:
                result["status"] = "ok"
                result["content"] = response.content
                return result
            if http_status in (401, 403):
                result["status"] = "gated"
                return result
            if http_status == 404:
                result["status"] = "not_found"
                return result
            if http_status != 429 and http_status < 500:
                result["status"] = "unavailable"
                return result
            rate_limited = http_status == 429
            retry_after = response.headers.get("Retry-After")

        if attempt == max_retries:
            break

        if retry_after and retry_after.isdigit():
            base_seconds = int(retry_after)
        else:
            # Exponential backoff: 2, 4, 8, ... seconds, capped at 300.
            base_seconds = min(2**attempt, 300)

        # Jitter spreads retries out so workers do not all wake at the same moment.
        sleep_seconds = base_seconds * random.uniform(0.5, 1.0)

        # Tell every other worker to hold off for the same duration.
        if gate is not None and rate_limited:
            gate.pause(sleep_seconds)

        time.sleep(sleep_seconds)

    result["status"] = "retry_exhausted"
    return result