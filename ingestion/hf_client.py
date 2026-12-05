import random
import threading
import time
from dataclasses import dataclass

import requests

MAX_RETRIES = 5
HUB_ROOT = "https://huggingface.co"

@dataclass(frozen=True)
class Entity:
    name : str
    api_url : str
    id_field : str
    bronze_dir : str
    repo_type : str

MODELS = Entity(
    name ="hf_models",
    api_url =f"{HUB_ROOT}/api/models",
    id_field="id",
    bronze_dir="hf_models",
    repo_type="model"
)

DATASETS = Entity(
    name ="hf_datasets",
    api_url =f"{HUB_ROOT}/api/datasets",
    id_field="id",
    bronze_dir="hf_datasets",
    repo_type="dataset"
)

class RateGate:
    """Shared pause point. A 429 from any worker blocks every worker until the pause ends."""
    def __init__(self):
        self._lock = threading.Lock()
        self._resume_at = 0.0

    def wait(self):
        while True:
            with self._lock:
                remaining = self._resume_at - time.monotonic()
            if remaining <= 0:
                return
            time.sleep(remaining)

    def pause(self, seconds):
        with self._lock:
            self._resume_at = max(self._resume_at, time.monotonic() + seconds)

# Check whether next page exist
def next_link(response):
    nxt = response.links.get("next")
    return nxt["url"] if nxt else None


def fetch_catalog_pages(session, entity, params, max_pages=None):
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
        params = None
        if url is None:
            return
        

# Fetches the README.md and config.json content for model
def fetch_file(session, repo_id, filename, repo_type="model", gate=None):
    if repo_type == "model":
        file_url = f'{HUB_ROOT}/{repo_id}/resolve/main/{filename}'
    else:
        file_url = f'{HUB_ROOT}/datasets/{repo_id}/resolve/main/{filename}'

    max_retries = 5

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

        # Respect any pause set by another worker, before every attempt
        if gate is not None:
            gate.wait()

        try:
            response = session.get(file_url, timeout=30)
        except requests.RequestException:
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
            base_seconds = min(2 ** attempt, 300)

        sleep_seconds = base_seconds * random.uniform(0.5, 1.0)

        # Tell every other worker to hold off for the same duration
        if gate is not None and rate_limited:
            gate.pause(sleep_seconds)

        time.sleep(sleep_seconds)

    result["status"] = "retry_exhausted"
    return result



