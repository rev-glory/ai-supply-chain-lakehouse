# File: ingestion/lineage.py
# Purpose: Lineage parent ingestion. Queues base_model and dataset parents referenced by ingested models, fetches them within a per-run budget, writes them to Bronze Delta, and marks each as ok or unresolvable.
# Contents: API_BASE, lineage_refs(), enqueue_refs(), fetch_parent(), expand_lineage().
# Depends on: config.settings (LINEAGE_FETCH_BUDGET, LINEAGE_MAX_HOPS), ingestion.state_store, ingestion.bronze_writer (write_entity_rows), ingestion.kafka_producer, requests.
# Used by: ingestion/ingest_catalog.py (enqueue_refs in run_entity, expand_lineage in main).

import hashlib
import json
import logging
import time
from collections import Counter
from datetime import UTC, datetime
from uuid import uuid4

import requests

from config.settings import LINEAGE_FETCH_BUDGET, LINEAGE_MAX_HOPS
from ingestion import state_store
from ingestion.bronze_writer import write_entity_rows
from ingestion.kafka_producer import HF_DATASETS_TOPIC, HF_MODELS_TOPIC, publish_records

log = logging.getLogger(__name__)

# Single-repo metadata endpoints, by kind.
API_BASE = {
    "models": "https://huggingface.co/api/models/",
    "datasets": "https://huggingface.co/api/datasets/",
}

# Bronze Delta table name and change topic, by kind.
BRONZE_TABLE = {"models": "hf_models", "datasets": "hf_datasets"}
TOPIC = {"models": HF_MODELS_TOPIC, "datasets": HF_DATASETS_TOPIC}

# Statuses that mean the parent cannot be read: missing, gated, or private.
UNRESOLVABLE_CODES = {401, 403, 404}

# Statuses that are worth retrying.
RETRYABLE_CODES = {429, 500, 502, 503, 504}

# Attempts per parent within one run. Each retry waits longer than the last.
MAX_ATTEMPTS = 5
BASE_BACKOFF_S = 2

# base_model prefixes, longest first so the relation is removed correctly.
BASE_PREFIXES = (
    "base_model:finetune:",
    "base_model:quantized:",
    "base_model:adapter:",
    "base_model:merge:",
    "base_model:",
)


def _new_run_id():
    """Return a run identifier in the same format as the catalog runs."""
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + uuid4().hex[:8]


def lineage_refs(tags):
    """Return (kind, repo_id) pairs for the parents named in a model's tags.

    base_model tags give kind "models". dataset tags give kind "datasets".
    arxiv and other tags are ignored. Repo IDs are lowercased, as Silver expects.

    Args:
        tags: The tags list from a model record, or None.

    Returns:
        A list of (kind, repo_id) tuples.
    """
    refs = []
    for tag in tags or []:
        if not isinstance(tag, str):
            continue
        text = tag.strip().lower()
        if text.startswith("dataset:"):
            repo = text[len("dataset:"):]
            if repo:
                refs.append(("datasets", repo))
        elif text.startswith("base_model:"):
            repo = None
            for prefix in BASE_PREFIXES:
                if text.startswith(prefix):
                    repo = text[len(prefix):]
                    break
            if repo:
                refs.append(("models", repo))
    return refs


def enqueue_refs(records, depth):
    """Queue the parents referenced by records, skipping known repos and repos already queued.

    Args:
        records: Model records (dicts with a tags field).
        depth: Hop depth of these parents. Parents deeper than LINEAGE_MAX_HOPS are not queued.

    Returns:
        The number of parents newly queued.
    """
    if depth > LINEAGE_MAX_HOPS:
        return 0
    queued = 0
    for record in records:
        for kind, repo_id in lineage_refs(record.get("tags")):
            if state_store.is_known(kind, repo_id):
                continue
            if state_store.enqueue_lineage(kind, repo_id, depth):
                queued += 1
    return queued


def _retry_after(resp, default):
    """Return the Retry-After header in seconds, or default if it is missing or invalid."""
    raw = resp.headers.get("Retry-After")
    try:
        return int(raw) if raw is not None else default
    except ValueError:
        return default


def fetch_parent(session, kind, repo_id):
    """Fetch one parent's metadata, retrying transient failures.

    Args:
        session: requests.Session for the Hub API.
        kind: "models" or "datasets".
        repo_id: Repo ID, lowercased.

    Returns:
        A tuple (status, record). status is "ok" (record is the JSON body),
        "unresolvable" (record is None), or "retry" (attempts exhausted, record is None).
    """
    url = API_BASE[kind] + repo_id
    for attempt in range(1, MAX_ATTEMPTS + 1):
        wait = BASE_BACKOFF_S * 2 ** attempt
        try:
            resp = session.get(url, timeout=60)
        except requests.RequestException as exc:
            log.warning("lineage fetch network error", extra={"url": url, "attempt": attempt, "error": str(exc)})
        else:
            if resp.status_code == 200:
                return "ok", resp.json()
            if resp.status_code in UNRESOLVABLE_CODES:
                return "unresolvable", None
            if resp.status_code not in RETRYABLE_CODES:
                log.warning("lineage fetch unexpected status", extra={"url": url, "http_code": resp.status_code})
                return "retry", None
            wait = _retry_after(resp, wait)
            log.warning("lineage fetch retry", extra={"url": url, "http_code": resp.status_code, "attempt": attempt})
        if attempt < MAX_ATTEMPTS:
            time.sleep(min(wait, 300))
    return "retry", None


def _entity_row(started, run_id, kind, repo_id, record):
    """Build one Bronze row for a fetched parent, matching ENTITY_SCHEMA."""
    payload = json.dumps(record)
    return {
        "entity_id": repo_id,
        "_run_id": run_id,
        "_ingested_at_utc": started.isoformat(),
        "_source_url": API_BASE[kind] + repo_id,
        "_source": "hf_lineage",
        "_payload": payload,
        "_payload_sha256": hashlib.sha256(payload.encode("utf-8")).hexdigest(),
        "ingestion_date": started.strftime("%Y-%m-%d"),
    }


def expand_lineage(session, producer, budget=LINEAGE_FETCH_BUDGET, run_id=None):
    """Fetch up to budget pending parents, write them to Bronze Delta, publish, and update their status.

    Order for each kind: Bronze write, publish, then mark ok. A parent is marked ok only
    after its publish succeeds. Unresolvable parents are recorded in rejected_records.
    Transient failures stay pending for the next run.

    Args:
        session: requests.Session for the Hub API.
        producer: Kafka producer. Required.
        budget: Maximum number of parent fetches this run.
        run_id: Run identifier. Generated if None.

    Returns:
        A dict of counts by status: ok, unresolvable, retry.

    Raises:
        ValueError: If producer is None.
    """
    if producer is None:
        raise ValueError("expand_lineage requires a Kafka producer")

    run_id = run_id or _new_run_id()
    started = datetime.now(UTC)
    counts = Counter()
    fetched = {"models": [], "datasets": []}
    outcomes = []

    for kind, repo_id, depth in state_store.pending_lineage(budget):
        status, record = fetch_parent(session, kind, repo_id)
        counts[status] += 1
        outcomes.append((kind, repo_id, status))
        if status == "ok":
            fetched[kind].append((repo_id, record))
            # Queue this parent's own parents now, so they are not lost if a later step fails.
            if kind == "models":
                enqueue_refs([record], depth=depth + 1)

    for kind in ("models", "datasets"):
        items = fetched[kind]
        if not items:
            continue
        rows = [_entity_row(started, run_id, kind, repo_id, record) for repo_id, record in items]
        write_entity_rows(BRONZE_TABLE[kind], rows)
        events = [
            {
                "id": record["id"],
                "last_modified": record.get("lastModified"),
                "downloads": record.get("downloads"),
                "run_id": run_id,
                "schema_version": 1,
            }
            for _, record in items
        ]
        publish_records(producer, TOPIC[kind], events, key_field="id")
        for repo_id, _ in items:
            state_store.add_known_ids(kind, [repo_id])
            state_store.set_lineage_status(kind, repo_id, "ok", run_id)

    rejects = []
    for kind, repo_id, status in outcomes:
        if status == "unresolvable":
            state_store.set_lineage_status(kind, repo_id, "unresolvable", run_id)
            rejects.append((f"{kind}:{repo_id}", "lineage_fetch", "unresolvable_parent", None))
        elif status == "retry":
            state_store.set_lineage_status(kind, repo_id, "pending", run_id)
    state_store.record_rejects(run_id, "lineage_queue", rejects)

    log.info("lineage run done", extra={
        "run_id": run_id,
        "budget": budget,
        "ok": counts["ok"],
        "unresolvable": counts["unresolvable"],
        "retry": counts["retry"],
        "pending_remaining": state_store.count_pending(),
    })
    return dict(counts)