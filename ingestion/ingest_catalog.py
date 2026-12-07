# File: ingestion/ingest_catalog.py
# Purpose: Runs the Hugging Face ingestion: lists new models and datasets, fetches their repo files, writes Bronze, publishes change events to Kafka, then optionally runs the OSV pipeline.
# Contents: Query parameter constants, collect_new_records(), build_record_row(), build_file_row(), fetch_repo_files(), build_change_event(), run_entity(), build_hf_session(), build_osv_session(), main().
# Depends on: config.settings, config.logging_setup, ingestion.hf_client, ingestion.io_utils, ingestion.kafka_producer, ingestion.osv_client, ingestion.state_store, ingestion.timeutil, requests.
# Used by: The Makefile targets ingest and ingest-sample, and the Airflow DAG (dags/lakehouse_pipeline_dag.py).

import argparse
import hashlib
import json
import logging
import os
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from uuid import uuid4
from storage.s3_client import upload_bronze_files

import requests
from requests.adapters import HTTPAdapter

from config.logging_setup import configure
from config.settings import (
    BRONZE_ROOT,
    HF_FILE_FETCH_DELAY_S,
    HF_REPO_FETCH_CHUNK,
    HF_REPO_FETCH_CONCURRENCY,
    HF_TOKEN,
    OSV_FETCH_CONCURRENCY,
    OVERLAP_MINUTES,
)
from ingestion.hf_client import (
    DATASETS,
    MODELS,
    Entity,
    RateGate,
    fetch_catalog_pages,
    fetch_file,
)
from ingestion.io_utils import write_jsonl_gz
from ingestion.kafka_producer import (
    HF_DATASETS_TOPIC,
    HF_MODELS_TOPIC,
    make_producer,
    publish_records,
)
from ingestion.osv_client import run_osv_pipeline
from ingestion.state_store import (
    connect,
    finish_run,
    get_watermark,
    set_watermark,
    start_run,
)
from ingestion.timeutil import parse_ts

log = logging.getLogger(__name__)

# Not used in this module. Kept for reference. Source URLs are built from Entity.api_url.
BASE_URL = "https://huggingface.co/api/models"

# Listing parameters: newest first, by last-modified time, 20 per page.
BASE_PARAMS = {"sort": "lastModified", "direction": -1, "limit": 20}

# Extra fields requested from the API for models.
MODEL_EXPAND = [
    "author", "createdAt", "lastModified", "downloads", "downloadsAllTime",
    "likes", "tags", "library_name", "gated", "private", "siblings",
]

# Extra fields requested from the API for datasets. Same as models, without library_name.
DATASET_EXPAND = [
    "author", "createdAt", "lastModified", "downloads", "downloadsAllTime",
    "likes", "tags", "gated", "private", "siblings",
]

MODEL_FIRST_PAGE_PARAMS = {**BASE_PARAMS, "expand[]": MODEL_EXPAND}
DATASET_FIRST_PAGE_PARAMS = {**BASE_PARAMS, "expand[]": DATASET_EXPAND}

# Files downloaded for each repo.
REPO_FILENAMES = ["README.md", "config.json"]


def collect_new_records(session, entity, prev_watermark, max_pages=None):
    """List catalog pages and keep records changed since the previous run.

    Stops at the first page that contains a record older than the overlap cutoff.
    The overlap window re-reads a little before the last watermark, so late updates are not missed.

    Args:
        session: requests.Session for the API calls.
        entity: Entity to list (MODELS or DATASETS).
        prev_watermark: Watermark from the last successful run, or None on the first run.
        max_pages: Maximum number of pages to read, or None for all.

    Returns:
        A tuple (new_records, new_watermark). new_watermark is the newest lastModified seen,
        or None if no records were kept.
    """
    overlap_cutoff = prev_watermark - timedelta(minutes=OVERLAP_MINUTES) if prev_watermark else None
    new_records, new_watermark = [], None
    params = MODEL_FIRST_PAGE_PARAMS if entity.name == "hf_models" else DATASET_FIRST_PAGE_PARAMS

    for page in fetch_catalog_pages(session, entity, params, max_pages):
        reached_cutoff = False
        for record in page:
            ts = parse_ts(record["lastModified"])
            if overlap_cutoff and ts < overlap_cutoff:
                reached_cutoff = True
                continue
            new_records.append(record)
            if new_watermark is None or ts > new_watermark:
                new_watermark = ts
        if reached_cutoff:
            break

    return new_records, new_watermark


def build_record_row(run_started_at, run_id, entity, record):
    """Build one Bronze row for a catalog record.

    Args:
        run_started_at: UTC datetime when the run began.
        run_id: Run identifier written to every row.
        entity: Entity the record belongs to.
        record: Parsed JSON record from the listing API.

    Returns:
        A dict with the Bronze columns, including the full record as a JSON string in _payload.
    """
    payload = json.dumps(record)
    return {
        "_run_id": run_id,
        "_ingested_at_utc": run_started_at.isoformat(),
        "_source_url": f"{entity.api_url}/{record[entity.id_field]}",
        "_source": "hf_api",
        "_payload": payload,
        "_payload_sha256": hashlib.sha256(payload.encode("utf-8")).hexdigest(),
    }


def build_file_row(run_started_at, run_id, result):
    """Build one Bronze row for a fetched repo file.

    Args:
        run_started_at: UTC datetime when the run began.
        run_id: Run identifier written to the row.
        result: Result dict returned by hf_client.fetch_file().

    Returns:
        A dict with the Bronze columns. _payload and _payload_sha256 are None when no content was fetched.
    """
    content = result["content"]
    return {
        "_run_id": run_id,
        "_ingested_at_utc": run_started_at.isoformat(),
        "_source_url": result["file_url"],
        "_source": "hf_raw",
        "repo_id": result["repo_id"],
        "filename": result["filename"],
        "repo_type": result["repo_type"],
        "status": result["status"],
        "http_code": result["http_code"],
        # Bytes are decoded leniently, so non-UTF-8 files are stored with replacement characters.
        "_payload": content.decode("utf-8", errors="replace") if content is not None else None,
        "_payload_sha256": hashlib.sha256(content).hexdigest() if content is not None else None,
    }


def fetch_repo_files(session, entity, repos, workers, gate):
    """Fetch README.md and config.json for each repo, using a thread pool.

    Args:
        session: requests.Session for the file downloads.
        entity: Entity whose repos are being fetched.
        repos: List of catalog records.
        workers: Number of threads.
        gate: RateGate shared by all workers.

    Returns:
        A list of fetch result dicts, in the same order as the (repo, filename) jobs.
    """
    jobs = [(r[entity.id_field], f) for r in repos for f in REPO_FILENAMES]

    def work(job):
        """Fetch one (repo_id, filename) pair."""
        repo_id, filename = job
        gate.wait()
        if HF_FILE_FETCH_DELAY_S:
            time.sleep(HF_FILE_FETCH_DELAY_S)
        return fetch_file(session, repo_id, filename, repo_type=entity.repo_type, gate=gate)

    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(work, jobs))  # pool.map keeps input order


def build_change_event(run_id, entity, record):
    """Build a small Kafka message for one changed record.

    The message identifies the change only. The full record is stored in Bronze.

    Args:
        run_id: Run identifier.
        entity: Entity the record belongs to.
        record: Parsed JSON record from the listing API.

    Returns:
        A dict with id, last_modified, downloads, run_id, and schema_version.
    """
    return {
        "id": record[entity.id_field],
        "last_modified": record.get("lastModified"),
        "downloads": record.get("downloads"),
        "run_id": run_id,
        "schema_version": 1,
    }


def run_entity(session, entity: Entity, bronze_root=BRONZE_ROOT, max_pages=None, max_repos=None, producer=None):
    """Run one ingestion pass for an entity: list, fetch files, write Bronze, publish events.

    The watermark moves only after the Kafka publish succeeds. If anything fails, the run is
    recorded as failed and the watermark stays where it was, so the next run retries the same records.

    Args:
        session: requests.Session for the Hub API and file downloads.
        entity: Entity to ingest (MODELS or DATASETS).
        bronze_root: Root folder for Bronze output.
        max_pages: Maximum catalog pages to read, or None for all.
        max_repos: Maximum repos to fetch files for, or None for all.
        producer: Kafka producer, or None to skip publishing events.

    Returns:
        A dict with "models" (number of model rows written) and "files" (number of file rows written).

    Raises:
        Exception: Re-raises any error after recording the run as failed.
    """
    run_started_at = datetime.now(UTC)
    partition_date = run_started_at.strftime("%Y-%m-%d")
    run_id = run_started_at.strftime("%Y%m%dT%H%M%SZ") + uuid4().hex[:8]

    bronze_models_path = os.path.join(
        bronze_root, entity.bronze_dir, f"ingestion_date={partition_date}/run_id={run_id}/part-0001.jsonl.gz"
    )

    bronze_repo_files_dir = os.path.join(
        bronze_root, f"{entity.bronze_dir}_repo_files", f"ingestion_date={partition_date}", f"run_id={run_id}"
    )

    def bronze_repo_files_path(part):
        """Return the path of one repo-file part file in this run's folder."""
        return os.path.join(bronze_repo_files_dir, f"part-{part:04d}.jsonl.gz")

    # Read the watermark from the last successful run.
    previous_watermark = get_watermark(entity.name)

    # Record the run start in the state database.
    start_run(run_id, entity.name)

    rows_in = 0
    rows_out = 0
    model_rows = []
    bronze_files = []

    try:
        # List new records since the watermark.
        new_records, new_watermark = collect_new_records(session, entity, previous_watermark, max_pages)
        rows_in = len(new_records)

        log.info("records collected", extra={"run_id": run_id, "entity": entity.name, "records": rows_in})

        # Fetch repo files in chunks. Each chunk is written to Bronze as soon as it completes,
        # so a long run leaves partial progress on disk.
        gate = RateGate()
        targets = new_records if max_repos is None else new_records[:max_repos]
        status_counts = Counter()
        rows_out_files = 0
        part = 0

        for part, start in enumerate(
            range(0, len(targets), HF_REPO_FETCH_CHUNK), start=1
        ):
            chunk = targets[start:start + HF_REPO_FETCH_CHUNK]
            results = fetch_repo_files(session, entity, chunk, HF_REPO_FETCH_CONCURRENCY, gate)
            file_rows = [build_file_row(run_started_at, run_id, r) for r in results]

            part += 1
            file_path = bronze_repo_files_path(part)
            write_jsonl_gz(file_path, file_rows)
            bronze_files.append(file_path)

            status_counts.update(r["status"] for r in file_rows)
            rows_out_files += len(file_rows)

            log.info("chunk done", extra={"run_id": run_id, "entity": entity.name,
                              "part": part, "rows": len(file_rows),
                              "done": min(start + HF_REPO_FETCH_CHUNK, len(targets)),
                              "total": len(targets)})

        log.info(
            "fetch summary",
            extra={"run_id": run_id, "entity": entity.name, "summary": dict(status_counts)},
        )

        # Build one Bronze row per record, with the full JSON payload.
        model_rows = [build_record_row(run_started_at, run_id, entity, record) for record in new_records]
        rows_out = len(model_rows) + rows_out_files

        # Write the record rows to Bronze.
        if model_rows:
            write_jsonl_gz(bronze_models_path, model_rows)
            bronze_files.append(bronze_models_path)

        # Upload completed files to S3 before publishing or advancing the watermark.
        if bronze_files:
            uploaded_uris = upload_bronze_files(
                files=bronze_files,
                bronze_root=bronze_root,
            )
            log.info(
                "Bronze files uploaded to S3",
                extra={
                    "run_id": run_id,
                    "entity": entity.name,
                    "uploaded_files": len(uploaded_uris),
                },
            )

        # Publish change events, then move the watermark. Order matters: the watermark moves
        # only after a successful publish.
        if new_watermark is not None:
            if producer is not None and new_records:
                topic = HF_MODELS_TOPIC if entity.name == "hf_models" else HF_DATASETS_TOPIC
                events = [build_change_event(run_id, entity, record) for record in new_records]
                publish_records(producer, topic, events, key_field="id")

            set_watermark(entity.name, new_watermark)

        # Mark the run as successful.
        finish_run(run_id, "success", rows_in, rows_out)

    except Exception:
        finish_run(run_id, "failed", rows_in, rows_out)
        raise

    return {"models": len(model_rows), "files": rows_out_files}


def build_hf_session(token=HF_TOKEN):
    """Create the requests session for Hugging Face calls.

    Args:
        token: Hugging Face token. The Authorization header is added only when this is set.

    Returns:
        A configured requests.Session.
    """
    session = requests.Session()
    # One connection per worker. pool_block makes extra requests wait instead of opening new sockets.
    # max_retries=0 because retries are handled in hf_client.fetch_file().
    adapter = HTTPAdapter(pool_maxsize=HF_REPO_FETCH_CONCURRENCY, pool_block=True, max_retries=0)
    session.mount("https://", adapter)
    if token:
        session.headers["Authorization"] = f"Bearer {token}"
    return session


def build_osv_session():
    """Create the requests session for OSV downloads.

    Returns:
        A configured requests.Session with a connection pool sized to OSV_FETCH_CONCURRENCY.
    """
    session = requests.Session()
    session.mount("https://", HTTPAdapter(pool_maxsize=OSV_FETCH_CONCURRENCY, pool_block=True, max_retries=0))
    return session


def main():
    """Command-line entry point. Runs the Hugging Face ingestion for models and datasets, then OSV.

    Flags:
        --max-pages: Limit catalog pages per entity.
        --max-repos: Limit repos whose files are fetched per entity.
        --skip-osv: Do not run the OSV pipeline.
        --force-osv-bootstrap: Re-run the OSV all.zip bootstrap even if it already ran.
    """
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-pages", type=int, default=None)
    parser.add_argument("--max-repos", type=int, default=None)
    parser.add_argument("--skip-osv", action="store_true")
    parser.add_argument("--force-osv-bootstrap", action="store_true")
    args = parser.parse_args()

    configure()
    connect()

    hf_session = build_hf_session()
    osv_session = build_osv_session()
    producer = make_producer()

    log.info("hf auth", extra={"authenticated": bool(HF_TOKEN)})

    for entity in (MODELS, DATASETS):
        run_entity(hf_session, entity, BRONZE_ROOT, max_pages=args.max_pages, max_repos=args.max_repos, producer=producer)

    if not args.skip_osv:
        run_osv_pipeline(osv_session, producer=producer, force_bootstrap=args.force_osv_bootstrap)


if __name__ == "__main__":
    main()