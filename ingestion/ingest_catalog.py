import argparse
import gzip
import hashlib
import json
import logging
import os
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import requests

from config.logging_setup import configure
from config.settings import BRONZE_ROOT, HF_TOKEN, OVERLAP_MINUTES
from ingestion.hf_client import (
    DATASETS,
    MODELS,
    Entity,
    fetch_catalog_pages,
    fetch_file,
)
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

BASE_URL = "https://huggingface.co/api/models"

BASE_PARAMS = {"sort": "lastModified", "direction": -1, "limit": 20}
MODEL_EXPAND = [
    "author", "createdAt", "lastModified", "downloads", "downloadsAllTime",
    "likes", "tags", "library_name", "gated", "private", "siblings",
]
DATASET_EXPAND = [
    "author", "createdAt", "lastModified", "downloads", "downloadsAllTime",
    "likes", "tags", "gated", "private", "siblings",
]

MODEL_FIRST_PAGE_PARAMS = {**BASE_PARAMS, "expand[]": MODEL_EXPAND}
DATASET_FIRST_PAGE_PARAMS = {**BASE_PARAMS, "expand[]": DATASET_EXPAND}

REPO_FILENAMES = ["README.md" , "config.json"]

# Write models and files 
def write_jsonl_gz(path, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as file:
        for row in rows : 
            file.write(json.dumps(row) + "\n")

def collect_new_records(session, entity, prev_watermark, max_pages=None):
    """Return (new_records, new_watermark). Keeps records at or after the cutoff."""
    overlap_cutoff = prev_watermark - timedelta(minutes=OVERLAP_MINUTES) if prev_watermark else None
    new_records , new_watermark = [], None
    params = MODEL_FIRST_PAGE_PARAMS if entity.name == "hf_models" else DATASET_FIRST_PAGE_PARAMS

    for page in fetch_catalog_pages(session, entity, params, max_pages):
        reached_cutoff = False
        for record in page:
            ts = parse_ts(record['lastModified'])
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
    payload = json.dumps(record)
    return {
        '_run_id' : run_id,
        '_ingested_at_utc' : run_started_at.isoformat(),
        '_source_url' : f"{BASE_URL}/{record[entity.id_field]}",
        '_source' : 'hf_api',
        '_payload' : payload,
        '_payload_sha256' : hashlib.sha256(payload.encode('utf-8')).hexdigest()
    }

def build_file_row(run_started_at, run_id, result):
    content = result['content']
    return {
            '_run_id' : run_id,
            '_ingested_at_utc' : run_started_at.isoformat(),
            '_source_url' : result['file_url'],
            '_source' : 'hf_raw',
            'repo_id' : result['repo_id'],
            'filename' : result['filename'],
            'repo_type' : result["repo_type"],
            'status' : result['status'],
            'http_code' : result['http_code'],
            '_payload' : content.decode('utf-8', errors='replace') if content is not None else None,
            '_payload_sha256' : hashlib.sha256(content).hexdigest() if content is not None else None
    }

# Running the fetch and storage
def run_entity(session, entity: Entity, bronze_root = BRONZE_ROOT, max_pages=None, max_repos=None, producer=None):

    run_started_at = datetime.now(UTC)
    partition_date = run_started_at.strftime("%Y-%m-%d")
    run_id = run_started_at.strftime("%Y%m%dT%H%M%SZ") + uuid4().hex[:8]

    bronze_models_path = os.path.join(
        bronze_root, entity.bronze_dir, f"ingestion_date={partition_date}/run_id={run_id}/part-0001.jsonl.gz"
    )
    
    bronze_repo_files_path = os.path.join(
        bronze_root, f"{entity.bronze_dir}_repo_files", f"ingestion_date={partition_date}/run_id={run_id}/part-0001.jsonl.gz"
    )

    # Loading last run watermark
    previous_watermark = get_watermark(entity.name)

    # Set the state in Database
    start_run(run_id, entity.name)
    
    rows_in = 0
    rows_out = 0
    model_rows = []
    repo_file_rows = [] # renamed fetch_results

    try:
        # Fetching new models
        new_records , new_watermark = collect_new_records(session, entity, previous_watermark, max_pages)
        rows_in = len(new_records)

        log.info("records collected", extra={"run_id": run_id, "entity": entity.name, "records": rows_in})

        # Fetching files
        targets = new_records if max_repos is None else new_records[:max_repos]
        for record in targets:
            for filename in REPO_FILENAMES:
                result = fetch_file(session=session, repo_id=record[entity.id_field], filename=filename, repo_type=entity.repo_type)
                repo_file_rows.append(build_file_row(run_started_at, run_id, result))
                time.sleep(0.2)

        log.info(
            "fetch summary",
            extra={"run_id": run_id, "entity": entity.name,
                   "summary": dict(Counter(r["status"] for r in repo_file_rows))},
        )

        # Creating model records for bronze storage
        model_rows = [build_record_row(run_started_at, run_id, entity, record) for record in new_records]
        rows_out = len(model_rows) + len(repo_file_rows)

        # Writing files to Bronze
        if model_rows:
            write_jsonl_gz(bronze_models_path, model_rows)
        if repo_file_rows:
            write_jsonl_gz(bronze_repo_files_path, repo_file_rows)

        # Saving the latest watermark and exit
        if new_watermark is not None:
            if producer is not None and new_records:
                topic = HF_MODELS_TOPIC if entity.name == "hf_models" else HF_DATASETS_TOPIC
                publish_records(producer, topic, new_records, key_field=entity.id_field)

            set_watermark(entity.name, new_watermark)

        # Marking run as success at completion
        finish_run(run_id, "success", rows_in, rows_out)

    except Exception:
        finish_run(run_id, "failed", rows_in, rows_out)
        raise

    return {"models" : len(model_rows), "files" : len(repo_file_rows)}

def build_hf_session(token=HF_TOKEN):
    """Session for Hugging Face calls. Adds the token only when one is set."""
    session = requests.Session()
    if token:
        session.headers["Authorization"] = f"Bearer {token}"
    return session

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-pages", type=int, default=None)
    parser.add_argument("--max-repos", type=int, default=None)
    parser.add_argument("--skip-osv", action="store_true")
    args = parser.parse_args()

    configure()
    connect()

    hf_session = build_hf_session()
    osv_session = requests.Session()
    producer = make_producer()

    log.info("hf auth", extra={"authenticated": bool(HF_TOKEN)})

    for entity in (MODELS, DATASETS):
        run_entity(hf_session, entity, BRONZE_ROOT, max_pages=args.max_pages, max_repos=args.max_repos, producer=producer)

    if not args.skip_osv:
        run_osv_pipeline(osv_session, producer=producer)


if __name__ == '__main__':
    main()
    


# python -c "import requests; from config.logging_setup import configure; from ingestion import osv_client; from ingestion.state_store import connect; configure(); connect(); print(osv_client.run_osv(requests.Session()))"
