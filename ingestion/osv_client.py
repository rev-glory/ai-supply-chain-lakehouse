import gzip
import hashlib
import json
import logging
import os
import shutil
import time
import zipfile
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from config.settings import BRONZE_ROOT
from ingestion.state_store import finish_run, get_watermark, set_watermark, start_run
from ingestion.timeutil import parse_ts
from ingestion.kafka_producer import publish_records, OSV_TOPIC

log = logging.getLogger(__name__)

BRONZE_TABLE = "osv_pypi_advisories"
ALL_ZIP_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/all.zip"
PART_SIZE = 10_000

DOWNLOAD_CHUNK = 1024 * 1024 # 1 MiB
DISK_MARGIN = 1.1  # require 10% headroom over the reported size

CSV_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/modified_id.csv"
ADVISORY_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/{}.json"
WATERMARK_KEY = "osv_pypi_advisories"

def write_jsonl_gz(path, rows):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with gzip.open(path, "wt", encoding="utf-8") as file:
        for row in rows : 
            file.write(json.dumps(row) + "\n")


def _build_row(run_started_at, run_id, entity_name, raw_bytes):
    payload = raw_bytes.decode("utf-8")
    return {
        '_run_id' : run_id,
        '_ingested_at_utc' : run_started_at.isoformat(),
        '_source_url' : ALL_ZIP_URL,
        '_source' : 'osv_zip',
        '_entity_name' : entity_name,
        '_payload' : payload,
        '_payload_sha256' : hashlib.sha256(raw_bytes).hexdigest()
    }

def osv_bootstrap_from_zip(zip_path, bronze_root=BRONZE_ROOT, run_id=None):
    """Write one Bronze row per .json entry. Returns (row_count, newest_modified)."""
    run_started_at = datetime.now(UTC)
    run_id = run_id or run_started_at.strftime("%Y%m%dT%H%M%SZ") + uuid4().hex[:8]
    partition_date = run_started_at.strftime("%Y-%m-%d")
    out_dir = os.path.join(bronze_root, BRONZE_TABLE, f"ingestion_date={partition_date}", f"run_id={run_id}")

    part_rows , part_no, total = [] , 1, 0
    newest = None
    with zipfile.ZipFile(zip_path) as z:
        for info in z.infolist():
            if info.is_dir() or not info.filename.endswith(".json"):
                continue
            raw = z.read(info)
            modified = parse_ts(json.loads(raw)["modified"])
            if newest is None or modified > newest:
                newest = modified
            part_rows.append(_build_row(run_started_at, run_id, info.filename, raw))
            if len(part_rows) == PART_SIZE:
                write_jsonl_gz(os.path.join(out_dir, f"part-{part_no:04d}.jsonl.gz"), part_rows)
                total += len(part_rows)
                part_rows, part_no = [], part_no + 1

    if part_rows:
        write_jsonl_gz(os.path.join(out_dir, f"part-{part_no:04d}.jsonl.gz"), part_rows)
        total += len(part_rows)

    return (total, newest)


def _default_free_space(path):
    return shutil.disk_usage(os.path.dirname(os.path.abspath(path)) or ".").free

def download_all_zip(session, target, free_space=_default_free_space, bootstrap=None, url=ALL_ZIP_URL, size_hint=0):
    """Stream all.zip to target, run bootstrap on it, delete it only after success."""

    needed = int(size_hint * DISK_MARGIN)
    if needed and free_space(target) < needed:
        raise RuntimeError(f"not enough disk space: need ~{needed} bytes")

    response = session.get(url, stream=True, timeout=60)
    response.raise_for_status()

    with open(target, "wb") as f:
        for chunk in response.iter_content(chunk_size=DOWNLOAD_CHUNK):
            if chunk:
                f.write(chunk)

    result = bootstrap(str(target))

    os.remove(target)
    return result


def fetch_all_zip_size(session, url=ALL_ZIP_URL):
    """Ask the server for all.zip's size with a HEAD request. Returns 0 if unknown."""
    response = session.head(url, allow_redirects=True, timeout=60)
    raw = response.headers.get("Content-Length")
    if raw is None:
        log.warning("no Content-Length on HEAD; disk-space check will be skipped", extra={"url": url})
        return 0
    return int(raw)


def download_and_bootstrap_all_zip(session, target, bootstrap, url=ALL_ZIP_URL):
    """Production entry point: HEAD for the size, then download and bootstrap."""
    size_hint = fetch_all_zip_size(session, url)
    return download_all_zip(
        session, target, bootstrap=bootstrap, size_hint=size_hint, url=url
    )

def parse_modified_csv(lines):
    """Parse OSV modified_id.csv lines ("timestamp,advisory_id") into
    (datetime, advisory_id) tuples, sorted by instant rather than by string."""
    rows = []

    for line_no, raw in enumerate(lines, start=1):
        line = raw.strip()
        if not line:
            continue

        parts = line.split(",")
        if len(parts) != 2:
            raise ValueError(
                f"line {line_no}: expected 'timestamp,advisory_id', got {line!r}"
            )

        timestamp_text, advisory_id = parts[0].strip(), parts[1].strip()

        try:
            ts = parse_ts(timestamp_text)
        except ValueError as exc:
            raise ValueError(
                f"line {line_no}: invalid timestamp {timestamp_text!r}"
            ) from exc

        rows.append((ts, advisory_id))

    rows.sort(key=lambda row: row[0])
    return rows

def select_changed(rows, watermark, overlap_days=1):
    if watermark is None:
        return rows

    overlap_cutoff = watermark - timedelta(days=overlap_days)

    return [row for row in rows if row[0] >= overlap_cutoff]
        
            
def run_osv(session, bronze_root=BRONZE_ROOT, run_id=None, producer=None):
    """Incremental OSV sync: fetch changed advisories since the stored watermark."""
    started = datetime.now(UTC)
    run_id = run_id or started.strftime("%Y%m%dT%H%M%SZ") + uuid4().hex[:8]
    partition = started.strftime("%Y-%m-%d")
    out_dir = os.path.join(
        bronze_root, BRONZE_TABLE, f"ingestion_date={partition}", f"run_id={run_id}"
    )

    previous_watermark = get_watermark(WATERMARK_KEY)
    start_run(run_id, WATERMARK_KEY)
    rows_in = rows_out = 0

    try:
        csv_response = session.get(CSV_URL, stream=True, timeout=60)
        csv_response.raise_for_status()
        parsed = parse_modified_csv(csv_response.iter_lines(decode_unicode=True))
        changed = select_changed(parsed, previous_watermark)
        rows_in = len(changed)
        log.info("osv sync planned", extra={
            "run_id": run_id, "total_in_csv": len(parsed),
            "to_fetch": rows_in, "previous_watermark": str(previous_watermark),
        })

        rows = []
        newest = None
        began = time.monotonic()
        for index , (ts, advisory_id) in enumerate(changed, start=1):
            response = session.get(ADVISORY_URL.format(advisory_id), timeout=60)
            if response.status_code != 200:
                log.error("advisory fetch failed", extra={
                    "run_id": run_id, "advisory_id": advisory_id,
                    "http_code": response.status_code,
                })
                raise RuntimeError(f"advisory {advisory_id} failed: {response.status_code}")
            raw = response.content
            rows.append({
                "_run_id": run_id,
                "_ingested_at_utc": started.isoformat(),
                "_source_url": ADVISORY_URL.format(advisory_id),
                "_source": "osv_modified",
                "_entity_name": f"{advisory_id}.json",
                "_payload": raw.decode("utf-8"),
                "_payload_sha256": hashlib.sha256(raw).hexdigest(),
            })
            if newest is None or ts > newest:
                newest = ts

            if index % 100 == 0 or index == rows_in:
                elapsed = time.monotonic() - began
                log.info("osv progress", extra={
                    "run_id": run_id, "done": index, "total": rows_in,
                    "elapsed_s": round(elapsed, 1),
                    "per_item_s": round(elapsed / index, 3),
                })

        if rows:
            write_jsonl_gz(os.path.join(out_dir, "part-0001.jsonl.gz"), rows)
        rows_out = len(rows)

        if newest is not None:
            set_watermark(WATERMARK_KEY, newest)

            # if publish fails here, the watermark has already moved, so the next run skips these advisories. Bronze still has them.
            if producer is not None and changed:
                events = [
                    {
                        "advisory_id": advisory_id,
                        "modified": ts.isoformat(),
                        "run_id": run_id,
                    }
                    for ts, advisory_id in changed
                ]
                publish_records(producer, OSV_TOPIC, events, key_field="advisory_id")

        finish_run(run_id, "success", rows_in, rows_out)
    except Exception:
        finish_run(run_id, "failed", rows_in, rows_out)
        raise

    return {"advisories": rows_out}

def bootstrap_and_set_watermark(zip_path):
    count, newest = osv_bootstrap_from_zip(zip_path, bronze_root=BRONZE_ROOT)
    if newest is not None:
        set_watermark(WATERMARK_KEY, newest)
    return count

def run_osv_pipeline(session, zip_target='data/temp/all.zip', producer=None):
    if not get_watermark("osv_pypi_advisories"):
        os.makedirs(os.path.dirname(zip_target), exist_ok=True)
        download_and_bootstrap_all_zip(
            session, 
            zip_target, 
            bootstrap=bootstrap_and_set_watermark,
            )

    run_osv(session, bronze_root=BRONZE_ROOT, producer=producer) 