import gzip
import hashlib
import json
import logging
import os
import shutil
import zipfile
from datetime import UTC, datetime, timedelta
from uuid import uuid4

log = logging.getLogger(__name__)

from config.settings import BRONZE_ROOT
from ingestion.timeutil import parse_ts

BRONZE_TABLE = "osv_pypi_advisories"
ALL_ZIP_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/all.zip"
PART_SIZE = 10_000

DOWNLOAD_CHUNK = 1024 * 1024 # 1 MiB
DISK_MARGIN = 1.1  # require 10% headroom over the reported size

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
    """Write one Bronze row per .json entry in a local all.zip. Returns the row count."""
    run_started_at = datetime.now(UTC)
    run_id = run_id or run_started_at("%Y%m%dT%H%M%SZ") + uuid4().hex[:8]
    partition_date = run_started_at.strftime("%Y-%m-%d")
    out_dir = os.path.join(bronze_root, BRONZE_TABLE, f"ingestion_date={partition_date}", f"run_id={run_id}")

    part_rows , part_no, total = [] , 1, 0
    with zipfile.ZipFile(zip_path) as z:
        for info in z.infolist():
            if info.is_dir() or not info.filename.endswith(".json"):
                continue
            part_rows.append(_build_row(run_started_at, run_id, info.filename, z.read(info)))
            if len(part_rows) == PART_SIZE:
                write_jsonl_gz(os.path.join(out_dir, f"part={part_no:04d}.jsonl.gz"), part_rows)
                total += len(part_rows)
                part_rows, part_no = [], part_no + 1

    if part_rows:
        write_jsonl_gz(os.path.join(out_dir, f"part={part_no:04d}.jsonl.gz"), part_rows)
        total += len(part_rows)

    return total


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

    try:
        result = bootstrap(str(target))
    except Exception:
        raise  # keep the zip so the run can be retried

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
        
            

    
