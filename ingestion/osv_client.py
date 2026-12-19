# File: ingestion/osv_client.py
# Purpose: Loads OSV PyPI vulnerability advisories into Bronze. Runs a one-time bootstrap from all.zip, then incremental syncs using modified_id.csv.
# Contents: Constants (URLs, part size, keys), _build_row(), osv_bootstrap_from_zip(), _default_free_space(), download_all_zip(), fetch_all_zip_size(), download_and_bootstrap_all_zip(), parse_modified_csv(), select_changed(), fetch_advisories(), run_osv(), bootstrap_and_set_watermark(), run_osv_pipeline().
# Depends on: config.settings, ingestion.io_utils, ingestion.kafka_producer, ingestion.state_store, ingestion.timeutil, requests (session passed in), Python standard library.
# Used by: ingestion/ingest_catalog.py (run_osv_pipeline). Can also be imported by scripts/bootstrap_osv.py if present.

import hashlib
import json
import logging
import os
import shutil
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from config.settings import BRONZE_ROOT, OSV_FETCH_CONCURRENCY
from ingestion.io_utils import write_jsonl_gz
from ingestion.kafka_producer import OSV_TOPIC, publish_records
from ingestion.state_store import finish_run, get_watermark, set_watermark, start_run
from ingestion.timeutil import parse_ts
from storage.s3_client import upload_bronze_files

log = logging.getLogger(__name__)

# Bronze table folder name for OSV advisories.
BRONZE_TABLE = "osv_pypi_advisories"

# Full PyPI advisory archive, used for the one-time bootstrap.
ALL_ZIP_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/all.zip"

# Number of advisories per Bronze part file during bootstrap.
PART_SIZE = 10_000

# Bytes read per chunk when downloading all.zip (1 MiB).
DOWNLOAD_CHUNK = 1024 * 1024

# Free disk space required, as a multiple of the reported zip size (10% headroom).
DISK_MARGIN = 1.1

# Index of advisory changes, one "timestamp,advisory_id" line per advisory.
CSV_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/modified_id.csv"

# URL template for one advisory's JSON file. Takes the advisory ID.
ADVISORY_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/{}.json"

# State-store key for the incremental OSV watermark.
WATERMARK_KEY = "osv_pypi_advisories"

# State-store key that records when the bootstrap last completed.
BOOTSTRAP_KEY = "osv_pypi_bootstrap"

ZIP_TARGET = "data/temp/all.zip"


def _build_row(run_started_at, run_id, entity_name, raw_bytes):
    """Build one Bronze row for an advisory read from all.zip.

    Args:
        run_started_at: UTC datetime when the run began.
        run_id: Run identifier.
        entity_name: Name of the file inside the zip.
        raw_bytes: The file's raw contents.

    Returns:
        A dict with the Bronze columns. _payload is the decoded JSON text.
    """
    payload = raw_bytes.decode("utf-8")
    return {
        "_run_id": run_id,
        "_ingested_at_utc": run_started_at.isoformat(),
        "_source_url": ALL_ZIP_URL,
        "_source": "osv_zip",
        "_entity_name": entity_name,
        "_payload": payload,
        "_payload_sha256": hashlib.sha256(raw_bytes).hexdigest(),
    }


def osv_bootstrap_from_zip(zip_path, bronze_root=BRONZE_ROOT, run_id=None, collect=None):
    """Write every advisory JSON file in a zip to Bronze, in parts of PART_SIZE rows.

    Args:
        zip_path: Path to all.zip.
        bronze_root: Root folder for Bronze output.
        run_id: Run identifier. Generated from the current time if None.
        collect: Optional list. When given, (advisory_id, modified) is appended
            for every advisory written. Used to publish events after the load.

    Returns:
        A tuple (row_count, newest_modified). newest_modified is the latest "modified"
        timestamp seen, or None if the zip had no advisories.
    """
    run_started_at = datetime.now(UTC)
    run_id = run_id or run_started_at.strftime("%Y%m%dT%H%M%SZ") + uuid4().hex[:8]
    partition_date = run_started_at.strftime("%Y-%m-%d")
    out_dir = os.path.join(bronze_root, BRONZE_TABLE, f"ingestion_date={partition_date}", f"run_id={run_id}")

    part_rows, part_no, total = [], 1, 0
    newest = None
    bronze_files = []
    with zipfile.ZipFile(zip_path) as z:
        for info in z.infolist():
            if info.is_dir() or not info.filename.endswith(".json"):
                continue
            raw = z.read(info)
            record = json.loads(raw)
            modified = parse_ts(record["modified"])
            if newest is None or modified > newest:
                newest = modified
            if collect is not None:
                collect.append((record["id"], modified))
            part_rows.append(_build_row(run_started_at, run_id, info.filename, raw))
            if len(part_rows) == PART_SIZE:
                file_path = os.path.join(out_dir, f"part-{part_no:04d}.jsonl.gz")
                write_jsonl_gz(file_path, part_rows)
                bronze_files.append(file_path)
                total += len(part_rows)
                part_rows, part_no = [], part_no + 1

    if part_rows:
        file_path = os.path.join(out_dir, f"part-{part_no:04d}.jsonl.gz")
        write_jsonl_gz(file_path, part_rows)
        bronze_files.append(file_path)
        total += len(part_rows)

    if bronze_files:
        uploaded_uris = upload_bronze_files(
            files=bronze_files,
            bronze_root=bronze_root,
        )
        log.info(
            "OSV bootstrap Bronze files uploaded to S3",
            extra={"run_id": run_id, "uploaded_files": len(uploaded_uris)},
        )

    return (total, newest)


def _default_free_space(path):
    """Return the free bytes on the disk that holds path.

    Args:
        path: File path. The disk is found from its folder.

    Returns:
        Free space in bytes.
    """
    return shutil.disk_usage(os.path.dirname(os.path.abspath(path)) or ".").free


def download_all_zip(session, target, free_space=_default_free_space, bootstrap=None, url=ALL_ZIP_URL, size_hint=0):
    """Download all.zip to target, pass it to bootstrap, then delete it.

    The file is deleted only if bootstrap succeeds. If it fails, the zip stays on disk for inspection.

    Args:
        session: requests.Session for the download.
        target: Local path to write the zip to.
        free_space: Function that returns free bytes for a path. Replaceable for tests.
        bootstrap: Function called with the local zip path. Its return value is returned.
        url: Download URL.
        size_hint: Expected zip size in bytes. 0 skips the disk-space check.

    Returns:
        Whatever bootstrap returns.

    Raises:
        RuntimeError: If free disk space is below size_hint times DISK_MARGIN.
        requests.HTTPError: If the download fails.
    """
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
    """Read all.zip's size from the Content-Length header of a HEAD request.

    Args:
        session: requests.Session for the request.
        url: URL to check.

    Returns:
        The size in bytes, or 0 if the server does not send Content-Length.
    """
    response = session.head(url, allow_redirects=True, timeout=60)
    raw = response.headers.get("Content-Length")
    if raw is None:
        log.warning("no Content-Length on HEAD; disk-space check will be skipped", extra={"url": url})
        return 0
    return int(raw)


def download_and_bootstrap_all_zip(session, target, bootstrap, url=ALL_ZIP_URL):
    """Look up the zip size, then download and bootstrap it.

    Args:
        session: requests.Session for the requests.
        target: Local path for the zip.
        bootstrap: Function called with the local zip path.
        url: Download URL.

    Returns:
        Whatever bootstrap returns.
    """
    size_hint = fetch_all_zip_size(session, url)
    return download_all_zip(
        session, target, bootstrap=bootstrap, size_hint=size_hint, url=url
    )


def parse_modified_csv(lines):
    """Parse modified_id.csv lines into (timestamp, advisory_id) pairs, oldest first.

    Blank lines are skipped. Sorting uses the parsed datetime, not the text.

    Args:
        lines: Iterable of text lines, each "timestamp,advisory_id".

    Returns:
        A list of (datetime, advisory_id) tuples sorted by datetime.

    Raises:
        ValueError: If a line does not have two fields, or the timestamp cannot be parsed.
            The message includes the line number.
    """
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
    """Keep the advisories modified at or after the watermark, minus an overlap window.

    Args:
        rows: (datetime, advisory_id) pairs from parse_modified_csv().
        watermark: Newest modified time from the previous run, or None on the first run.
        overlap_days: Days to re-read before the watermark, so late updates are not missed.

    Returns:
        The selected pairs. All pairs are returned when watermark is None.
    """
    if watermark is None:
        return rows

    overlap_cutoff = watermark - timedelta(days=overlap_days)

    return [row for row in rows if row[0] >= overlap_cutoff]


def fetch_advisories(session, advisory_ids, workers=OSV_FETCH_CONCURRENCY):
    """Download advisory JSON files concurrently.

    Results come back in the same order as advisory_ids. If any download raises,
    the remaining downloads are cancelled and the error is re-raised.

    Args:
        session: requests.Session for the downloads.
        advisory_ids: Advisory IDs to fetch.
        workers: Number of threads.

    Returns:
        A list of (advisory_id, status_code, content) tuples.
    """
    def work(advisory_id):
        """Fetch one advisory. Returns (advisory_id, status_code, content)."""
        response = session.get(ADVISORY_URL.format(advisory_id), timeout=60)
        return advisory_id, response.status_code, response.content

    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(work, aid) for aid in advisory_ids]
        results = []
        try:
            for fut in futures:
                results.append(fut.result())
        except Exception:
            for fut in futures:
                fut.cancel()
            raise
        return results


def run_osv(session, bronze_root=None, run_id=None, *, producer):
    """Run one incremental OSV sync.

    Reads modified_id.csv, selects advisories changed since the watermark, downloads them,
    writes them to Bronze, publishes change events, then moves the watermark. The watermark
    moves only after the publish succeeds.

    Args:
        session: requests.Session for the downloads.
        bronze_root: Root folder for Bronze output.
        run_id: Run identifier. Generated from the current time if None.
        producer: Kafka producer, or None to skip publishing.

    Returns:
        A dict with "advisories" (number of advisories written).

    Raises:
        RuntimeError: If any advisory download returns a status other than 200.
        Exception: Re-raises any other error after recording the run as failed.
    """
    bronze_root = bronze_root or BRONZE_ROOT

    if producer is None:
        raise ValueError(
            "run_osv requires a Kafka producer: the watermark may only move after a publish"
        )

    started = datetime.now(UTC)
    run_id = run_id or started.strftime("%Y%m%dT%H%M%SZ") + uuid4().hex[:8]
    partition = started.strftime("%Y-%m-%d")
    out_dir = os.path.join(
        bronze_root, BRONZE_TABLE, f"ingestion_date={partition}", f"run_id={run_id}"
    )

    previous_watermark = get_watermark(WATERMARK_KEY)
    start_run(run_id, WATERMARK_KEY)
    rows_in = rows_out = 0
    bronze_files = []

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

        if not changed:
            log.info("osv sync: nothing to fetch", extra={"run_id": run_id})

        advisory_ids = [advisory_id for _, advisory_id in changed]
        results = fetch_advisories(session, advisory_ids)

        rows = []
        newest = None
        # results are in the same order as changed, so zip pairs each timestamp with its advisory.
        for (ts, _), (advisory_id, status, raw) in zip(changed, results):
            if status != 200:
                log.error("advisory fetch failed", extra={
                    "run_id": run_id, "advisory_id": advisory_id, "http_code": status,
                })
                raise RuntimeError(f"advisory {advisory_id} failed: {status}")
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

        log.info("osv fetch summary", extra={
            "run_id": run_id, "fetched": len(rows), "workers": OSV_FETCH_CONCURRENCY,
        })
        if rows:
            file_path = os.path.join(out_dir, "part-0001.jsonl.gz")
            write_jsonl_gz(file_path, rows)
            bronze_files.append(file_path)
        rows_out = len(rows)

        # Upload completed Bronze files before publishing or advancing the watermark.
        if bronze_files:
            uploaded_uris = upload_bronze_files(
                files=bronze_files,
                bronze_root=bronze_root,
            )
            log.info(
                "OSV Bronze files uploaded to S3",
                extra={
                    "run_id": run_id,
                    "uploaded_files": len(uploaded_uris),
                },
            )

        if newest is not None:
            if changed:
                events = [
                    {
                        "advisory_id": advisory_id,
                        "modified": ts.isoformat(),
                        "run_id": run_id,
                    }
                    for ts, advisory_id in changed
                ]
                publish_records(producer, OSV_TOPIC, events, key_field="advisory_id")

            set_watermark(WATERMARK_KEY, newest)

        finish_run(run_id, "success", rows_in, rows_out)
    except Exception:
        finish_run(run_id, "failed", rows_in, rows_out)
        raise

    log.info("osv sync done", extra={
        "run_id": run_id, "fetched": rows_out, "watermark": str(newest) if newest else None,
    })

    return {"advisories": rows_out}


def bootstrap_load(zip_path, *, producer, run_id=None):
    """Load all.zip into Bronze, publish one event per advisory, then set the incremental watermark.

    Order: Bronze write, then publish, then watermark. If the publish fails, the
    watermark is not set and the exception propagates, so the bootstrap is not
    recorded as complete.

    Args:
        zip_path: Path to the downloaded all.zip.
        producer: Kafka producer. Required.
        run_id: Run identifier. Generated if None.

    Returns:
        The number of advisories written to Bronze.

    Raises:
        ValueError: If producer is None.
        DeliveryError: If the publish fails.
    """
    if producer is None:
        raise ValueError("bootstrap_load requires a Kafka producer: the watermark may only move after a publish")

    run_id = run_id or datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + uuid4().hex[:8]
    pairs = []
    count, _newest = osv_bootstrap_from_zip(zip_path, bronze_root=BRONZE_ROOT, run_id=run_id, collect=pairs)

    if pairs:
        events = [
            {"advisory_id": advisory_id, "modified": modified.isoformat(), "run_id": run_id}
            for advisory_id, modified in pairs
        ]
        publish_records(producer, OSV_TOPIC, events, key_field="advisory_id")
        set_watermark(WATERMARK_KEY, max(modified for _, modified in pairs))

    return count


def run_osv_bootstrap(session, *, producer, zip_target=None, force=False):
    """Run the one-time OSV bootstrap. Called only by scripts/bootstrap_osv.py.

    Args:
        session: requests.Session for the download.
        producer: Kafka producer. Required.
        zip_target: Local path for the all.zip download.
        force: Run again even if the bootstrap already completed.

    Returns:
        The number of advisories loaded, or None if the bootstrap was already complete and force is False.

    Raises:
        ValueError: If producer is None.
    """
    zip_target = zip_target or ZIP_TARGET
    if producer is None:
        raise ValueError("run_osv_bootstrap requires a Kafka producer")

    if not force and get_watermark(BOOTSTRAP_KEY) is not None:
        log.info("osv bootstrap already completed")
        return None

    os.makedirs(os.path.dirname(zip_target), exist_ok=True)
    count = download_and_bootstrap_all_zip(
        session,
        zip_target,
        bootstrap=lambda path: bootstrap_load(path, producer=producer),
    )
    # Recorded only after the load, the publish, and the zip deletion have all succeeded.
    set_watermark(BOOTSTRAP_KEY, datetime.now(UTC))
    log.info("osv bootstrap done", extra={"rows": count})
    return count


def run_osv_pipeline(session, *, producer):
    """Run the incremental OSV sync. The bootstrap must already have run.

    Args:
        session: requests.Session for the downloads.
        producer: Kafka producer. Required.

    Raises:
        ValueError: If producer is None.
        RuntimeError: If the OSV bootstrap has never completed.
    """
    if producer is None:
        raise ValueError("run_osv_pipeline requires a Kafka producer")

    if get_watermark(BOOTSTRAP_KEY) is None:
        raise RuntimeError("OSV bootstrap has not run. Run: make bootstrap-osv")

    run_osv(session, bronze_root=BRONZE_ROOT, producer=producer)