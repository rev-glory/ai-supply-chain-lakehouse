# File: tests/unit/test_osv_incremental.py
# Purpose: Tests the OSV incremental sync: fetching every row when there is no watermark, skipping rows older than the overlap window, leaving the watermark unchanged on a failed fetch, and setting it to the newest timestamp.
# Contents: CSV_URL, ADVISORY_URL, WATERMARK_KEY constants, FakeResponse and OsvSession test doubles, read_bronze_ids() helper, and four test functions.
# Depends on: pytest (through the env fixture), ingestion (osv_client, state_store), and the env fixture that provides a temporary state database and Bronze folder. No network.
# Used by: make test-unit (python -m pytest tests/unit -q).

"""
Tests for the incremental OSV sync in ingestion/osv_client.py: which advisories
are fetched, how the watermark moves, and what happens when a fetch fails.
"""

import gzip
import json
from datetime import UTC, datetime, timedelta

from ingestion import osv_client, state_store
from tests.conftest import RecordingProducer

# URLs the fake session matches. Must agree with the URLs in osv_client.
CSV_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/modified_id.csv"
ADVISORY_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/{}.json"

# State-store key for the OSV incremental watermark.
WATERMARK_KEY = "osv_pypi_advisories"


class FakeResponse:
    """Stands in for a requests response with only the attributes the OSV code reads."""

    def __init__(self, status_code=200, lines=None, body=None):
        """Store the status, CSV lines, and body.

        Args:
            status_code: HTTP status code.
            lines: Lines returned by iter_lines(), for the CSV endpoint.
            body: Raw bytes returned as content, for an advisory endpoint.
        """
        self.status_code = status_code
        self._lines = lines or []
        self._body = body or b""
        self.headers = {}
        self.content = self._body

    def iter_lines(self, decode_unicode=False):
        """Yield the stored lines."""
        yield from self._lines

    def raise_for_status(self):
        """Raise RuntimeError for status codes of 400 and above."""
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class OsvSession:
    """Fake OSV session. Serves the CSV as lines, and each advisory as a JSON body with an optional status override."""

    def __init__(self, csv_lines, advisory_status=None):
        """Store the CSV lines and any per-advisory status overrides.

        Args:
            csv_lines: Lines returned for the modified_id.csv URL.
            advisory_status: Dict from advisory ID to HTTP status. Advisories not listed return 200.
        """
        self._csv_lines = csv_lines
        self._advisory_status = advisory_status or {}
        self.fetched = []

    def get(self, url, stream=False, timeout=None):
        """Return the CSV for the CSV URL. For an advisory URL, record the ID and return its status and body."""
        if url == CSV_URL:
            return FakeResponse(200, lines=self._csv_lines)
        advisory_id = url.rsplit("/", 1)[-1].removesuffix(".json")
        self.fetched.append(advisory_id)
        status = self._advisory_status.get(advisory_id, 200)
        return FakeResponse(status, body=json.dumps({"id": advisory_id}).encode())


def read_bronze_ids(bronze_root):
    """Read the _source_url of every OSV Bronze row under a Bronze root.

    Args:
        bronze_root: Bronze root folder (a pytest tmp_path).

    Returns:
        A list of source URL strings, one per row.
    """
    ids = []
    for path in (bronze_root / "osv_pypi_advisories").rglob("*.jsonl.gz"):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            ids.extend(json.loads(line)["_source_url"] for line in f)
    return ids


def test_no_watermark_fetches_every_row(env):
    """With no stored watermark, every advisory in the CSV is fetched."""
    csv = [
        "2026-11-10T09:00:00Z,OSV-1",
        "2026-11-11T09:00:00Z,OSV-2",
    ]
    session = OsvSession(csv)

    osv_client.run_osv(session, bronze_root=str(env / "bronze"), producer=RecordingProducer())

    assert sorted(session.fetched) == ["OSV-1", "OSV-2"]


def test_stored_watermark_skips_rows_older_than_overlap(env):
    """With a stored watermark, rows older than the one-day overlap are not fetched."""
    watermark = datetime(2026, 11, 20, 10, 0, tzinfo=UTC)
    state_store.set_watermark(WATERMARK_KEY, watermark)
    old = (watermark - timedelta(days=5)).isoformat().replace("+00:00", "Z")
    recent = watermark.isoformat().replace("+00:00", "Z")
    session = OsvSession([f"{old},OSV-OLD", f"{recent},OSV-RECENT"])

    osv_client.run_osv(session, bronze_root=str(env / "bronze"), producer=RecordingProducer())

    assert session.fetched == ["OSV-RECENT"]


def test_failed_advisory_fetch_leaves_watermark_unchanged(env):
    """If an advisory fetch returns an error status, the run raises and the watermark is not moved."""
    watermark = datetime(2026, 11, 20, 10, 0, tzinfo=UTC)
    state_store.set_watermark(WATERMARK_KEY, watermark)
    newer = (watermark + timedelta(hours=1)).isoformat().replace("+00:00", "Z")
    session = OsvSession([f"{newer},OSV-BROKEN"], advisory_status={"OSV-BROKEN": 500})

    try:
        osv_client.run_osv(session, bronze_root=str(env / "bronze"), producer=RecordingProducer())
    except RuntimeError:
        pass

    assert state_store.get_watermark(WATERMARK_KEY) == watermark


def test_watermark_is_maximum_timestamp_with_out_of_order_csv(env):
    """After a successful run, the watermark is the newest timestamp in the CSV, regardless of row order."""
    t1 = datetime(2026, 11, 10, 9, 0, tzinfo=UTC)
    t2 = t1 + timedelta(days=1)
    t3 = t1 + timedelta(days=2)
    csv = [
        f"{t2.isoformat().replace('+00:00', 'Z')},OSV-B",
        f"{t3.isoformat().replace('+00:00', 'Z')},OSV-C",
        f"{t1.isoformat().replace('+00:00', 'Z')},OSV-A",
    ]

    osv_client.run_osv(OsvSession(csv), bronze_root=str(env / "bronze"), producer=RecordingProducer())

    assert state_store.get_watermark(WATERMARK_KEY) == t3