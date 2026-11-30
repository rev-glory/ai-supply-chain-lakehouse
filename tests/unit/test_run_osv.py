import gzip
import json
from datetime import UTC, datetime, timedelta

from ingestion import osv_client, state_store

CSV_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/modified_id.csv"
ADVISORY_URL = "https://storage.googleapis.com/osv-vulnerabilities/PyPI/{}.json"
WATERMARK_KEY = "osv_pypi_advisories"

class FakeResponse:
    def __init__(self, status_code=200, lines=None, body=None):
        self.status_code = status_code
        self._lines = lines or []
        self._body = body or b""
        self.headers = {}
        self.content = self._body

    def iter_lines(self, decode_unicode=False):
        yield from self._lines

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class OsvSession:
    """Serves modified_id.csv as lines and each advisory as a JSON body."""

    def __init__(self, csv_lines, advisory_status=None):
        self._csv_lines = csv_lines
        self._advisory_status = advisory_status or {}
        self.fetched = []

    def get(self, url, stream=False, timeout=None):
        if url == CSV_URL:
            return FakeResponse(200, lines=self._csv_lines)
        advisory_id = url.rsplit("/", 1)[-1].removesuffix(".json")
        self.fetched.append(advisory_id)
        status = self._advisory_status.get(advisory_id, 200)
        return FakeResponse(status, body=json.dumps({"id": advisory_id}).encode())


def read_bronze_ids(bronze_root):
    ids = []
    for path in (bronze_root / "osv_pypi_advisories").rglob("*.jsonl.gz"):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            ids.extend(json.loads(line)["_source_url"] for line in f)
    return ids


def test_no_watermark_fetches_every_row(env):
    csv = [
        "2026-11-10T09:00:00Z,OSV-1",
        "2026-11-11T09:00:00Z,OSV-2",
    ]
    session = OsvSession(csv)

    osv_client.run_osv(session, bronze_root=str(env / "bronze"))

    assert sorted(session.fetched) == ["OSV-1", "OSV-2"]


def test_stored_watermark_skips_rows_older_than_overlap(env):
    watermark = datetime(2026, 11, 20, 10, 0, tzinfo=UTC)
    state_store.set_watermark(WATERMARK_KEY, watermark)
    old = (watermark - timedelta(days=5)).isoformat().replace("+00:00", "Z")
    recent = watermark.isoformat().replace("+00:00", "Z")
    session = OsvSession([f"{old},OSV-OLD", f"{recent},OSV-RECENT"])

    osv_client.run_osv(session, bronze_root=str(env / "bronze"))

    assert session.fetched == ["OSV-RECENT"]


def test_failed_advisory_fetch_leaves_watermark_unchanged(env):
    watermark = datetime(2026, 11, 20, 10, 0, tzinfo=UTC)
    state_store.set_watermark(WATERMARK_KEY, watermark)
    newer = (watermark + timedelta(hours=1)).isoformat().replace("+00:00", "Z")
    session = OsvSession([f"{newer},OSV-BROKEN"], advisory_status={"OSV-BROKEN": 500})

    try:
        osv_client.run_osv(session, bronze_root=str(env / "bronze"))
    except RuntimeError:
        pass

    assert state_store.get_watermark(WATERMARK_KEY) == watermark


def test_watermark_is_maximum_timestamp_with_out_of_order_csv(env):
    t1 = datetime(2026, 11, 10, 9, 0, tzinfo=UTC)
    t2 = t1 + timedelta(days=1)
    t3 = t1 + timedelta(days=2)
    csv = [
        f"{t2.isoformat().replace('+00:00', 'Z')},OSV-B",
        f"{t3.isoformat().replace('+00:00', 'Z')},OSV-C",
        f"{t1.isoformat().replace('+00:00', 'Z')},OSV-A",
    ]

    osv_client.run_osv(OsvSession(csv), bronze_root=str(env / "bronze"))

    assert state_store.get_watermark(WATERMARK_KEY) == t3