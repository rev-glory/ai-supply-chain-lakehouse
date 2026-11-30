import gzip
import hashlib
import json
import zipfile

from ingestion import osv_client


def build_zip(path, entries):
    with zipfile.ZipFile(path, "w") as z:
        for name, data in entries.items():
            z.writestr(name, data)
    return path

def read_bronze(bronze_root, layer):
    rows = []
    for path in (bronze_root / layer).rglob("*.jsonl.gz"):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            rows.extend(json.loads(line) for line in f)
    return rows

REQUIRED_KEYS = {
    "_ingested_at_utc", "_source_url", "_run_id",
    "_source", "_payload", "_payload_sha256",
}

def test_one_row_per_json_entry(tmp_path):
    zip_path = build_zip(tmp_path / "all.zip", {
        "PYSEC-1.json": '{"id": "PYSEC-1"}',
        "PYSEC-2.json": '{"id": "PYSEC-2"}',
    })

    osv_client.osv_bootstrap_from_zip(
        zip_path, bronze_root=str(tmp_path / "bronze"), run_id="run-1"
    )

    rows = read_bronze(tmp_path / "bronze", "osv_pypi_advisories")
    assert len(rows) == 2


def test_rows_have_six_required_keys(tmp_path):
    zip_path = build_zip(tmp_path / "all.zip", {"PYSEC-1.json": '{"id": "PYSEC-1"}'})

    osv_client.osv_bootstrap_from_zip(
        zip_path, bronze_root=str(tmp_path / "bronze"), run_id="run-1"
    )

    row = read_bronze(tmp_path / "bronze", "osv_pypi_advisories")[0]
    assert REQUIRED_KEYS <= row.keys()
    assert row["_source"] == "osv_zip"


def test_hash_matches_raw_bytes(tmp_path):
    raw = '{"id": "PYSEC-1", "summary": "x"}'
    zip_path = build_zip(tmp_path / "all.zip", {"PYSEC-1.json": raw})

    osv_client.osv_bootstrap_from_zip(
        zip_path, bronze_root=str(tmp_path / "bronze"), run_id="run-1"
    )

    row = read_bronze(tmp_path / "bronze", "osv_pypi_advisories")[0]
    assert row["_payload"] == raw
    assert row["_payload_sha256"] == hashlib.sha256(raw.encode("utf-8")).hexdigest()


def test_non_json_entries_are_skipped(tmp_path):
    zip_path = build_zip(tmp_path / "all.zip", {
        "PYSEC-1.json": '{"id": "PYSEC-1"}',
        "README.txt": "not an advisory",
    })

    osv_client.osv_bootstrap_from_zip(
        zip_path, bronze_root=str(tmp_path / "bronze"), run_id="run-1"
    )

    rows = read_bronze(tmp_path / "bronze", "osv_pypi_advisories")
    assert len(rows) == 1
    assert rows[0]["_payload"] == '{"id": "PYSEC-1"}'