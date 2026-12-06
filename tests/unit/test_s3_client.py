
import pytest

from storage import s3_client


def test_upload_bronze_files_preserves_directory_structure(
    tmp_path, monkeypatch
):
    bronze_root = tmp_path / "bronze"
    file_path = (
        bronze_root
        / "models"
        / "ingestion_date=2026-12-06"
        / "run_id=abc123"
        / "part-0001.jsonl.gz"
    )

    file_path.parent.mkdir(parents=True)
    file_path.write_bytes(b"test-data")

    uploaded = []

    def fake_upload_file(local_path, object_key, bucket=None):
        uploaded.append((local_path, object_key, bucket))
        return f"s3://{bucket}/{object_key}"

    monkeypatch.setattr(s3_client, "upload_file", fake_upload_file)

    result = s3_client.upload_bronze_files(
        [file_path],
        bronze_root=bronze_root,
        bucket="test-bucket",
    )

    expected_key = (
        "models/ingestion_date=2026-12-06/"
        "run_id=abc123/part-0001.jsonl.gz"
    )

    assert result == [f"s3://test-bucket/{expected_key}"]
    assert len(uploaded) == 1
    assert uploaded[0][1] == expected_key


def test_upload_bronze_files_rejects_file_outside_root(
    tmp_path,
):
    bronze_root = tmp_path / "bronze"
    bronze_root.mkdir()

    outside_file = tmp_path / "outside.jsonl.gz"
    outside_file.write_bytes(b"test-data")

    with pytest.raises(ValueError, match="outside the Bronze directory"):
        s3_client.upload_bronze_files(
            [outside_file],
            bronze_root=bronze_root,
        )


def test_upload_bronze_files_rejects_missing_file(tmp_path):
    bronze_root = tmp_path / "bronze"
    bronze_root.mkdir()

    missing_file = bronze_root / "missing.jsonl.gz"

    with pytest.raises(FileNotFoundError):
        s3_client.upload_bronze_files(
            [missing_file],
            bronze_root=bronze_root,
        )


def test_upload_bronze_files_rejects_unsupported_extension(
    tmp_path,
):
    bronze_root = tmp_path / "bronze"
    bronze_root.mkdir()

    invalid_file = bronze_root / "data.csv"
    invalid_file.write_text("id,name")

    with pytest.raises(ValueError, match="Unsupported Bronze file type"):
        s3_client.upload_bronze_files(
            [invalid_file],
            bronze_root=bronze_root,
        )


def test_upload_bronze_files_propagates_upload_failure(
    tmp_path, monkeypatch
):
    bronze_root = tmp_path / "bronze"
    bronze_root.mkdir()

    file_path = bronze_root / "part-0001.jsonl.gz"
    file_path.write_bytes(b"test-data")

    def failing_upload(*args, **kwargs):
        raise RuntimeError("Simulated S3 failure")

    monkeypatch.setattr(s3_client, "upload_file", failing_upload)

    with pytest.raises(RuntimeError, match="Simulated S3 failure"):
        s3_client.upload_bronze_files(
            [file_path],
            bronze_root=bronze_root,
        )


def test_upload_bronze_directory_discovers_all_gzip_files(
    tmp_path, monkeypatch
):
    bronze_root = tmp_path / "bronze"

    files = [
        bronze_root / "models" / "part-0001.jsonl.gz",
        bronze_root / "datasets" / "part-0002.jsonl.gz",
    ]

    for file_path in files:
        file_path.parent.mkdir(parents=True, exist_ok=True)
        file_path.write_bytes(b"test-data")

    uploaded = []

    def fake_upload_file(local_path, object_key, bucket=None):
        uploaded.append(object_key)
        return f"s3://test-bucket/{object_key}"

    monkeypatch.setattr(s3_client, "upload_file", fake_upload_file)

    result = s3_client.upload_bronze_directory(
        bronze_root=bronze_root,
        bucket="test-bucket",
    )

    assert len(result) == 2
    assert uploaded == [
        "datasets/part-0002.jsonl.gz",
        "models/part-0001.jsonl.gz",
    ]
