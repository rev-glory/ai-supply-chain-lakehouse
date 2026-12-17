# File: storage/s3_client.py
# Purpose: S3-API client for the object store (MinIO locally). Uploads completed Bronze files.
# Contents: settings readers, get_s3_client(), upload_file(), upload_bronze_files(), upload_bronze_directory().
# Depends on: boto3, botocore, python-dotenv. Environment: S3_ENDPOINT_URL, S3_ACCESS_KEY, S3_SECRET_KEY,
#             S3_BUCKET, S3_REGION.
# Used by: ingestion/ingest_catalog.py, ingestion/osv_client.py, storage/bronze_reader.py.

import logging
import os
from pathlib import Path

import boto3
from botocore.client import Config
from dotenv import load_dotenv

# Load project-level environment configuration.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

logger = logging.getLogger(__name__)

DEFAULT_ENDPOINT_URL = "http://127.0.0.1:9000"
DEFAULT_BUCKET = "lakehouse"
DEFAULT_REGION = "us-east-1"


def get_bucket_name() -> str:
    return os.environ.get("S3_BUCKET", DEFAULT_BUCKET)


def get_endpoint_url() -> str:
    return os.environ.get("S3_ENDPOINT_URL", DEFAULT_ENDPOINT_URL)


def get_s3_client():
    """Create an S3 client for the configured endpoint (MinIO locally).

    Path-style addressing is required by MinIO. Credentials come from S3_ACCESS_KEY and S3_SECRET_KEY.
    """
    access_key = os.environ.get("S3_ACCESS_KEY")
    secret_key = os.environ.get("S3_SECRET_KEY")
    if not access_key or not secret_key:
        raise RuntimeError("S3_ACCESS_KEY and S3_SECRET_KEY must be set (see .env.example)")

    return boto3.client(
        "s3",
        endpoint_url=get_endpoint_url(),
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=os.environ.get("S3_REGION", DEFAULT_REGION),
        config=Config(s3={"addressing_style": "path"}),
    )


def upload_file(
    local_path: str | Path,
    object_key: str,
    bucket: str | None = None,
) -> str:
    """Upload a completed local Bronze file to the object store."""
    path = Path(local_path)

    if not path.is_file():
        raise FileNotFoundError(f"Bronze file not found: {path}")

    target_bucket = bucket or get_bucket_name()

    try:
        client = get_s3_client()
        client.upload_file(str(path), target_bucket, object_key)

        uri = f"s3://{target_bucket}/{object_key}"
        logger.info("Uploaded Bronze file to %s", uri)
        return uri

    except Exception:
        logger.exception(
            "Failed to upload %s to s3://%s/%s",
            path,
            target_bucket,
            object_key,
        )
        raise


def upload_bronze_files(
    files: list[str | Path],
    bronze_root: str | Path = "data/bronze",
    bucket: str | None = None,
) -> list[str]:
    """
    Upload selected completed JSONL.GZ files from the Bronze directory.

    Only files inside bronze_root are accepted.
    Object keys preserve paths relative to bronze_root.
    """
    root = Path(bronze_root).resolve()

    if not root.is_dir():
        raise NotADirectoryError(f"Bronze directory does not exist: {root}")

    uploaded_uris = []

    for file in files:
        path = Path(file).resolve()

        try:
            relative_path = path.relative_to(root)
        except ValueError:
            raise ValueError(f"File is outside the Bronze directory: {path}")

        if not path.is_file():
            raise FileNotFoundError(f"Bronze file not found: {path}")

        if not path.name.endswith(".jsonl.gz"):
            raise ValueError(f"Unsupported Bronze file type: {path.name}")

        object_key = relative_path.as_posix()

        uri = upload_file(local_path=path, object_key=object_key, bucket=bucket)
        uploaded_uris.append(uri)

    return uploaded_uris


def upload_bronze_directory(
    bronze_root: str | Path = "data/bronze",
    bucket: str | None = None,
) -> list[str]:
    """
    Upload all JSONL.GZ files under the Bronze directory.

    Intended for full uploads, not routine incremental ingestion.
    """
    root = Path(bronze_root).resolve()

    if not root.is_dir():
        raise NotADirectoryError(f"Bronze directory does not exist: {root}")

    files = sorted(root.rglob("*.jsonl.gz"))

    return upload_bronze_files(files=files, bronze_root=root, bucket=bucket)