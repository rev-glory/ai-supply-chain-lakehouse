
import logging
import os
from pathlib import Path

import boto3
from dotenv import load_dotenv
from botocore.exceptions import BotoCoreError, ClientError

# Load project-level environment configuration.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

logger = logging.getLogger(__name__)

DEFAULT_BUCKET = "ai-supply-chain-bronze"
DEFAULT_REGION = "ap-south-1"


def get_bucket_name() -> str:
    return os.environ.get("S3_BUCKET", DEFAULT_BUCKET)


def get_s3_client():
    """Create an S3 client using AWS CLI credentials."""
    region = os.environ.get("AWS_REGION", DEFAULT_REGION)
    return boto3.client("s3", region_name=region)


def upload_file(
    local_path: str | Path,
    object_key: str,
    bucket: str | None = None,
) -> str:
    """Upload a completed local Bronze file to S3."""
    path = Path(local_path)

    if not path.is_file():
        raise FileNotFoundError(f"Bronze file not found: {path}")

    target_bucket = bucket or get_bucket_name()

    try:
        client = get_s3_client()
        client.upload_file(str(path), target_bucket, object_key)

        s3_uri = f"s3://{target_bucket}/{object_key}"
        logger.info("Uploaded Bronze file to %s", s3_uri)
        return s3_uri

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
    S3 keys preserve paths relative to bronze_root.
    """
    root = Path(bronze_root).resolve()

    if not root.is_dir():
        raise NotADirectoryError(
            f"Bronze directory does not exist: {root}"
        )

    uploaded_uris = []

    for file in files:
        path = Path(file).resolve()

        try:
            relative_path = path.relative_to(root)
        except ValueError:
            raise ValueError(
                f"File is outside the Bronze directory: {path}"
            )

        if not path.is_file():
            raise FileNotFoundError(
                f"Bronze file not found: {path}"
            )

        if not path.name.endswith(".jsonl.gz"):
            raise ValueError(
                f"Unsupported Bronze file type: {path.name}"
            )

        object_key = relative_path.as_posix()

        s3_uri = upload_file(
            local_path=path,
            object_key=object_key,
            bucket=bucket,
        )

        uploaded_uris.append(s3_uri)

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
        raise NotADirectoryError(
            f"Bronze directory does not exist: {root}"
        )

    files = sorted(root.rglob("*.jsonl.gz"))

    return upload_bronze_files(
        files=files,
        bronze_root=root,
        bucket=bucket,
    )
