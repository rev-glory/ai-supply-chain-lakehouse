
import gzip
import io
import json
import logging
from collections.abc import Iterator

from storage.s3_client import get_bucket_name, get_s3_client

logger = logging.getLogger(__name__)


def list_bronze_objects(
    prefix: str = "",
    bucket: str | None = None,
) -> list[str]:
    """
    List JSONL.GZ Bronze object keys under an optional S3 prefix.

    Handles paginated S3 listings.
    """
    target_bucket = bucket or get_bucket_name()
    client = get_s3_client()

    paginator = client.get_paginator("list_objects_v2")

    object_keys = []

    for page in paginator.paginate(
        Bucket=target_bucket,
        Prefix=prefix,
    ):
        for item in page.get("Contents", []):
            key = item["Key"]

            if key.endswith(".jsonl.gz"):
                object_keys.append(key)

    logger.info(
        "Found %d Bronze objects under s3://%s/%s",
        len(object_keys),
        target_bucket,
        prefix,
    )

    return object_keys


def iter_bronze_records(
    object_key: str,
    bucket: str | None = None,
) -> Iterator[dict]:
    """
    Stream JSON records from an S3 JSONL.GZ Bronze object.

    Each non-empty line must contain one valid JSON object.
    """
    if not object_key.endswith(".jsonl.gz"):
        raise ValueError(
            f"Unsupported Bronze object type: {object_key}"
        )

    target_bucket = bucket or get_bucket_name()
    client = get_s3_client()

    response = client.get_object(
        Bucket=target_bucket,
        Key=object_key,
    )

    body = response["Body"]

    try:
        with gzip.GzipFile(fileobj=body, mode="rb") as gz_file:
            with io.TextIOWrapper(
                gz_file,
                encoding="utf-8",
            ) as text_stream:

                for line_number, line in enumerate(text_stream, start=1):
                    if not line.strip():
                        continue

                    record = json.loads(line)

                    if not isinstance(record, dict):
                        raise ValueError(
                            f"Expected JSON object at line {line_number} "
                            f"in S3 object {object_key}"
                        )

                    yield record

    finally:
        body.close()


def iter_bronze_prefix(
    prefix: str = "",
    bucket: str | None = None,
) -> Iterator[dict]:
    """
    Stream records from every JSONL.GZ object under an S3 prefix.
    """
    target_bucket = bucket or get_bucket_name()

    for object_key in list_bronze_objects(
        prefix=prefix,
        bucket=target_bucket,
    ):
        yield from iter_bronze_records(
            object_key=object_key,
            bucket=target_bucket,
        )
