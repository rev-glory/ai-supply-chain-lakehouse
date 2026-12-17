# File: scripts/bootstrap_storage.py
# Purpose: Create the object store bucket in MinIO if it does not exist. Safe to rerun.
# Used by: make bootstrap.

from storage.s3_client import get_bucket_name, get_s3_client


def main() -> int:
    bucket = get_bucket_name()
    client = get_s3_client()
    existing = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
    if bucket in existing:
        print(f"Bucket exists: {bucket}")
    else:
        client.create_bucket(Bucket=bucket)
        print(f"Created bucket: {bucket}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())