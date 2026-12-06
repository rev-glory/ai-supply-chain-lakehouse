
import gzip
import io
import json

import pytest

from storage import bronze_reader


class FakePaginator:
    def __init__(self, pages):
        self.pages = pages

    def paginate(self, **kwargs):
        return iter(self.pages)


class FakeS3Client:
    def __init__(self, pages=None, objects=None):
        self.pages = pages or []
        self.objects = objects or {}

    def get_paginator(self, operation):
        assert operation == "list_objects_v2"
        return FakePaginator(self.pages)

    def get_object(self, Bucket, Key):
        return {"Body": self.objects[Key]}


def compressed_jsonl(records):
    content = "\n".join(
        json.dumps(record) for record in records
    ) + "\n"
    return gzip.compress(content.encode("utf-8"))


def test_list_bronze_objects_handles_pagination(monkeypatch):
    client = FakeS3Client(
        pages=[
            {"Contents": [
                {"Key": "bronze/part-1.jsonl.gz"},
                {"Key": "bronze/readme.txt"},
            ]},
            {"Contents": [
                {"Key": "bronze/part-2.jsonl.gz"},
            ]},
        ]
    )

    monkeypatch.setattr(
        bronze_reader,
        "get_s3_client",
        lambda: client,
    )

    result = bronze_reader.list_bronze_objects(
        prefix="bronze/",
        bucket="test-bucket",
    )

    assert result == [
        "bronze/part-1.jsonl.gz",
        "bronze/part-2.jsonl.gz",
    ]


def test_iter_bronze_records_decompresses_and_parses(monkeypatch):
    records = [
        {"id": 1, "name": "first"},
        {"id": 2, "name": "second"},
    ]

    client = FakeS3Client(
        objects={
            "bronze/data.jsonl.gz": io.BytesIO(
                compressed_jsonl(records)
            )
        }
    )

    monkeypatch.setattr(
        bronze_reader,
        "get_s3_client",
        lambda: client,
    )

    result = list(
        bronze_reader.iter_bronze_records(
            "bronze/data.jsonl.gz",
            bucket="test-bucket",
        )
    )

    assert result == records


def test_iter_bronze_records_skips_blank_lines(monkeypatch):
    content = (
        '{"id": 1}\n'
        '\n'
        '  \n'
        '{"id": 2}\n'
    )

    client = FakeS3Client(
        objects={
            "bronze/data.jsonl.gz": io.BytesIO(
                gzip.compress(content.encode("utf-8"))
            )
        }
    )

    monkeypatch.setattr(
        bronze_reader,
        "get_s3_client",
        lambda: client,
    )

    result = list(
        bronze_reader.iter_bronze_records(
            "bronze/data.jsonl.gz",
            bucket="test-bucket",
        )
    )

    assert result == [{"id": 1}, {"id": 2}]


def test_iter_bronze_records_rejects_invalid_extension():
    with pytest.raises(ValueError):
        list(
            bronze_reader.iter_bronze_records(
                "bronze/data.csv"
            )
        )


def test_iter_bronze_records_rejects_non_object_json(monkeypatch):
    content = '[1, 2, 3]\n'

    client = FakeS3Client(
        objects={
            "bronze/data.jsonl.gz": io.BytesIO(
                gzip.compress(content.encode("utf-8"))
            )
        }
    )

    monkeypatch.setattr(
        bronze_reader,
        "get_s3_client",
        lambda: client,
    )

    with pytest.raises(ValueError, match="Expected JSON object"):
        list(
            bronze_reader.iter_bronze_records(
                "bronze/data.jsonl.gz",
                bucket="test-bucket",
            )
        )


def test_iter_bronze_records_rejects_invalid_json(monkeypatch):
    content = '{"id": 1\n'

    client = FakeS3Client(
        objects={
            "bronze/data.jsonl.gz": io.BytesIO(
                gzip.compress(content.encode("utf-8"))
            )
        }
    )

    monkeypatch.setattr(
        bronze_reader,
        "get_s3_client",
        lambda: client,
    )

    with pytest.raises(json.JSONDecodeError):
        list(
            bronze_reader.iter_bronze_records(
                "bronze/data.jsonl.gz",
                bucket="test-bucket",
            )
        )


def test_iter_bronze_prefix_reads_multiple_objects(monkeypatch):
    records_one = [{"id": 1}]
    records_two = [{"id": 2}]

    client = FakeS3Client(
        pages=[
            {"Contents": [
                {"Key": "bronze/part-1.jsonl.gz"},
                {"Key": "bronze/part-2.jsonl.gz"},
            ]}
        ],
        objects={
            "bronze/part-1.jsonl.gz": io.BytesIO(
                compressed_jsonl(records_one)
            ),
            "bronze/part-2.jsonl.gz": io.BytesIO(
                compressed_jsonl(records_two)
            ),
        },
    )

    monkeypatch.setattr(
        bronze_reader,
        "get_s3_client",
        lambda: client,
    )

    result = list(
        bronze_reader.iter_bronze_prefix(
            prefix="bronze/",
            bucket="test-bucket",
        )
    )

    assert result == records_one + records_two

def test_iter_bronze_records_closes_response_body(monkeypatch):
    body = io.BytesIO(compressed_jsonl([{"id": 1}]))

    client = FakeS3Client(
        objects={"bronze/data.jsonl.gz": body}
    )

    monkeypatch.setattr(
        bronze_reader,
        "get_s3_client",
        lambda: client,
    )

    list(
        bronze_reader.iter_bronze_records(
            "bronze/data.jsonl.gz",
            bucket="test-bucket",
        )
    )

    assert body.closed