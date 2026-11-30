import os

import pytest

from ingestion import osv_client


class FakeStreamResponse:
    def __init__(self, chunks, status_code=200, content_length=None):
        self._chunks = chunks
        self.status_code = status_code
        self.headers = {}
        if content_length is not None:
            self.headers["Content-Length"] = str(content_length)

    def iter_content(self, chunk_size=None):
        yield from self._chunks

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeSession:
    def __init__(self, response):
        self._response = response
        self.calls = []

    def get(self, url, stream=False, timeout=None):
        self.calls.append({"url": url, "stream": stream})
        return self._response


def plenty_of_space(path):
    return 10**12  # 1 TB free


def no_space(path):
    return 0


CHUNKS = [b"PK\x03\x04", b"chunk-two", b"chunk-three"]


def test_writes_streamed_chunks_to_target(tmp_path):
    target = tmp_path / "all.zip"
    session = FakeSession(FakeStreamResponse(CHUNKS, content_length=sum(map(len, CHUNKS))))
    seen = {}

    def capture(path):
        with open(path, "rb") as f:
            seen["bytes"] = f.read()
        return 0

    osv_client.download_all_zip(session, target, free_space=plenty_of_space, bootstrap=capture)

    assert seen["bytes"] == b"".join(CHUNKS)


def test_fails_before_request_when_disk_space_is_short(tmp_path):
    target = tmp_path / "all.zip"
    session = FakeSession(FakeStreamResponse(CHUNKS, content_length=100))

    with pytest.raises(RuntimeError, match="disk"):
        osv_client.download_all_zip(
            session, target, free_space=no_space, bootstrap=lambda p: 0, size_hint=100
        )

    assert session.calls == []
    assert not target.exists()


def test_keeps_zip_when_bootstrap_fails(tmp_path):
    target = tmp_path / "all.zip"
    session = FakeSession(FakeStreamResponse(CHUNKS, content_length=100))

    def failing_bootstrap(path):
        raise ValueError("bad archive")

    with pytest.raises(ValueError):
        osv_client.download_all_zip(
            session, target, free_space=plenty_of_space, bootstrap=failing_bootstrap
        )

    assert target.exists()


def test_deletes_zip_only_after_bootstrap_succeeds(tmp_path):
    target = tmp_path / "all.zip"
    session = FakeSession(FakeStreamResponse(CHUNKS, content_length=100))
    seen_during_bootstrap = []

    def ok_bootstrap(path):
        seen_during_bootstrap.append(os.path.exists(path))
        return 3

    result = osv_client.download_all_zip(
        session, target, free_space=plenty_of_space, bootstrap=ok_bootstrap
    )

    assert seen_during_bootstrap == [True]
    assert not target.exists()
    assert result == 3