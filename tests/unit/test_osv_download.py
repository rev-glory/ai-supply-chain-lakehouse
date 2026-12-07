# File: tests/unit/test_osv_download.py
# Purpose: Unit tests for osv_client.download_all_zip(): streamed writes, disk-space refusal before any request, keeping the zip when bootstrap fails, and deleting it only after success.
# Contents: FakeStreamResponse and FakeSession test doubles, plenty_of_space() and no_space() helpers, CHUNKS, and four test functions.
# Depends on: pytest, ingestion.osv_client. Uses fake sessions and pytest's tmp_path. No network.
# Used by: make test-unit (python -m pytest tests/unit -q).

"""
Unit tests for the all.zip download in ingestion/osv_client.py.

The HTTP session and the disk-space check are replaced with fakes, so no network
or real disk checks are needed.
"""

import os

import pytest

from ingestion import osv_client


class FakeStreamResponse:
    """Stands in for a streamed requests response."""

    def __init__(self, chunks, status_code=200, content_length=None):
        """Store the chunks to yield and the status and headers to report.

        Args:
            chunks: Byte strings returned, in order, by iter_content().
            status_code: HTTP status to report.
            content_length: Value for the Content-Length header, or None to omit it.
        """
        self._chunks = chunks
        self.status_code = status_code
        self.headers = {}
        if content_length is not None:
            self.headers["Content-Length"] = str(content_length)

    def iter_content(self, chunk_size=None):
        """Yield the stored chunks. chunk_size is accepted and ignored."""
        yield from self._chunks

    def raise_for_status(self):
        """Raise RuntimeError for status codes of 400 and above."""
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class FakeSession:
    """Stands in for a requests.Session. Records each GET call and returns one fixed response."""

    def __init__(self, response):
        """Store the response to return and an empty call log.

        Args:
            response: The FakeStreamResponse returned by every get().
        """
        self._response = response
        self.calls = []

    def get(self, url, stream=False, timeout=None):
        """Record the call and return the fixed response."""
        self.calls.append({"url": url, "stream": stream})
        return self._response


def plenty_of_space(path):
    """Report 1 TB free. Used when the disk check should pass."""
    return 10**12


def no_space(path):
    """Report 0 bytes free. Used when the disk check should fail."""
    return 0


# Three chunks, to exercise the streaming loop more than once.
CHUNKS = [b"PK\x03\x04", b"chunk-two", b"chunk-three"]


def test_writes_streamed_chunks_to_target(tmp_path):
    """The bytes read by bootstrap equal the concatenation of all the streamed chunks."""
    target = tmp_path / "all.zip"
    session = FakeSession(FakeStreamResponse(CHUNKS, content_length=sum(map(len, CHUNKS))))
    seen = {}

    def capture(path):
        """Record the bytes of the file passed to bootstrap."""
        with open(path, "rb") as f:
            seen["bytes"] = f.read()
        return 0

    osv_client.download_all_zip(session, target, free_space=plenty_of_space, bootstrap=capture)

    assert seen["bytes"] == b"".join(CHUNKS)


def test_fails_before_request_when_disk_space_is_short(tmp_path):
    """With too little free space, the function raises before any HTTP call or file write."""
    target = tmp_path / "all.zip"
    session = FakeSession(FakeStreamResponse(CHUNKS, content_length=100))

    with pytest.raises(RuntimeError, match="disk"):
        osv_client.download_all_zip(
            session, target, free_space=no_space, bootstrap=lambda p: 0, size_hint=100
        )

    assert session.calls == []
    assert not target.exists()


def test_keeps_zip_when_bootstrap_fails(tmp_path):
    """If bootstrap raises, the downloaded zip stays on disk for inspection."""
    target = tmp_path / "all.zip"
    session = FakeSession(FakeStreamResponse(CHUNKS, content_length=100))

    def failing_bootstrap(path):
        """Raise, to simulate a bad archive."""
        raise ValueError("bad archive")

    with pytest.raises(ValueError):
        osv_client.download_all_zip(
            session, target, free_space=plenty_of_space, bootstrap=failing_bootstrap
        )

    assert target.exists()


def test_deletes_zip_only_after_bootstrap_succeeds(tmp_path):
    """The zip exists while bootstrap runs, is removed afterwards, and the bootstrap result is returned."""
    target = tmp_path / "all.zip"
    session = FakeSession(FakeStreamResponse(CHUNKS, content_length=100))
    seen_during_bootstrap = []

    def ok_bootstrap(path):
        """Record whether the file exists while bootstrap runs, then return a count."""
        seen_during_bootstrap.append(os.path.exists(path))
        return 3

    result = osv_client.download_all_zip(
        session, target, free_space=plenty_of_space, bootstrap=ok_bootstrap
    )

    assert seen_during_bootstrap == [True]
    assert not target.exists()
    assert result == 3