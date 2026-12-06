# File: tests/unit/test_osv_head.py
# Purpose: Unit tests for osv_client.fetch_all_zip_size(): reads Content-Length from a HEAD request and returns 0 when the header is missing.
# Contents: FakeHeadResponse and FakeHeadSession test doubles, and two test functions.
# Depends on: ingestion.osv_client (fetch_all_zip_size, ALL_ZIP_URL). No network.
# Used by: make test-unit (python -m pytest tests/unit -q).

"""
Unit tests for the HEAD request that sizes all.zip, in ingestion/osv_client.py.
"""

from ingestion import osv_client


class FakeHeadResponse:
    """Stands in for a requests response to a HEAD request. Holds only headers."""

    def __init__(self, headers):
        """Store the headers to report.

        Args:
            headers: Dict of response headers.
        """
        self.headers = headers


class FakeHeadSession:
    """Stands in for a requests.Session. Records HEAD calls and returns fixed headers."""

    def __init__(self, headers):
        """Store the headers to return and an empty call log.

        Args:
            headers: Dict of response headers returned by every head() call.
        """
        self._headers = headers
        self.calls = []

    def head(self, url, allow_redirects=False, timeout=None):
        """Record the call and return a response with the fixed headers."""
        self.calls.append({"url": url, "allow_redirects": allow_redirects})
        return FakeHeadResponse(self._headers)


def test_returns_content_length_as_int():
    """The Content-Length header is returned as an int, and the request uses ALL_ZIP_URL with redirects allowed."""
    session = FakeHeadSession({"Content-Length": "38352904"})

    size = osv_client.fetch_all_zip_size(session)

    assert size == 38352904
    assert isinstance(size, int)
    assert session.calls == [{"url": osv_client.ALL_ZIP_URL, "allow_redirects": True}]


def test_returns_zero_when_content_length_missing():
    """With no Content-Length header, the function returns 0, which skips the disk-space check."""
    session = FakeHeadSession({})

    size = osv_client.fetch_all_zip_size(session)

    assert size == 0