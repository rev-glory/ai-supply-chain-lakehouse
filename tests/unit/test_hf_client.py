# File: tests/unit/test_hf_client.py
# Purpose: Unit tests for the Hugging Face client: catalog pagination, page limits, error handling, retry and backoff behavior on 429, no-retry on 404, and dataset versus model URLs.
# Contents: FakeResponse and ScriptedSession test doubles, no_sleep fixture, and eight test functions.
# Depends on: pytest, ingestion.hf_client (MAX_RETRIES, MODELS, fetch_catalog_pages, fetch_file). Sleep is patched out. No network.
# Used by: make test-unit (python -m pytest tests/unit -q).

"""
Unit tests for ingestion/hf_client.py.

The HTTP session is replaced with a scripted fake, and time.sleep is patched so
retry tests run instantly.
"""

import pytest

from ingestion import hf_client
from ingestion.hf_client import (
    MAX_RETRIES,
    MODELS,
    fetch_catalog_pages,
    fetch_file,
)


class FakeResponse:
    """Stands in for a requests response with only the attributes the client reads."""

    def __init__(self, status_code=200, body=None, headers=None, content=b"", links=None):
        """Store the status, JSON body, headers, raw content, and Link header data.

        Args:
            status_code: HTTP status code.
            body: Value returned by json().
            headers: Response headers dict.
            content: Raw response bytes.
            links: Parsed Link header, as requests exposes it.
        """
        self.status_code = status_code
        self._body = body
        self.headers = headers or {}
        self.content = content
        self.links = links or {}

    def json(self):
        """Return the stored JSON body."""
        return self._body


class ScriptedSession:
    """Fake requests session. Returns queued responses in order and records every call.

    The last queued response is returned repeatedly once the queue has one item left.
    """

    def __init__(self, responses):
        """Store the queue of responses and an empty call log.

        Args:
            responses: List of FakeResponse objects, returned in order.
        """
        self._responses = list(responses)
        self.calls = []

    def get(self, url, params=None, timeout=None):
        """Record the call and return the next queued response."""
        self.calls.append({"url": url, "params": params})
        if len(self._responses) > 1:
            return self._responses.pop(0)
        return self._responses[0]


@pytest.fixture
def no_sleep(monkeypatch):
    """Replace time.sleep with a recorder, so retry tests do not wait.

    Returns:
        The list that receives each requested sleep duration.
    """
    calls = []
    monkeypatch.setattr(hf_client.time, "sleep", lambda s: calls.append(s))
    return calls


def test_two_page_pagination_follows_next_link():
    """The second request uses the URL from the first page's next link, and both pages are returned."""
    page2_url = "https://huggingface.co/api/models?cursor=abc"
    session = ScriptedSession([
        FakeResponse(200, body=[{"id": "a"}],
                     links={"next": {"url": page2_url}}),
        FakeResponse(200, body=[{"id": "b"}]),
    ])

    pages = list(fetch_catalog_pages(session, MODELS, {"limit": 20}))

    assert pages == [[{"id": "a"}], [{"id": "b"}]]
    assert len(session.calls) == 2
    assert session.calls[1]["url"] == page2_url


def test_max_pages_stops_early():
    """With max_pages=1, only the first page is requested, even if a next link exists."""
    session = ScriptedSession([
        FakeResponse(200, body=[{"id": "a"}],
                     links={"next": {"url": "https://huggingface.co/api/models?cursor=x"}}),
        FakeResponse(200, body=[{"id": "b"}]),
    ])

    pages = list(fetch_catalog_pages(session, MODELS, {"limit": 20}, max_pages=1))

    assert pages == [[{"id": "a"}]]
    assert len(session.calls) == 1


def test_non_200_on_catalog_raises_with_page_number():
    """A failing catalog page raises RuntimeError, and the message names the page number."""
    session = ScriptedSession([FakeResponse(500)])

    with pytest.raises(RuntimeError, match="page 1"):
        list(fetch_catalog_pages(session, MODELS, {"limit": 20}))


def test_429_then_success_retries_and_returns_ok(no_sleep):
    """One 429 followed by a 200 gives status ok, with one sleep no longer than Retry-After."""
    session = ScriptedSession([
        FakeResponse(429, headers={"Retry-After": "3"}),
        FakeResponse(200, content=b"license: mit"),
    ])

    result = fetch_file(session, "org/a", "README.md")

    assert result["status"] == "ok"
    assert result["content"] == b"license: mit"
    assert len(no_sleep) == 1
    assert no_sleep[0] <= 3


def test_retries_exhausted_on_persistent_429_sleeps_one_less_than_max(no_sleep):
    """Persistent 429 responses end with retry_exhausted, after MAX_RETRIES - 1 sleeps."""
    session = ScriptedSession([FakeResponse(429)])

    result = fetch_file(session, "org/a", "README.md")

    assert result["status"] == "retry_exhausted"
    assert len(no_sleep) == MAX_RETRIES - 1


def test_404_is_not_retried(no_sleep):
    """A 404 gives status not_found after one request, with no sleep."""
    session = ScriptedSession([FakeResponse(404)])

    result = fetch_file(session, "org/a", "README.md")

    assert result["status"] == "not_found"
    assert len(session.calls) == 1
    assert no_sleep == []


def test_dataset_file_url_contains_datasets_prefix():
    """Dataset files are fetched from the /datasets/ path."""
    session = ScriptedSession([FakeResponse(200, content=b"x")])

    fetch_file(session, "org/data", "README.md", repo_type="dataset")

    assert "/datasets/org/data/" in session.calls[0]["url"]


def test_model_file_url_has_no_datasets_prefix():
    """Model files are fetched from the root path, without /datasets/."""
    session = ScriptedSession([FakeResponse(200, content=b"x")])

    fetch_file(session, "org/model", "README.md", repo_type="model")

    assert "/datasets/" not in session.calls[0]["url"]