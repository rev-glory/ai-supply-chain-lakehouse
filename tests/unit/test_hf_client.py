import pytest

from ingestion import hf_client
from ingestion.hf_client import (
    MAX_RETRIES,
    MODELS,
    fetch_catalog_pages,
    fetch_file,
)


class FakeResponse:
    def __init__(self, status_code=200, body=None, headers=None, content=b"", links=None):
        self.status_code = status_code
        self._body = body
        self.headers = headers or {}
        self.content = content
        self.links = links or {}

    def json(self):
        return self._body


class ScriptedSession:
    """Returns queued responses in order and records every call."""

    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append({"url": url, "params": params})
        if len(self._responses) > 1:
            return self._responses.pop(0)
        return self._responses[0]


@pytest.fixture
def no_sleep(monkeypatch):
    """Record sleep calls without waiting."""
    calls = []
    monkeypatch.setattr(hf_client.time, "sleep", lambda s: calls.append(s))
    return calls


def test_two_page_pagination_follows_next_link():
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
    session = ScriptedSession([
        FakeResponse(200, body=[{"id": "a"}],
                     links={"next": {"url": "https://huggingface.co/api/models?cursor=x"}}),
        FakeResponse(200, body=[{"id": "b"}]),
    ])

    pages = list(fetch_catalog_pages(session, MODELS, {"limit": 20}, max_pages=1))

    assert pages == [[{"id": "a"}]]
    assert len(session.calls) == 1


def test_non_200_on_catalog_raises_with_page_number():
    session = ScriptedSession([FakeResponse(500)])

    with pytest.raises(RuntimeError, match="page 1"):
        list(fetch_catalog_pages(session, MODELS, {"limit": 20}))


def test_429_then_success_retries_and_returns_ok(no_sleep):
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
    session = ScriptedSession([FakeResponse(429)])

    result = fetch_file(session, "org/a", "README.md")

    assert result["status"] == "retry_exhausted"
    assert len(no_sleep) == MAX_RETRIES - 1


def test_404_is_not_retried(no_sleep):
    session = ScriptedSession([FakeResponse(404)])

    result = fetch_file(session, "org/a", "README.md")

    assert result["status"] == "not_found"
    assert len(session.calls) == 1
    assert no_sleep == []


def test_dataset_file_url_contains_datasets_prefix():
    session = ScriptedSession([FakeResponse(200, content=b"x")])

    fetch_file(session, "org/data", "README.md", repo_type="dataset")

    assert "/datasets/org/data/" in session.calls[0]["url"]


def test_model_file_url_has_no_datasets_prefix():
    session = ScriptedSession([FakeResponse(200, content=b"x")])

    fetch_file(session, "org/model", "README.md", repo_type="model")

    assert "/datasets/" not in session.calls[0]["url"]