from ingestion import osv_client


class FakeHeadResponse:
    def __init__(self, headers):
        self.headers = headers

class FakeHeadSession:
    def __init__(self, headers):
        self._headers = headers
        self.calls = []

    def head(self, url, allow_redirects=False, timeout=None):
        self.calls.append({"url": url, "allow_redirects": allow_redirects})
        return FakeHeadResponse(self._headers)


def test_returns_content_length_as_int():
    session = FakeHeadSession({"Content-Length": "38352904"})

    size = osv_client.fetch_all_zip_size(session)

    assert size == 38352904
    assert isinstance(size, int)
    assert session.calls == [{"url": osv_client.ALL_ZIP_URL, "allow_redirects": True}]


def test_returns_zero_when_content_length_missing():
    session = FakeHeadSession({})

    size = osv_client.fetch_all_zip_size(session)

    assert size == 0