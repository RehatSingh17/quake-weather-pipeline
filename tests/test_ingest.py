"""Tests for retry/backoff and schema-drift handling in ingest.py (no network needed)."""
import sys
from pathlib import Path

import pytest
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import ingest  # noqa: E402


class FakeResp:
    def __init__(self, status, body=None, headers=None):
        self.status_code, self._body, self.headers = status, body, headers or {}
        self.url, self.text = "http://fake", ""

    def json(self):
        return self._body


class FakeSession:
    def __init__(self, responses):
        self.responses, self.calls = list(responses), 0

    def get(self, url, params=None, timeout=None):
        self.calls += 1
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(ingest.time, "sleep", lambda s: None)


def test_retries_then_succeeds():
    s = FakeSession([FakeResp(429, headers={"Retry-After": "1"}), requests.Timeout(), FakeResp(503), FakeResp(200, {"ok": 1})])
    assert ingest.fetch_json(s, "http://x") == {"ok": 1}
    assert s.calls == 4


def test_gives_up_after_max_retries():
    s = FakeSession([FakeResp(500)] * 3)
    with pytest.raises(ingest.IngestError):
        ingest.fetch_json(s, "http://x", max_retries=3)
    assert s.calls == 3


def test_client_error_is_not_retried():
    s = FakeSession([FakeResp(400)])
    with pytest.raises(ingest.IngestError):
        ingest.fetch_json(s, "http://x")
    assert s.calls == 1


def test_schema_drift_is_tolerated(caplog):
    payload = {"type": "FeatureCollection", "features": [
        {"id": "a", "properties": {"time": 1, "updated": 2, "brand_new_field": 9}, "geometry": {"coordinates": [1, 2, 3]}}]}
    assert len(ingest.validate_usgs(payload)) == 1
    assert "brand_new_field" in caplog.text
