"""Shared test fixtures: fake HTTP transport + landing areas.

Contract rule: NO real network in unit tests, ever. ApiClient takes an
injectable requests.Session, and every test here feeds it a FakeSession.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
import requests

# Make the src/ package importable without installing the wheel.
SRC = Path(__file__).resolve().parents[1] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))


class FakeResponse:
    """Minimal stand-in for requests.Response (status, headers, body)."""

    def __init__(self, status_code: int, body, headers: dict | None = None):
        self.status_code = status_code
        self._body = body
        self.text = body if isinstance(body, str) else json.dumps(body)
        self.headers = headers or {"Content-Type": "application/json; charset=utf-8"}

    def json(self):
        if isinstance(self._body, dict):
            return self._body
        raise ValueError("body is not JSON")


class FakeSession:
    """Serves queued responses/exceptions in order and records every call."""

    def __init__(self, items=()):
        self.items = list(items)
        self.calls: list[tuple[str, dict]] = []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, dict(params or {})))
        if not self.items:
            raise AssertionError("FakeSession ran out of queued responses")
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    @property
    def last_params(self) -> dict:
        return self.calls[-1][1]


def envelope(offset: int = 0, count: int = 1, total: int | None = None) -> dict:
    """A valid FDIC-style envelope with wrapped records (see contract §3)."""
    total = total if total is not None else offset + count
    data = [
        {
            "data": {
                "ID": f"{1000 + offset + i}_20260930",
                "CERT": 1000 + offset + i,
                "REPDTE": "20260930",
                "ASSET": 1000,
            },
            "score": 1.0,
        }
        for i in range(count)
    ]
    return {"data": data, "meta": {"total": total}}


def ok(offset: int = 0, count: int = 1, total: int | None = None) -> FakeResponse:
    """A valid 200 JSON page."""
    return FakeResponse(200, envelope(offset, count, total))


class ConnectionReset(requests.exceptions.ConnectionError):
    """Raised inside FakeSession to mimic a real network error the client
    must catch, retry, and eventually quarantine."""


@pytest.fixture
def sleep_log(monkeypatch):
    """Capture every time.sleep call instead of actually sleeping."""
    import banksentinel_etl.ingestion.common as common

    delays: list[float] = []
    monkeypatch.setattr(common.time, "sleep", lambda seconds: delays.append(seconds))
    return delays


@pytest.fixture
def landing_volume(tmp_path):
    """A throwaway landing volume root: tests never touch the real one."""
    return str(tmp_path)


@pytest.fixture
def fake_client():
    """Factory: ApiClient over a FakeSession with no pacing delay."""
    from banksentinel_etl.ingestion.common import ApiClient

    def make(items=()):
        session = FakeSession(items)
        client = ApiClient(
            "https://fake.test",
            session=session,
            inter_page_delay_seconds=0.0,
        )
        return client, session

    return make
