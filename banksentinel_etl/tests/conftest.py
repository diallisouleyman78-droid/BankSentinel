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


# ---------------------------------------------------------------------------
# FRED helpers (fred_macro contract)
# ---------------------------------------------------------------------------


def fred_observation(date_: str, value: str) -> dict:
    """One FRED observation record — values are strings; '.' means missing."""
    return {"date": date_, "value": value, "realtime_start": "2026-12-12", "realtime_end": "2026-12-12"}


def fred_envelope(observations: list, count: int | None = None) -> dict:
    """A valid FRED /series/observations envelope (contract section 9)."""
    return {
        "count": count if count is not None else len(observations),
        "limit": 1000,
        "offset": 0,
        "observations": observations,
    }


def fred_ok(observations: list, count: int | None = None) -> FakeResponse:
    """A valid 200 FRED observations page."""
    return FakeResponse(200, fred_envelope(observations, count))


def fred_meta_ok(series_id: str = "GDPC1") -> FakeResponse:
    """A valid 200 FRED /series metadata response: {"seriess": [...]} —
    deliberately NOT observations/count shaped (it needs its own rule)."""
    return FakeResponse(
        200,
        {
            "seriess": [
                {
                    "id": series_id,
                    "title": f"{series_id} title",
                    "units": "Units",
                    "frequency": "Monthly",
                    "seasonal_adjustment": "Seasonally Adjusted",
                }
            ]
        },
    )


class ConnectionReset(requests.exceptions.ConnectionError):
    """Raised inside FakeSession to mimic a real network error the client
    must catch, retry, and eventually quarantine."""


# ---------------------------------------------------------------------------
# Treasury helpers (treasury_avg_interest_rates contract)
# ---------------------------------------------------------------------------


def treasury_record(
    record_date: str,
    security_type: str,
    security: str,
    rate: str,
) -> dict:
    """One avg_interest_rates record — every field a string, exactly as the
    Fiscal Data API delivers it (contract section 3)."""
    return {
        "record_date": record_date,
        "security_type_desc": security_type,
        "security_desc": security,
        "avg_interest_rate_amt": rate,
        "src_line_nbr": "1",
        "record_fiscal_year": "2027",
        "record_fiscal_quarter": "1",
        "record_calendar_year": "2026",
        "record_calendar_quarter": "4",
        "record_calendar_month": "11",
        "record_calendar_day": "30",
    }


def treasury_envelope(records: list, total_count: int | None = None) -> dict:
    """A valid Fiscal Data v2 envelope: data + meta.total-count (contract
    section 9). Mirrors the live probe shape."""
    return {
        "data": records,
        "meta": {
            "count": len(records),
            "labels": [],
            "dataTypes": {},
            "dataFormats": {},
            "total-count": total_count if total_count is not None else len(records),
            "total-pages": 1,
        },
        "links": {"self": "", "first": "", "prev": None, "next": None, "last": ""},
    }


def treasury_ok(records: list, total_count: int | None = None) -> FakeResponse:
    """A valid 200 Fiscal Data v2 page."""
    return FakeResponse(200, treasury_envelope(records, total_count))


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


@pytest.fixture
def fake_fred_client():
    """Factory: FRED-configured ApiClient (file_type + observations/count
    envelope rule) over a FakeSession with no pacing delay."""
    from banksentinel_etl.ingestion.common import ApiClient, FRED_ENVELOPE

    def make(items=()):
        session = FakeSession(items)
        client = ApiClient(
            "https://api.stlouisfed.org/fred",
            api_key="test-key",
            session=session,
            envelope_rule=FRED_ENVELOPE,
            format_param="file_type",
            inter_page_delay_seconds=0.0,
        )
        return client, session

    return make


@pytest.fixture
def fake_treasury_client():
    """Factory: Treasury-configured ApiClient (explicit format param +
    data/meta.total-count envelope rule, NO api key) over a FakeSession
    with no pacing delay."""
    from banksentinel_etl.ingestion.common import ApiClient, TREASURY_ENVELOPE

    def make(items=()):
        session = FakeSession(items)
        client = ApiClient(
            "https://api.fiscaldata.treasury.gov/services/api/fiscal_service",
            session=session,
            envelope_rule=TREASURY_ENVELOPE,
            format_param="format",
            inter_page_delay_seconds=0.0,
        )
        return client, session

    return make
