"""Contract §8/§9 tests for ApiClient, LandingRun, and paginate.

Every test runs against a FakeSession — no network, no real sleeping.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from banksentinel_etl.ingestion import common
from banksentinel_etl.ingestion.common import ApiClient, LandingRun, paginate

from conftest import ConnectionReset, FakeResponse, FakeSession, ok


class TestValidationGate:
    """Contract §9: what counts as a valid 200 response."""

    def test_success_passes_gate(self, fake_client):
        client, session = fake_client([ok(0, 3, 7)])
        result = client.get("/financials", {})
        assert result.ok is True
        assert result.status_code == 200
        assert len(result.data) == 3
        assert result.total == 7

    def test_wrong_content_type_quarantined(self, fake_client):
        client, session = fake_client(
            [FakeResponse(200, "plain text body", {"Content-Type": "text/html"})]
        )
        result = client.get("/financials", {})
        assert result.ok is False
        assert result.quarantine["reason"] == "invalid_content_type"
        assert result.quarantine["body_excerpt"].startswith("plain text")

    def test_html_body_quarantined_not_landed(self, fake_client):
        # 200 + JSON content type + HTML body must never be landed.
        client, session = fake_client([FakeResponse(200, "<html>error page</html>")])
        result = client.get("/financials", {})
        assert result.ok is False
        assert result.quarantine["reason"] == "invalid_json"

    def test_missing_meta_quarantined(self, fake_client):
        client, session = fake_client([FakeResponse(200, {"data": []})])
        result = client.get("/financials", {})
        assert result.ok is False
        assert result.quarantine["reason"] == "invalid_envelope_shape"

    def test_data_not_a_list_quarantined(self, fake_client):
        client, session = fake_client(
            [FakeResponse(200, {"data": {"oops": 1}, "meta": {"total": 1}})]
        )
        result = client.get("/financials", {})
        assert result.ok is False
        assert result.quarantine["reason"] == "invalid_envelope_shape"


class TestRequestParams:
    def test_format_json_always_explicit(self, fake_client):
        client, session = fake_client([ok()])
        client.get("/financials", {"filters": "REPDTE:[20250331 TO 20260930]"})
        assert session.last_params["format"] == "json"

    def test_optional_api_key_injected(self):
        session = FakeSession([ok()])
        client = ApiClient("https://fake.test", api_key="secret-value", session=session)
        client.get("/financials", {})
        assert session.last_params["api_key"] == "secret-value"

    def test_no_api_key_by_default(self, fake_client):
        client, session = fake_client([ok()])
        client.get("/financials", {})
        assert "api_key" not in session.last_params


class TestRetries:
    """Contract §8: 429/5xx/network retried with backoff; 400 never."""

    def test_5xx_retried_then_succeeds(self, fake_client, sleep_log):
        client, session = fake_client(
            [FakeResponse(503, "boom"), FakeResponse(503, "boom"), ok(0, 1, 1)]
        )
        result = client.get("/financials", {})
        assert result.ok is True
        assert len(session.calls) == 3
        assert len(sleep_log) == 2
        # Exponential: attempt 2's delay (2s + jitter) must exceed attempt 1's (1s + jitter).
        assert sleep_log[1] > sleep_log[0]

    def test_retry_after_header_honored(self, fake_client, sleep_log):
        client, session = fake_client(
            [
                FakeResponse(429, "slow down", {"Retry-After": "7"}),
                ok(0, 1, 1),
            ]
        )
        result = client.get("/financials", {})
        assert result.ok is True
        assert len(sleep_log) == 1
        assert 7 <= sleep_log[0] < 8  # Retry-After base + <1s jitter

    def test_429_without_retry_after_uses_backoff(self, fake_client, sleep_log):
        client, session = fake_client(
            [FakeResponse(429, "slow down"), ok(0, 1, 1)]
        )
        result = client.get("/financials", {})
        assert result.ok is True
        assert 1 <= sleep_log[0] < 2  # base delay for attempt 1 is 1s + jitter

    def test_retries_exhausted_marks_failed(self, fake_client, sleep_log):
        client, session = fake_client([FakeResponse(503, "boom")] * 5)
        result = client.get("/financials", {})
        assert result.ok is False
        assert result.quarantine["reason"] == "retries_exhausted_status_503"
        assert len(session.calls) == 5
        assert len(sleep_log) == 4

    def test_backoff_capped_at_60_seconds(self, sleep_log):
        # A huge Retry-After must still be capped at 60s.
        session = FakeSession(
            [FakeResponse(429, "x", {"Retry-After": "9999"}), ok()]
        )
        client = ApiClient("https://fake.test", session=session)
        result = client.get("/financials", {})
        assert result.ok is True
        assert sleep_log[0] <= 60.0

    def test_400_never_retried(self, fake_client, sleep_log):
        client, session = fake_client([FakeResponse(400, "<html>bad param</html>")])
        result = client.get("/financials", {})
        assert result.ok is False
        assert result.quarantine["reason"] == "non_retryable_status_400"
        assert len(session.calls) == 1
        assert sleep_log == []

    def test_network_errors_retried_then_quarantined(self, fake_client, sleep_log):
        client, session = fake_client([ConnectionReset("dns blew up")] * 5)
        result = client.get("/financials", {})
        assert result.ok is False
        assert result.quarantine["reason"] == "network_error_retries_exhausted"
        assert "dns blew up" in (result.quarantine["exception"] or "")
        assert len(session.calls) == 5

    def test_quarantine_body_is_truncated(self, fake_client):
        huge = "x" * 100_000
        client, session = fake_client(
            [FakeResponse(400, huge, {"Content-Type": "text/html"})]
        )
        result = client.get("/financials", {})
        assert len(result.quarantine["body_excerpt"]) == common.QUARANTINE_BODY_LIMIT


class TestPaginate:
    """Contract §4: termination rules."""

    def test_terminates_on_meta_total(self, fake_client, sleep_log):
        client, session = fake_client(
            [ok(0, 3, 7), ok(3, 3, 7), ok(6, 1, 7)]
        )
        results = list(paginate(client, "/financials", {}, 3))
        assert all(r.ok for r in results)
        assert [c[1]["offset"] for c in session.calls] == [0, 3, 6]
        assert [c[1]["limit"] for c in session.calls] == [3, 3, 3]
        assert len(sleep_log) == 2  # pacing between pages, none after the last

    def test_terminates_on_empty_data(self, fake_client):
        client, session = fake_client([ok(0, 0, 100)])
        results = list(paginate(client, "/financials", {}, 1000))
        assert len(results) == 1
        assert len(session.calls) == 1

    def test_short_page_does_not_stop_walk(self, fake_client):
        # A page with fewer rows than `limit` must NOT terminate pagination.
        client, session = fake_client([ok(0, 2, 5), ok(2, 3, 5)])
        results = list(paginate(client, "/financials", {}, 1000))
        assert len(results) == 2
        assert [c[1]["offset"] for c in session.calls] == [0, 2]

    def test_stops_after_non_ok_result(self, fake_client):
        client, session = fake_client([ok(0, 3, 10), FakeResponse(404, "nope")])
        results = list(paginate(client, "/financials", {}, 3))
        assert len(results) == 2
        assert results[0].ok and not results[1].ok

    def test_offset_advances_by_len_data_not_by_limit(self, fake_client):
        client, session = fake_client([ok(0, 2, 4), ok(2, 2, 4)])
        list(paginate(client, "/financials", {}, 1000))
        assert [c[1]["offset"] for c in session.calls] == [0, 2]


class TestLandingRun:
    """Contract §6/§7: append-only layout, atomic writes, verification."""

    def test_run_dir_layout(self, tmp_path):
        run = LandingRun("fdic_financials", base_volume=str(tmp_path),
                         ingest_date="2026-12-31", run_id="fixed-id")
        assert run.run_dir == (
            tmp_path / "fdic_financials" / "ingest_date=2026-12-31" / "run_id=fixed-id"
        )
        assert run.quarantine_dir == run.run_dir / "_quarantine"
        assert run.page_path(1).name == "part-00001.json"
        assert run.page_path(12345).name == "part-12345.json"

    def test_fresh_run_id_every_run(self, tmp_path):
        run_a = LandingRun("s", base_volume=str(tmp_path))
        run_b = LandingRun("s", base_volume=str(tmp_path))
        assert run_a.run_id != run_b.run_id

    def test_write_page_atomic_and_verifiable(self, tmp_path):
        run = LandingRun("fdic_financials", base_volume=str(tmp_path),
                         ingest_date="2026-12-31", run_id="fixed-id")
        path = run.write_page(1, {"data": [1, 2, 3], "meta": {"total": 3}})
        assert path.is_file()
        assert run.verify_page(1) is True
        # No torn files left behind: the .tmp sibling is gone after rename.
        assert list(path.parent.glob("*.tmp")) == []

    def test_verify_page_rejects_missing_empty_and_corrupt(self, tmp_path):
        run = LandingRun("fdic_financials", base_volume=str(tmp_path),
                         ingest_date="2026-12-31", run_id="fixed-id")
        assert run.verify_page(1) is False  # missing
        path = run.page_path(1)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("", encoding="utf-8")
        assert run.verify_page(1) is False  # empty
        path.write_text("{not json", encoding="utf-8")
        assert run.verify_page(1) is False  # corrupt

    def test_two_runs_same_day_never_overwrite(self, tmp_path):
        # Contract §10 idempotency: two runs same day -> two distinct paths,
        # both valid, prior raw data intact.
        run_a = LandingRun("fdic_financials", base_volume=str(tmp_path),
                           ingest_date="2026-12-31", run_id="run-a")
        run_b = LandingRun("fdic_financials", base_volume=str(tmp_path),
                           ingest_date="2026-12-31", run_id="run-b")
        a1 = run_a.write_page(1, {"data": ["a"], "meta": {"total": 1}})
        b1 = run_b.write_page(1, {"data": ["b"], "meta": {"total": 1}})
        assert a1 != b1
        assert run_a.verify_page(1) and run_b.verify_page(1)
        assert json.loads(a1.read_text())["data"] == ["a"]  # untouched by run B

    def test_ingestion_code_never_touches_spark(self):
        # Plain-Python rule from the ingestion package docstring.
        sources = Path(common.__file__).read_text(encoding="utf-8")
        assert "import pyspark" not in sources
        assert "import databricks" not in sources
