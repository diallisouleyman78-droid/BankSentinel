"""Treasury average interest rates module tests — treasury_avg_interest_rates
contract obligations (sections 1-10), exercised against a FakeSession landing
into a tmp_path volume."""

from __future__ import annotations

import json

import pytest

from banksentinel_etl.ingestion import treasury_avg_interest_rates as treasury
from banksentinel_etl.ingestion.common import (
    FRED_ENVELOPE,
    TREASURY_ENVELOPE,
    LandingRun,
)
from banksentinel_etl.ingestion.landing_validation import validate_run

from conftest import FakeResponse, treasury_ok, treasury_record


class TestClientConfig:
    """Contract section 1: format=json explicit, no api_key ever."""

    def test_format_sent_and_no_api_key(self, fake_treasury_client):
        client, session = fake_treasury_client(
            [treasury_ok([treasury_record("2026-11-30", "Marketable", "Treasury Bills", "4.101")])]
        )
        result = client.get(treasury.ENDPOINT, {})
        assert result.ok
        params = session.last_params
        assert params["format"] == "json"
        assert "api_key" not in params
        assert "file_type" not in params

    def test_no_fields_param_on_walk(self, fake_treasury_client):
        # Anti-aggregation rule (contract section 2): fields is NEVER sent.
        pages = [
            treasury_ok([treasury_record("2026-11-30", "Marketable", "Treasury Bills", "4.101")], total_count=2),
            treasury_ok([treasury_record("2026-10-31", "Marketable", "Treasury Bills", "4.088")], total_count=2),
        ]
        client, session = fake_treasury_client(pages)
        results = list(treasury.paginate_numbered(client, treasury.ENDPOINT, {}, 1))
        assert len(results) == 2
        for _, params in session.calls:
            assert "fields" not in params


class TestEnvelopeRule:
    """Contract section 9: the {data, meta.total-count} gate."""

    def test_gate_accepts(self, fake_treasury_client):
        client, _ = fake_treasury_client(
            [treasury_ok([treasury_record("2026-11-30", "Marketable", "Treasury Bills", "4.101")])]
        )
        assert client.get("/x").ok

    def test_missing_meta_quarantined(self, fake_treasury_client):
        body = {"data": []}  # meta absent
        client, _ = fake_treasury_client([FakeResponse(200, body)])
        result = client.get("/x")
        assert not result.ok
        assert result.quarantine["reason"] == "invalid_envelope_shape"

    def test_total_count_not_an_int_quarantined(self, fake_treasury_client):
        body = {"data": [], "meta": {"total-count": "12"}}  # string, not int
        client, _ = fake_treasury_client([FakeResponse(200, body)])
        result = client.get("/x")
        assert not result.ok
        assert result.quarantine["reason"] == "invalid_envelope_shape"

    def test_data_not_a_list_quarantined(self, fake_treasury_client):
        body = {"data": {}, "meta": {"total-count": 3}}
        client, _ = fake_treasury_client([FakeResponse(200, body)])
        result = client.get("/x")
        assert not result.ok
        assert result.quarantine["reason"] == "invalid_envelope_shape"

    def test_treasury_rule_rejects_fred_shape(self):
        # FRED's {observations, count} shape is NOT a Treasury envelope...
        assert not TREASURY_ENVELOPE.shape_ok({"observations": [], "count": 3})
        # ...and the Treasury shape is NOT a FRED envelope (why rules differ).
        assert not FRED_ENVELOPE.shape_ok({"data": [], "meta": {"total-count": 3}})


class TestPaginateNumbered:
    """Contract section 4: page-number walk, total-count termination."""

    def test_page_numbers_increment_and_stop_on_total(self, fake_treasury_client, sleep_log):
        record = treasury_record("2026-11-30", "Marketable", "Treasury Bills", "4.101")
        pages = [
            treasury_ok([record], total_count=3),
            treasury_ok([record], total_count=3),
            treasury_ok([record], total_count=3),
        ]
        client, session = fake_treasury_client(pages)
        results = list(treasury.paginate_numbered(client, treasury.ENDPOINT, {}, 1))

        assert len(results) == 3
        assert all(r.ok for r in results)
        numbers = [session.calls[i][1]["page[number]"] for i in range(3)]
        assert numbers == [1, 2, 3]
        sizes = {session.calls[i][1]["page[size]"] for i in range(3)}
        assert sizes == {1}
        assert len(sleep_log) == 2  # pacing between pages, not after the last

    def test_stops_on_empty_data(self, fake_treasury_client):
        client, _ = fake_treasury_client([treasury_ok([], total_count=5)])
        results = list(treasury.paginate_numbered(client, treasury.ENDPOINT, {}, 10000))
        assert len(results) == 1

    def test_short_page_keeps_walking(self, fake_treasury_client, sleep_log):
        # A page shorter than page[size] with total-count not yet reached
        # keeps walking — short pages are NOT a termination signal.
        record = treasury_record("2026-11-30", "Marketable", "Treasury Bills", "4.101")
        pages = [
            treasury_ok([record], total_count=2),
            treasury_ok([record], total_count=2),
        ]
        client, _ = fake_treasury_client(pages)
        results = list(treasury.paginate_numbered(client, treasury.ENDPOINT, {}, 1000))
        assert len(results) == 2


class TestRunIngestion:
    """Contract sections 4-7: full walks against a fake transport."""

    def run_in_tmp(self, fake_treasury_client, landing_volume, items, **kwargs):
        client, session = fake_treasury_client(items)
        run = LandingRun(treasury.SOURCE, base_volume=landing_volume)
        manifest = treasury.run_ingestion(client=client, run=run, **kwargs)
        return manifest, run, session

    @staticmethod
    def records():
        # Verbatim-string values, the 'null' sentinel, and the TotalMarketable
        # quirk — all land exactly as received (contract section 3).
        return [
            treasury_record("2026-11-30", "Marketable", "Treasury Bills", "4.101"),
            treasury_record("2026-10-31", "Marketable", "TotalMarketable", "3.872"),
            treasury_record("2001-01-31", "Marketable", "Treasury Notes", "null"),
        ]

    def test_success_walk_flat_pages(self, fake_treasury_client, landing_volume):
        manifest, run, session = self.run_in_tmp(
            fake_treasury_client,
            landing_volume,
            [treasury_ok(self.records(), total_count=3)],
        )

        assert manifest["status"] == "success"
        assert manifest["source"] == "treasury_avg_interest_rates"
        assert manifest["page_count"] == 1
        assert manifest["record_count"] == 3
        assert manifest["quarantined_count"] == 0
        assert manifest["requested_window"] == {
            "history": "full",
            "endpoint": "/v2/accounting/od/avg_interest_rates",
        }

        # Flat layout: the page file sits at the run root, no subdirectories.
        page = run.run_dir / "part-00001.json"
        assert page.is_file()
        assert manifest["files"] == [str(page)]

        # Values land verbatim: strings, 'null' sentinel, TotalMarketable quirk.
        landed = json.loads(page.read_text())
        assert landed["data"][0]["avg_interest_rate_amt"] == "4.101"
        assert landed["data"][1]["security_desc"] == "TotalMarketable"
        assert landed["data"][2]["avg_interest_rate_amt"] == "null"

        # The landing validation gate must accept this run as-is.
        assert validate_run(run.run_dir) == []

        # Requests: format pinned, no api_key, no fields — every call.
        for url, params in session.calls:
            assert params["format"] == "json"
            assert "api_key" not in params
            assert "fields" not in params

    def test_multi_page_success(self, fake_treasury_client, landing_volume):
        pages = [
            treasury_ok(self.records(), total_count=6),
            treasury_ok(self.records(), total_count=6),
        ]
        manifest, run, _ = self.run_in_tmp(
            fake_treasury_client, landing_volume, pages, page_size=3
        )

        assert manifest["status"] == "success"
        assert manifest["page_count"] == 2
        assert manifest["record_count"] == 6
        assert (run.run_dir / "part-00001.json").is_file()
        assert (run.run_dir / "part-00002.json").is_file()
        assert validate_run(run.run_dir) == []

    def test_partial_when_second_page_fails(self, fake_treasury_client, landing_volume):
        pages = [
            treasury_ok(self.records(), total_count=6),
            FakeResponse(404, {"error": "not found", "message": "no"}),  # never retried
        ]
        manifest, run, _ = self.run_in_tmp(
            fake_treasury_client, landing_volume, pages, page_size=3
        )

        assert manifest["status"] == "partial"
        assert manifest["page_count"] == 1
        assert manifest["record_count"] == 3
        assert manifest["quarantined_count"] == 1
        quarantine_file = run.run_dir / "_quarantine" / "page-00002.json"
        assert quarantine_file.is_file()
        assert manifest["quarantined"] == [str(quarantine_file)]

    def test_failed_when_nothing_lands(self, fake_treasury_client, landing_volume):
        manifest, run, _ = self.run_in_tmp(
            fake_treasury_client,
            landing_volume,
            [FakeResponse(400, {"error": "bad request", "message": "bad"})],
        )

        assert manifest["status"] == "failed"
        assert manifest["page_count"] == 0
        assert manifest["record_count"] == 0
        # A run never ends without a manifest — even a failed one.
        assert (run.run_dir / "manifest.json").is_file()

    def test_two_runs_never_overwrite(self, fake_treasury_client, landing_volume):
        items = [treasury_ok(self.records(), total_count=3)]
        manifest1, run1, _ = self.run_in_tmp(fake_treasury_client, landing_volume, list(items))
        manifest2, run2, _ = self.run_in_tmp(fake_treasury_client, landing_volume, list(items))

        assert manifest1["run_id"] != manifest2["run_id"]
        assert run1.run_dir != run2.run_dir
        assert validate_run(run1.run_dir) == []
        assert validate_run(run2.run_dir) == []


class TestPinned:
    """Contract section 2: pinned request shape."""

    def test_page_size_pinned(self):
        assert treasury.PAGE_SIZE == 10000

    def test_requested_window(self):
        assert treasury.REQUESTED_WINDOW == {
            "history": "full",
            "endpoint": "/v2/accounting/od/avg_interest_rates",
        }


class TestMain:
    """Entry-point behavior: env var contract (no API key — open API)."""

    def test_main_prints_manifest(
        self, fake_treasury_client, landing_volume, monkeypatch, capsys
    ):
        real_run_ingestion = treasury.run_ingestion
        items = [treasury_ok([treasury_record("2026-11-30", "Marketable", "Treasury Bills", "4.101")])]

        def fake_run_ingestion(*, base_url, **kwargs):
            client, _ = fake_treasury_client(items)
            run = LandingRun(treasury.SOURCE, base_volume=landing_volume)
            return real_run_ingestion(base_url=base_url, client=client, run=run)

        monkeypatch.setattr(treasury, "run_ingestion", fake_run_ingestion)
        monkeypatch.setenv("BANKSCOPE_LANDING_VOLUME", landing_volume)

        treasury.main()
        printed = json.loads(capsys.readouterr().out)
        assert printed["source"] == "treasury_avg_interest_rates"
        assert printed["status"] == "success"
        assert printed["page_count"] == 1
