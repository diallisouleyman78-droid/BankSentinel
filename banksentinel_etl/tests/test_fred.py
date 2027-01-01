"""FRED macro module tests — fred_macro contract obligations (sections
1-10), exercised against a FakeSession landing into a tmp_path volume."""

from __future__ import annotations

import json

import pytest

from banksentinel_etl.ingestion import fred
from banksentinel_etl.ingestion.common import FRED_ENVELOPE, FRED_META_ENVELOPE, LandingRun
from banksentinel_etl.ingestion.landing_validation import validate_run

from conftest import FakeResponse, fred_meta_ok, fred_observation, fred_ok

TWO_SERIES = ("GDPC1", "UNRATE")


class TestClientConfig:
    """Contract section 1: file_type=json (NOT format), api_key always sent."""

    def test_file_type_not_format_and_api_key(self, fake_fred_client):
        client, session = fake_fred_client([fred_ok([fred_observation("2026-01-01", "1.0")])])
        result = client.get("/series/observations", {"series_id": "GDPC1"})
        assert result.ok
        params = session.last_params
        assert params["file_type"] == "json"
        assert "format" not in params
        assert params["api_key"] == "test-key"
        assert params["series_id"] == "GDPC1"


class TestEnvelopeRule:
    """Contract section 9: the {observations, count} gate for FRED."""

    def test_observations_count_gate_accepts(self, fake_fred_client):
        client, _ = fake_fred_client([fred_ok([fred_observation("2026-01-01", "1.0")])])
        assert client.get("/x").ok

    def test_missing_count_quarantined(self, fake_fred_client):
        body = {"observations": []}  # count absent
        client, _ = fake_fred_client([FakeResponse(200, body)])
        result = client.get("/x")
        assert not result.ok
        assert result.quarantine["reason"] == "invalid_envelope_shape"

    def test_count_not_an_int_quarantined(self, fake_fred_client):
        body = {"observations": [], "count": "12"}  # string, not int
        client, _ = fake_fred_client([FakeResponse(200, body)])
        result = client.get("/x")
        assert not result.ok
        assert result.quarantine["reason"] == "invalid_envelope_shape"

    def test_observations_not_a_list_quarantined(self, fake_fred_client):
        body = {"observations": {}, "count": 3}
        client, _ = fake_fred_client([FakeResponse(200, body)])
        result = client.get("/x")
        assert not result.ok
        assert result.quarantine["reason"] == "invalid_envelope_shape"

    def test_metadata_envelope_accepted_by_meta_rule(self):
        # GET /series returns {"seriess": [...]} — valid under FRED_META_ENVELOPE
        assert FRED_META_ENVELOPE.shape_ok({"seriess": [{"id": "GDPC1"}]})
        # ... and rejected under the observations rule (why fred.py uses two rules).
        assert not FRED_ENVELOPE.shape_ok({"seriess": [{"id": "GDPC1"}]})


class TestPaginateCount:
    """Contract section 4: count-driven termination."""

    def test_stops_on_count(self, fake_fred_client, sleep_log):
        pages = [
            fred_ok([fred_observation(f"2026-{i:02d}-01", "1") for i in (1, 2, 3)], count=7),
            fred_ok([fred_observation(f"2026-{i:02d}-01", "1") for i in (4, 5, 6)], count=7),
            fred_ok([fred_observation("2026-07-01", "1")], count=7),
        ]
        client, session = fake_fred_client(pages)
        results = list(fred.paginate(client, fred.OBSERVATIONS_ENDPOINT, {"series_id": "X"}, 3))
        assert len(results) == 3
        assert all(r.ok for r in results)
        offsets = [session.calls[i][1]["offset"] for i in range(3)]
        assert offsets == [0, 3, 6]
        assert len(sleep_log) == 2  # inter-page pacing, not after the last page

    def test_stops_on_empty_observations(self, fake_fred_client):
        client, _ = fake_fred_client([fred_ok([], count=5)])
        results = list(fred.paginate(client, fred.OBSERVATIONS_ENDPOINT, {"series_id": "X"}, 1000))
        assert len(results) == 1

    def test_short_page_does_not_stop_walk(self, fake_fred_client, sleep_log):
        # A page shorter than limit with count not yet reached keeps walking.
        pages = [
            fred_ok([fred_observation("2026-01-01", "1")], count=2),
            fred_ok([fred_observation("2026-02-01", "1")], count=2),
        ]
        client, _ = fake_fred_client(pages)
        results = list(fred.paginate(client, fred.OBSERVATIONS_ENDPOINT, {"series_id": "X"}, 1000))
        assert len(results) == 2


class TestRunIngestion:
    """Contract sections 4-7: full walks against a fake transport."""

    def run_in_tmp(self, fake_fred_client, landing_volume, items, series=TWO_SERIES, **kwargs):
        client, session = fake_fred_client(items)
        run = LandingRun(fred.SOURCE, base_volume=landing_volume)
        manifest = fred.run_ingestion(api_key="test-key", client=client, run=run, series=series, **kwargs)
        return manifest, run, session

    @staticmethod
    def gdpc1_obs():
        return [fred_observation("1947-01-01", "2038.3"), fred_observation("2026-07-01", "24663.36")]

    @staticmethod
    def unrate_obs():
        return [fred_observation("1948-01-01", "3.4"), fred_observation("2026-12-01", ".")]

    def test_success_walk(self, fake_fred_client, landing_volume):
        items = [
            fred_ok(self.gdpc1_obs()), fred_meta_ok("GDPC1"),
            fred_ok(self.unrate_obs()), fred_meta_ok("UNRATE"),
        ]
        manifest, run, session = self.run_in_tmp(fake_fred_client, landing_volume, items)

        assert manifest["status"] == "success"
        assert manifest["source"] == "fred_macro"
        assert manifest["page_count"] == 2
        assert manifest["record_count"] == 4
        assert manifest["quarantined_count"] == 0
        assert manifest["requested_window"] == {"history": "full", "series": list(TWO_SERIES)}

        # Layout: pages live under series=<ID>/, metadata beside them.
        gdpc1_dir = run.run_dir / "series=GDPC1"
        unrate_dir = run.run_dir / "series=UNRATE"
        assert (gdpc1_dir / "part-00001.json").is_file()
        assert (unrate_dir / "part-00001.json").is_file()
        assert (gdpc1_dir / "_metadata.json").is_file()
        assert (unrate_dir / "_metadata.json").is_file()
        # Page numbering restarts per series.
        assert manifest["files"] == [
            str(gdpc1_dir / "part-00001.json"),
            str(unrate_dir / "part-00001.json"),
        ]

        # Values land verbatim: strings, and the '.' missing sentinel — never typed.
        landed = json.loads((gdpc1_dir / "part-00001.json").read_text())
        assert landed["observations"][0]["value"] == "2038.3"
        assert landed["observations"][1]["value"] == "24663.36"
        landed_unrate = json.loads((unrate_dir / "part-00001.json").read_text())
        assert landed_unrate["observations"][1]["value"] == "."

        # The landing validation gate must accept this run as-is.
        assert validate_run(run.run_dir) == []

        # Requests: file_type, api_key, series_id, limit, offset on every call.
        for url, params in session.calls:
            assert params["file_type"] == "json"
            assert params["api_key"] == "test-key"

    def test_partial_when_second_series_fails(self, fake_fred_client, landing_volume):
        items = [
            fred_ok(self.gdpc1_obs()), fred_meta_ok("GDPC1"),
            FakeResponse(404, {"error_message": "unknown series"}),  # UNRATE observations
            fred_meta_ok("UNRATE"),
        ]
        manifest, run, _ = self.run_in_tmp(fake_fred_client, landing_volume, items)

        assert manifest["status"] == "partial"
        assert manifest["page_count"] == 1  # only GDPC1's page
        assert manifest["record_count"] == 2
        assert manifest["quarantined_count"] == 1
        quarantine_file = run.run_dir / "_quarantine" / "UNRATE_page-00001.json"
        assert quarantine_file.is_file()
        assert manifest["quarantined"] == [str(quarantine_file)]

    def test_failed_when_nothing_lands(self, fake_fred_client, landing_volume):
        items = [
            FakeResponse(400, {"error_message": "bad key"}),  # GDPC1 observations
            fred_meta_ok("GDPC1"),
            FakeResponse(400, {"error_message": "bad key"}),  # UNRATE observations
            fred_meta_ok("UNRATE"),
        ]
        manifest, run, _ = self.run_in_tmp(fake_fred_client, landing_volume, items)

        assert manifest["status"] == "failed"
        assert manifest["page_count"] == 0
        assert manifest["record_count"] == 0
        # A run never ends without a manifest — even a failed one.
        assert (run.run_dir / "manifest.json").is_file()

    def test_partial_on_metadata_failure(self, fake_fred_client, landing_volume):
        items = [
            fred_ok(self.gdpc1_obs()), fred_meta_ok("GDPC1"),
            fred_ok(self.unrate_obs()), FakeResponse(404, {"error_message": "gone"}),
        ]
        manifest, run, _ = self.run_in_tmp(fake_fred_client, landing_volume, items)

        # Observations are intact and counted; the run is honestly partial.
        assert manifest["status"] == "partial"
        assert manifest["page_count"] == 2
        assert manifest["record_count"] == 4
        assert (run.run_dir / "series=UNRATE" / "_metadata.json").exists() is False
        assert (run.run_dir / "_quarantine" / "UNRATE_metadata.json").is_file()

    def test_corrupt_write_fails_the_run(self, fake_fred_client, landing_volume, monkeypatch):
        items = [
            fred_ok(self.gdpc1_obs()), fred_meta_ok("GDPC1"),
            fred_ok(self.unrate_obs()), fred_meta_ok("UNRATE"),
        ]
        client, _ = fake_fred_client(items)
        run = LandingRun(fred.SOURCE, base_volume=landing_volume)

        def corrupt_write(n, envelope, sub=""):
            # _atomic_write is a staticmethod: (path, text) — not (self, ...).
            return LandingRun._atomic_write(run.page_path(n, sub), "{not json")

        monkeypatch.setattr(run, "write_page", corrupt_write)
        manifest = fred.run_ingestion(
            api_key="test-key", client=client, run=run, series=TWO_SERIES
        )
        assert manifest["status"] == "failed"

    def test_two_runs_never_overwrite(self, fake_fred_client, landing_volume):
        items = [
            fred_ok(self.gdpc1_obs()), fred_meta_ok("GDPC1"),
            fred_ok(self.unrate_obs()), fred_meta_ok("UNRATE"),
        ]
        manifest1, run1, _ = self.run_in_tmp(fake_fred_client, landing_volume, list(items))
        manifest2, run2, _ = self.run_in_tmp(fake_fred_client, landing_volume, list(items))

        assert manifest1["run_id"] != manifest2["run_id"]
        assert run1.run_dir != run2.run_dir
        assert validate_run(run1.run_dir) == []
        assert validate_run(run2.run_dir) == []


class TestSeriesPinned:
    """Contract section 3: the pinned series set."""

    def test_pinned_series(self):
        assert fred.SERIES == ("GDPC1", "UNRATE", "CPIAUCSL", "FEDFUNDS")

    def test_series_ids_safe_for_query_strings(self):
        # Only [A-Z0-9] — nothing that could smuggle extra query parameters.
        for series_id in fred.SERIES:
            assert series_id.isalnum() and series_id.isupper()

    def test_page_limit_within_api_ceiling(self):
        assert fred.PAGE_LIMIT <= 1000


class TestMain:
    """Entry-point behavior: env var contract."""

    def test_missing_key_exits(self, monkeypatch):
        monkeypatch.delenv("BANKSCOPE_FRED_API_KEY", raising=False)
        with pytest.raises(SystemExit):
            fred.main()

    def test_main_prints_manifest(self, fake_fred_client, landing_volume, monkeypatch, capsys):
        real_run_ingestion = fred.run_ingestion
        items = [
            fred_ok(self_gdpc1 := [fred_observation("2026-07-01", "24663.36")]),
            fred_meta_ok("GDPC1"),
        ]

        def fake_run_ingestion(*, api_key, **kwargs):
            client, _ = fake_fred_client(items)
            run = LandingRun(fred.SOURCE, base_volume=landing_volume)
            return real_run_ingestion(
                api_key=api_key, client=client, run=run, series=("GDPC1",)
            )

        monkeypatch.setattr(fred, "run_ingestion", fake_run_ingestion)
        monkeypatch.setenv("BANKSCOPE_FRED_API_KEY", "test-key")
        monkeypatch.setenv("BANKSCOPE_LANDING_VOLUME", landing_volume)

        fred.main()
        printed = json.loads(capsys.readouterr().out)
        assert printed["source"] == "fred_macro"
        assert printed["status"] == "success"
        assert printed["page_count"] == 1
        assert self_gdpc1[0]["value"] == "24663.36"
