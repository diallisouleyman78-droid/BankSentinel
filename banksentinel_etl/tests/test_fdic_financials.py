"""FDIC financials module tests — contract §2–§7 and §10 obligations.

run_ingestion() is exercised end-to-end against a FakeSession landing into a
tmp_path volume: success, partial, failed, and corrupted-write paths.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pytest

from banksentinel_etl.ingestion import fdic_financials as fdic
from banksentinel_etl.ingestion.common import LandingRun

from conftest import FakeResponse, ok


class TestFieldList:
    """Contract §3: pinned, verified, narrow field list."""

    def test_under_250_variables(self):
        # Above 250 the API would drop the page ceiling to 500 — never allowed.
        assert len(fdic.FIELDS) < 250

    def test_no_duplicates(self):
        assert len(fdic.FIELDS) == len(set(fdic.FIELDS))

    def test_only_live_verified_fields(self):
        # Names the live API silently drops (probed 2026-12-31) must never appear.
        known_absent = {"PRO", "PROLLS", "NCLNLSB", "NCLNLSGR", "NPER", "NOINT"}
        assert known_absent.isdisjoint(set(fdic.FIELDS))

    def test_key_fields_present(self):
        for required in ("ID", "CERT", "REPDTE", "ASSET", "DEP", "EQ", "NETINC", "STALP"):
            assert required in fdic.FIELDS


class TestWindow:
    """Contract §2/§5: REPDTE yyyymmdd range over completed quarters."""

    def test_eight_quarter_ends_from_2026_12_31(self):
        ends = fdic.recent_quarter_ends(8, today=date(2026, 12, 31))
        assert ends == [
            "20250331", "20250630", "20250930", "20251231",
            "20260331", "20260630", "20260930", "20261231",
        ]

    def test_future_quarter_excluded(self):
        # On Jan 15, 2026 the last completed quarter-end is 2025-12-31.
        ends = fdic.recent_quarter_ends(4, today=date(2026, 1, 15))
        assert ends[-1] == "20251231"
        assert "20260331" not in ends

    def test_build_filters_compact_format(self):
        # The dashed yyyy-mm-dd form is silently misinterpreted by the API.
        filters = fdic.build_filters(["20250331", "20260930"])
        assert filters == "REPDTE:[20250331 TO 20260930]"


class TestRunIngestion:
    """Contract §4–§7: full walks against a fake transport."""

    def run_in_tmp(self, fake_client, landing_volume, items, **kwargs):
        client, session = fake_client(items)
        run = LandingRun("fdic_financials", base_volume=landing_volume)
        summary = fdic.run_ingestion(client=client, run=run, **kwargs)
        return summary, run, session

    def test_success_walk_lands_every_page_and_manifest(
        self, fake_client, landing_volume
    ):
        summary, run, session = self.run_in_tmp(
            fake_client, landing_volume, [ok(0, 3, 7), ok(3, 3, 7), ok(6, 1, 7)]
        )
        assert summary["status"] == "success"
        assert summary["page_count"] == 3
        assert summary["record_count"] == 7
        assert summary["quarantined_count"] == 0

        run_dir = Path(summary["run_dir"])
        assert sorted(p.name for p in run_dir.iterdir()) == [
            "manifest.json", "part-00001.json", "part-00002.json", "part-00003.json"
        ]
        landed = json.loads((run_dir / "manifest.json").read_text())
        assert landed["status"] == "success"
        assert landed["record_count"] == 7
        assert landed["page_count"] == 3
        # Every listed file exists and parses (gate verified before manifest).
        for f in landed["files"]:
            assert json.loads(Path(f).read_text())

    def test_requests_pinned_fields_and_format(self, fake_client, landing_volume):
        _, run, session = self.run_in_tmp(
            fake_client, landing_volume, [ok(0, 3, 3)]
        )
        params = session.calls[0][1]
        assert params["fields"] == ",".join(fdic.FIELDS)
        assert params["format"] == "json"
        assert params["filters"].startswith("REPDTE:[")

    def test_partial_when_walk_breaks_midway(self, fake_client, landing_volume):
        summary, run, session = self.run_in_tmp(
            fake_client, landing_volume, [ok(0, 3, 10), FakeResponse(404, "nope")]
        )
        assert summary["status"] == "partial"
        assert summary["page_count"] == 1
        assert summary["record_count"] == 3
        assert summary["quarantined_count"] == 1
        quarantine_files = list((Path(summary["run_dir"]) / "_quarantine").glob("*.json"))
        assert len(quarantine_files) == 1
        record = json.loads(quarantine_files[0].read_text())
        assert record["reason"] == "non_retryable_status_404"
        assert record["status_code"] == 404

    def test_failed_when_first_page_is_400(self, fake_client, landing_volume):
        summary, run, session = self.run_in_tmp(
            fake_client, landing_volume, [FakeResponse(400, "<html>bad</html>")]
        )
        assert summary["status"] == "failed"
        assert summary["page_count"] == 0
        assert summary["record_count"] == 0
        assert summary["quarantined_count"] == 1
        # A failed run still ends WITH a manifest — it never goes silent.
        landed = json.loads((Path(summary["run_dir"]) / "manifest.json").read_text())
        assert landed["status"] == "failed"
        assert landed["files"] == []

    def test_failed_when_a_page_writes_corrupt(
        self, fake_client, landing_volume, monkeypatch
    ):
        # Contract §10: simulate a write failure -> verification catches it,
        # the manifest is written with status=failed, never success.
        client, session = fake_client([ok(0, 3, 6), ok(3, 3, 6)])
        run = LandingRun("fdic_financials", base_volume=landing_volume)

        real_write_page = run.write_page

        def corrupting_write_page(n, envelope):
            path = real_write_page(n, envelope)
            if n == 2:
                path.write_text("{corrupted", encoding="utf-8")
            return path

        monkeypatch.setattr(run, "write_page", corrupting_write_page)

        summary = fdic.run_ingestion(client=client, run=run)
        assert summary["status"] == "failed"
        landed = json.loads((Path(summary["run_dir"]) / "manifest.json").read_text())
        assert landed["status"] == "failed"
        assert landed["page_count"] == 2  # files are listed, but status is honest

    def test_zero_record_window_lands_but_is_marked_success(
        self, fake_client, landing_volume
    ):
        # Quarter with no filings yet: 1 empty page, honest success, 0 records.
        # (landing_validation is the component that flags zero-record successes.)
        summary, run, session = self.run_in_tmp(
            fake_client, landing_volume, [ok(0, 0, 0)]
        )
        assert summary["status"] == "success"
        assert summary["record_count"] == 0
        assert summary["page_count"] == 1

    def test_summary_reports_requested_window(self, fake_client, landing_volume):
        summary, run, session = self.run_in_tmp(
            fake_client, landing_volume, [ok(0, 1, 1)], window_quarters=2
        )
        assert summary["requested_window"]["filters"].startswith("REPDTE:[")
        assert len(summary["requested_window"]["quarter_ends"]) == 2


class TestMain:
    def test_main_prints_manifest_json(self, capsys, monkeypatch, fake_client, landing_volume):
        client, session = fake_client([ok(0, 2, 2)])
        real_run_ingestion = fdic.run_ingestion

        def fake_run_ingestion(**kwargs):
            # Ignore main()'s api_key/landing args; run against the fake transport
            # and the throwaway landing volume instead.
            return real_run_ingestion(
                client=client, run=LandingRun("fdic_financials", base_volume=landing_volume)
            )

        monkeypatch.setattr(fdic, "run_ingestion", fake_run_ingestion)
        fdic.main()
        printed = json.loads(capsys.readouterr().out)
        assert printed["source"] == "fdic_financials"
        assert printed["status"] == "success"
