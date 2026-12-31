"""Landing validation gate tests: the latest run per source must be clean."""

from __future__ import annotations

import json
from pathlib import Path

from banksentinel_etl.ingestion import fdic_financials as fdic
from banksentinel_etl.ingestion import landing_validation as lv
from banksentinel_etl.ingestion.common import LandingRun

from conftest import ok


class FakeClientFactory:
    """Builds (client, session) pairs over the shared FakeSession."""

    def __init__(self, items):
        from conftest import FakeSession
        from banksentinel_etl.ingestion.common import ApiClient

        self.session = FakeSession(items)
        self.client = ApiClient(
            "https://fake.test", session=self.session, inter_page_delay_seconds=0.0
        )


def land_run(landing_volume, items, run_id):
    factory = FakeClientFactory(items)
    run = LandingRun(
        "fdic_financials", base_volume=landing_volume,
        ingest_date="2026-12-31", run_id=run_id,
    )
    summary = fdic.run_ingestion(client=factory.client, run=run)
    return summary, Path(summary["run_dir"])


class TestValidateRun:
    def test_valid_success_run_has_no_problems(self, landing_volume):
        _, run_dir = land_run(landing_volume, [ok(0, 3, 7), ok(3, 3, 7), ok(6, 1, 7)], "r1")
        assert lv.validate_run(run_dir) == []

    def test_missing_manifest(self, tmp_path):
        problems = lv.validate_run(tmp_path)
        assert len(problems) == 1
        assert "manifest" in problems[0]

    def test_corrupt_manifest(self, tmp_path):
        tmp_path.mkdir(parents=True, exist_ok=True)
        (tmp_path / "manifest.json").write_text("{broken", encoding="utf-8")
        problems = lv.validate_run(tmp_path)
        assert any("unparseable" in p for p in problems)

    def test_non_success_status_flagged(self, landing_volume):
        from conftest import FakeResponse
        _, run_dir = land_run(
            landing_volume, [FakeResponse(400, "bad")], "r1"
        )
        problems = lv.validate_run(run_dir)
        assert any("status is 'failed'" in p for p in problems)

    def test_corrupted_page_file_flagged(self, landing_volume):
        _, run_dir = land_run(landing_volume, [ok(0, 2, 2)], "r1")
        page = json.loads((run_dir / "manifest.json").read_text())["files"][0]
        Path(page).write_text("{corrupted", encoding="utf-8")
        problems = lv.validate_run(run_dir)
        assert any("does not parse" in p for p in problems)

    def test_missing_page_file_flagged(self, landing_volume):
        _, run_dir = land_run(landing_volume, [ok(0, 2, 2)], "r1")
        page = json.loads((run_dir / "manifest.json").read_text())["files"][0]
        Path(page).unlink()
        problems = lv.validate_run(run_dir)
        assert any("listed file missing" in p for p in problems)

    def test_stray_page_files_flagged(self, landing_volume):
        _, run_dir = land_run(landing_volume, [ok(0, 2, 2)], "r1")
        (run_dir / "part-00002.json").write_text("[]", encoding="utf-8")
        problems = lv.validate_run(run_dir)
        assert any("part-*.json files on disk" in p for p in problems)

    def test_zero_record_success_flagged(self, landing_volume):
        _, run_dir = land_run(landing_volume, [ok(0, 0, 0)], "r1")
        problems = lv.validate_run(run_dir)
        assert any("zero records" in p for p in problems)


class TestValidateSources:
    def test_all_ok_when_latest_runs_valid(self, landing_volume):
        land_run(landing_volume, [ok(0, 3, 3)], "r1")
        all_ok, lines = lv.validate_sources(landing_volume)
        assert all_ok is True
        assert any("fdic_financials" in line and ": OK" in line for line in lines)

    def test_latest_run_selected_not_older_good_one(self, landing_volume):
        # Older run is clean; the NEWEST run is broken -> the gate must fail.
        land_run(landing_volume, [ok(0, 3, 3)], "aaa")
        from conftest import FakeResponse
        land_run(landing_volume, [FakeResponse(500, "x")] * 5, "zzz")
        all_ok, lines = lv.validate_sources(landing_volume)
        assert all_ok is False
        assert any("FAIL" in line for line in lines)

    def test_empty_source_dir_skipped(self, landing_volume):
        (Path(landing_volume) / "no_runs_yet").mkdir(parents=True)
        all_ok, lines = lv.validate_sources(landing_volume)
        assert all_ok is True
        assert any("no runs yet" in line for line in lines)

    def test_missing_volume_fails(self, tmp_path):
        all_ok, lines = lv.validate_sources(str(tmp_path / "does_not_exist"))
        assert all_ok is False
        assert any("not found" in line for line in lines)

    def test_main_exits_nonzero_when_gate_fails(self, landing_volume, monkeypatch, capsys):
        from conftest import FakeResponse
        land_run(landing_volume, [FakeResponse(400, "bad")], "r1")
        monkeypatch.setenv("BANKSCOPE_LANDING_VOLUME", landing_volume)
        with __import__("pytest").raises(SystemExit) as excinfo:
            lv.main()
        assert excinfo.value.code == 1
        assert "FAIL" in capsys.readouterr().out

    def test_main_exits_clean_when_gate_passes(self, landing_volume, monkeypatch, capsys):
        land_run(landing_volume, [ok(0, 3, 3)], "r1")
        monkeypatch.setenv("BANKSCOPE_LANDING_VOLUME", landing_volume)
        lv.main()  # must not raise
        assert ": OK" in capsys.readouterr().out
