"""Landing-zone validation gate (guide task: landing_validation).

Runs AFTER ingestion in the same job. For every source present in the landing
volume, it validates the LATEST run:

- manifest.json exists, parses, and carries the full contract-section-7 keys
- the latest run's status is success (a failed/partial latest run fails the gate)
- every file listed in the manifest exists, is non-empty, and parses as JSON
- the number of part-*.json files on disk matches the manifest's page_count
- a success run that landed zero records is flagged (empty window or silent API)

Anything found wrong => exit code 1, so the job task fails loudly and nothing
downstream (bronze) reads a bad landing run.

Entry point: main() -- plain Python, no Spark.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from .common import LANDING_VOLUME

# Contract section 7 schema, enforced on every landed manifest.
MANIFEST_KEYS = (
    "source",
    "run_id",
    "ingest_date",
    "started_at",
    "finished_at",
    "requested_window",
    "page_count",
    "record_count",
    "status",
    "files",
    "quarantined_count",
    "quarantined",
)


def load_manifest(run_dir: Path) -> dict | None:
    """Parse manifest.json; return None when it is missing or unparseable."""
    manifest_path = run_dir / "manifest.json"
    try:
        return json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def validate_run(run_dir: Path) -> list[str]:
    """Return every problem found in one landed run; empty list = valid."""
    problems: list[str] = []

    manifest = load_manifest(run_dir)
    if manifest is None:
        return [f"manifest.json missing or unparseable in {run_dir}"]

    missing_keys = [key for key in MANIFEST_KEYS if key not in manifest]
    if missing_keys:
        problems.append(f"manifest missing keys: {', '.join(missing_keys)}")
        return problems

    status = manifest["status"]
    if status != "success":
        problems.append(f"latest run status is '{status}', expected 'success'")

    files = manifest["files"]
    if len(files) != manifest["page_count"]:
        problems.append(
            f"page_count {manifest['page_count']} does not match {len(files)} listed files"
        )

    for file_name in files:
        path = Path(file_name)
        if not path.is_file():
            problems.append(f"listed file missing: {file_name}")
            continue
        if path.stat().st_size == 0:
            problems.append(f"listed file is empty: {file_name}")
            continue
        try:
            json.loads(path.read_text(encoding="utf-8"))
        except ValueError:
            problems.append(f"listed file does not parse as JSON: {file_name}")

    # Recursive: fred_macro lands pages under series=<ID>/ subdirectories;
    # fdic_financials pages sit at the run root — both are matched.
    on_disk = sorted(run_dir.glob("**/part-*.json"))
    if len(on_disk) != manifest["page_count"]:
        problems.append(
            f"{len(on_disk)} part-*.json files on disk but manifest page_count is "
            f"{manifest['page_count']}"
        )

    if status == "success" and manifest["record_count"] == 0:
        problems.append(
            "success run landed zero records — window empty or API silent"
        )

    return problems


def latest_run(source_dir: Path) -> Path | None:
    """Latest run under a source dir: max ingest_date, then max finished_at."""
    runs = sorted(source_dir.glob("ingest_date=*/run_id=*"))
    if not runs:
        return None
    by_date: dict[str, list[Path]] = {}
    for run in runs:
        by_date.setdefault(run.parent.name, []).append(run)
    newest_date = max(by_date)

    def finished_at(run: Path) -> str:
        manifest = load_manifest(run)
        return manifest.get("finished_at", "") if manifest else ""

    return max(by_date[newest_date], key=finished_at)


def validate_sources(base_volume: str = LANDING_VOLUME) -> tuple[bool, list[str]]:
    """Validate the latest run of every source present in the landing volume.

    Returns (all_ok, report_lines). Sources with no runs yet are skipped.
    """
    base = Path(base_volume)
    lines: list[str] = []
    all_ok = True

    if not base.is_dir():
        return False, [f"landing volume not found: {base}"]

    source_dirs = sorted(
        path for path in base.iterdir() if path.is_dir() and not path.name.startswith("_")
    )
    for source_dir in source_dirs:
        run_dir = latest_run(source_dir)
        if run_dir is None:
            lines.append(f"{source_dir.name}: no runs yet — skipped")
            continue
        problems = validate_run(run_dir)
        run_label = f"{source_dir.name} {run_dir.parent.name}/{run_dir.name}"
        if problems:
            all_ok = False
            lines.append(f"{run_label}: FAIL")
            lines.extend(f"  - {problem}" for problem in problems)
        else:
            manifest = load_manifest(run_dir) or {}
            lines.append(
                f"{run_label}: OK "
                f"({manifest.get('page_count')} pages, "
                f"{manifest.get('record_count')} records)"
            )

    if not lines:
        lines.append("no source directories found in the landing volume")
    return all_ok, lines


def main() -> None:
    """Job-task entry point. Non-zero exit fails the landing_validation task."""
    volume = os.environ.get("BANKSCOPE_LANDING_VOLUME", LANDING_VOLUME)
    all_ok, lines = validate_sources(volume)
    print("\n".join(lines))
    if not all_ok:
        sys.exit(1)


if __name__ == "__main__":
    main()
