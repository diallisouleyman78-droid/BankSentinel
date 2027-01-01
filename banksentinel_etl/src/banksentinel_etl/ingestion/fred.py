"""FRED macro-series ingestion (source: fred_macro).

Implements docs/source-contracts/fred_macro.md — the authoritative spec.
Plain Python only (requests + stdlib): this module NEVER runs inside the
Spark Declarative Pipeline.

Shape of a run: full history for each pinned series (~3,000 observations
total), one page file per response under series=<ID>/, one _metadata.json
per series, then a manifest written only after every page is verified.
"""

from __future__ import annotations

import json
import os
from typing import Optional, Sequence

from .common import (
    ApiClient,
    FRED_ENVELOPE,
    FRED_META_ENVELOPE,
    LANDING_VOLUME,
    LandingRun,
    paginate,
    utc_now_iso,
)

SOURCE = "fred_macro"
BASE_URL = "https://api.stlouisfed.org/fred"
OBSERVATIONS_ENDPOINT = "/series/observations"
METADATA_ENDPOINT = "/series"

# Contract section 3: pinned series, verified live 2027-01-01. Discovery
# endpoints (search, categories, releases, tags) are never called.
SERIES = ("GDPC1", "UNRATE", "CPIAUCSL", "FEDFUNDS")

# API ceiling is 1,000 observations per page. Every pinned series fits in a
# single page, but the walk stays general (contract section 4).
PAGE_LIMIT = 1000


def make_client(
    api_key: str,
    base_url: str = BASE_URL,
    session=None,
) -> ApiClient:
    """Client configured for FRED: file_type=json (XML is the default!)
    and the {observations, count} envelope rule (contract sections 1, 9)."""
    return ApiClient(
        base_url,
        api_key=api_key,
        session=session,
        envelope_rule=FRED_ENVELOPE,
        format_param="file_type",
        inter_page_delay_seconds=1.0,
    )


def run_ingestion(
    *,
    api_key: str,
    base_url: str = BASE_URL,
    series: Sequence[str] = SERIES,
    page_limit: int = PAGE_LIMIT,
    landing_volume: str = LANDING_VOLUME,
    client: Optional[ApiClient] = None,
    run: Optional[LandingRun] = None,
) -> dict:
    """One full-history fred_macro landing run. Returns the manifest dict.

    Injectables (`client`, `run`) exist for unit tests — no real network,
    no real volume, ever (contract section 10).
    """
    started_at = utc_now_iso()
    run = run or LandingRun(SOURCE, base_volume=landing_volume)
    client = client or make_client(api_key, base_url)

    # GET /series responds {"seriess": [...]} with no count field — it needs
    # its own envelope rule, sharing the injected session (tests queue one
    # FakeSession for both clients).
    meta_client = ApiClient(
        client.base_url,
        api_key=client.api_key,
        session=client.session,
        envelope_rule=FRED_META_ENVELOPE,
        format_param=client.format_param,
        inter_page_delay_seconds=client.inter_page_delay_seconds,
    )

    files: list[str] = []
    quarantined: list[str] = []
    record_count = 0
    landed_pages = 0
    series_completed = 0
    metadata_ok = True
    verified = True

    for series_id in series:
        sub = f"series={series_id}"
        page_no = 0
        series_records = 0
        series_failed = False

        for result in paginate(client, OBSERVATIONS_ENDPOINT, {"series_id": series_id}, page_limit):
            page_no += 1
            if not result.ok:
                # A failed page is never landed; quarantine and stop the walk.
                name = f"{series_id}_page-{page_no:05d}"
                run.write_quarantine(name, result.quarantine)
                quarantined.append(str(run.quarantine_dir / f"{name}.json"))
                series_failed = True
                break
            run.write_page(page_no, result.envelope, sub=sub)
            files.append(str(run.page_path(page_no, sub=sub)))
            series_records += len(result.data)
            landed_pages += 1

        if not series_failed:
            # Verify every page of this series BEFORE any manifest exists.
            if not all(run.verify_page(n, sub=sub) for n in range(1, page_no + 1)):
                verified = False
            record_count += series_records
            series_completed += 1

        # Per-series metadata (GET /series). NOT a page: excluded from
        # page_count/files (contract section 6). Failure degrades the run to
        # partial — observations are the data; metadata is enrichment.
        meta = meta_client.get(METADATA_ENDPOINT, {"series_id": series_id})
        if meta.ok:
            run._atomic_write(
                run.run_dir / sub / "_metadata.json",
                json.dumps(meta.envelope, indent=2),
            )
        else:
            name = f"{series_id}_metadata"
            run.write_quarantine(name, meta.quarantine)
            quarantined.append(str(run.quarantine_dir / f"{name}.json"))
            metadata_ok = False

    # Contract section 7 status rules.
    if not verified or landed_pages == 0:
        status = "failed"
    elif series_completed == len(list(series)) and metadata_ok and not quarantined:
        status = "success"
    else:
        status = "partial"

    manifest_path = run.write_manifest(
        status=status,
        started_at=started_at,
        requested_window={"history": "full", "series": list(series)},
        files=files,
        record_count=record_count,
        quarantined=quarantined,
    )
    return json.loads(manifest_path.read_text(encoding="utf-8"))


def main() -> None:
    """Job-task entry point (project.scripts: fred_ingest)."""
    api_key = os.environ.get("BANKSCOPE_FRED_API_KEY")
    if not api_key:
        raise SystemExit(
            "BANKSCOPE_FRED_API_KEY is not set. The job injects it from "
            "{{secrets/banksentinel/fred_api_key}}; never hardcode it."
        )
    base_url = os.environ.get("BANKSCOPE_FRED_BASE_URL", BASE_URL)
    landing_volume = os.environ.get("BANKSCOPE_LANDING_VOLUME", LANDING_VOLUME)
    manifest = run_ingestion(api_key=api_key, base_url=base_url, landing_volume=landing_volume)
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
