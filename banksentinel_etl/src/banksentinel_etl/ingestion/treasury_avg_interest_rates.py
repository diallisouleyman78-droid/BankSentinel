"""Treasury Average Interest Rates ingestion (source: treasury_avg_interest_rates).

Implements docs/source-contracts/treasury_avg_interest_rates.md — the
authoritative spec. Plain Python only (requests + stdlib): this module
NEVER runs inside the Spark Declarative Pipeline.

Shape of a run: one full-history page-number walk (~5,000 monthly rows,
single endpoint), flat part-XXXXX.json files at the run root, then a
manifest written only after every page is verified.
"""

from __future__ import annotations

import json
import os
from typing import Optional

from .common import (
    ApiClient,
    LANDING_VOLUME,
    LandingRun,
    TREASURY_ENVELOPE,
    paginate_numbered,
    utc_now_iso,
)

SOURCE = "treasury_avg_interest_rates"
BASE_URL = "https://api.fiscaldata.treasury.gov/services/api/fiscal_service"
ENDPOINT = "/v2/accounting/od/avg_interest_rates"

# Contract section 2: the whole dataset (5,057 rows at probe time) fits a
# single page, but the walk stays general (contract section 4).
PAGE_SIZE = 10000

REQUESTED_WINDOW = {"history": "full", "endpoint": ENDPOINT}


def make_client(
    base_url: str = BASE_URL,
    session=None,
) -> ApiClient:
    """Client configured for Fiscal Data v2: format=json sent explicitly and
    the {data, meta.total-count} envelope rule (contract sections 1, 9).

    The API is open — no api_key is ever sent (contract section 1).
    """
    return ApiClient(
        base_url,
        session=session,
        envelope_rule=TREASURY_ENVELOPE,
        format_param="format",
        inter_page_delay_seconds=1.0,
    )


def run_ingestion(
    *,
    base_url: str = BASE_URL,
    page_size: int = PAGE_SIZE,
    landing_volume: str = LANDING_VOLUME,
    client: Optional[ApiClient] = None,
    run: Optional[LandingRun] = None,
) -> dict:
    """One full-history treasury_avg_interest_rates landing run. Returns the
    manifest dict.

    Injectables (`client`, `run`) exist for unit tests — no real network,
    no real volume, ever (contract section 10).
    """
    started_at = utc_now_iso()
    run = run or LandingRun(SOURCE, base_volume=landing_volume)
    client = client or make_client(base_url)

    files: list[str] = []
    quarantined: list[str] = []
    record_count = 0
    landed_pages = 0
    walk_completed = False

    for result in paginate_numbered(client, ENDPOINT, {}, page_size):
        if not result.ok:
            # A failed page is never landed; quarantine and stop the walk.
            name = f"page-{landed_pages + 1:05d}"
            run.write_quarantine(name, result.quarantine)
            quarantined.append(str(run.quarantine_dir / f"{name}.json"))
            break
        run.write_page(landed_pages + 1, result.envelope)
        files.append(str(run.page_path(landed_pages + 1)))
        record_count += len(result.data)
        landed_pages += 1
    else:
        walk_completed = True

    # Verify every page BEFORE any manifest exists (contract section 7).
    verified = all(run.verify_page(n) for n in range(1, landed_pages + 1))

    # Contract section 7 status rules.
    if landed_pages == 0 or not verified:
        status = "failed"
    elif walk_completed and not quarantined:
        status = "success"
    else:
        status = "partial"

    manifest_path = run.write_manifest(
        status=status,
        started_at=started_at,
        requested_window=dict(REQUESTED_WINDOW),
        files=files,
        record_count=record_count,
        quarantined=quarantined,
    )
    return json.loads(manifest_path.read_text(encoding="utf-8"))


def main() -> None:
    """Job-task entry point (project.scripts: treasury_avg_interest_rates).

    No API key: the Fiscal Data API is open (contract section 1).
    """
    base_url = os.environ.get("BANKSCOPE_TREASURY_BASE_URL", BASE_URL)
    landing_volume = os.environ.get("BANKSCOPE_LANDING_VOLUME", LANDING_VOLUME)
    manifest = run_ingestion(base_url=base_url, landing_volume=landing_volume)
    print(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
