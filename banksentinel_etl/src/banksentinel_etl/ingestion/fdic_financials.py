"""FDIC financials ingestion: GET /financials, JSON output.

Implements docs/source-contracts/fdic_financials.md exactly:
- explicit narrow field list (never all fields; stays far below the 250-field
  wide-query penalty threshold, so the 10,000-record page ceiling applies)
- rolling window of recent COMPLETED reporting quarters on REPDTE (yyyymmdd
  format) so revised filings are picked up; raw data is never updated in place
- limit/offset pagination, termination on meta.total / empty data
- one landed part-XXXXX.json per page, fresh run_id per run
- quarantine of anything that fails the validation gate; manifest only after
  every page file is verified on disk

Field names verified against the live API on 2026-12-31. Raw pages keep the
FDIC envelope exactly as returned: each record is {"data": {...fields...},
"score": ...}; unwrapping happens downstream in bronze, never at ingest time.

Entry point: run_ingestion() -- plain Python, no Spark, no SDP.
"""

from __future__ import annotations

import json
import os
from datetime import date
from typing import Optional

from .common import (
    ApiClient,
    LANDING_VOLUME,
    LandingRun,
    paginate,
    utc_now_iso,
)

SOURCE = "fdic_financials"
BASE_URL = "https://banks.data.fdic.gov/api"
ENDPOINT = "/financials"

# Contract section 3 -- pinned field list (verified live 2026-12-31).
# Identifiers + period + metric inputs for the health and risk metrics.
# NOTE: provisions (PRO / PROLLS) are NOT exposed by /financials; the closest
# credit-quality inputs available are NCLNLS / NCLNLSR / LNATRESR / NPERFV.
FIELDS = [
    # identifiers
    "ID",        # composite '<cert>_<repdte>' record key
    "CERT",      # FDIC certificate number (institution identifier)
    "NAMEFULL",  # institution legal name
    "CITY",
    "STALP",     # state abbreviation
    "ACTIVE",    # 1 = active institution
    # reporting period (yyyymmdd, e.g. 20260331)
    "REPDTE",
    # core metrics ($ thousands)
    "ASSET",     # total assets
    "DEP",       # total deposits
    "EQ",        # total equity capital
    "LNLSNET",   # net loans and leases
    "LNLSGR",    # gross loans and leases
    "NETINC",    # net income
    "NCLNLS",    # noncurrent loans and leases ($)
    # ratios (%), requested as precomputed convenience inputs
    "NCLNLSR",   # noncurrent loans & leases / total loans & leases
    "LNATRESR",  # loan loss allowance / total loans & leases
    "NPERFV",    # nonperforming assets / total assets
    "ROA",
    "ROE",
]

# Contract sections 2, 4, 5 -- pinned values
DEFAULT_PAGE_LIMIT = 1000  # conservative; ceiling is 10,000 with our field count
WINDOW_QUARTERS = 8  # rolling window of recent completed quarters, re-fetched each run


def recent_quarter_ends(n: int, today: Optional[date] = None) -> list[str]:
    """The last n COMPLETED call-report quarter-end dates as yyyymmdd strings.

    Reporting dates land on Mar 31 / Jun 30 / Sep 30 / Dec 31. A quarter whose
    end date is still in the future is never included.
    """
    today = today or date.today()
    ends = [
        date(y, m, d)
        for y in range(today.year - 5, today.year + 1)
        for (m, d) in ((3, 31), (6, 30), (9, 30), (12, 31))
    ]
    completed = [d for d in ends if d <= today]
    return [d.strftime("%Y%m%d") for d in completed[-n:]]


def build_filters(quarter_ends: list[str]) -> str:
    """Elasticsearch query-string range over REPDTE (inclusive, yyyymmdd)."""
    return f"REPDTE:[{quarter_ends[0]} TO {quarter_ends[-1]}]"


def run_ingestion(
    *,
    api_key: Optional[str] = None,
    base_url: str = BASE_URL,
    window_quarters: int = WINDOW_QUARTERS,
    page_limit: int = DEFAULT_PAGE_LIMIT,
    landing_volume: str = LANDING_VOLUME,
    client: Optional[ApiClient] = None,
    run: Optional[LandingRun] = None,
) -> dict:
    """Fetch every page of the rolling window, land it, and write the manifest.

    Returns the manifest dict (also landed as manifest.json in the run dir).
    Invalid responses are quarantined and the run is marked failed/partial --
    never a silent partial ingest.

    `client` and `run` are injectable for tests (fake session / temp volume).
    """
    started_at = utc_now_iso()
    run = run if run is not None else LandingRun(SOURCE, base_volume=landing_volume)
    client = client if client is not None else ApiClient(base_url, api_key=api_key)

    quarter_ends = recent_quarter_ends(window_quarters)
    filters = build_filters(quarter_ends)
    params = {
        "fields": ",".join(FIELDS),
        "filters": filters,
    }

    files: list[str] = []
    quarantined: list[str] = []
    record_count = 0

    for result in paginate(client, ENDPOINT, params, page_limit):
        if not result.ok:
            # Land everything needed to debug, then stop the walk.
            name = f"page-{len(files) + 1:05d}"
            quarantined.append(str(run.write_quarantine(name, result.quarantine or {})))
            break
        record_count += len(result.data)
        files.append(str(run.write_page(len(files) + 1, result.envelope)))

    # Contract section 7: verify every page file on disk before any manifest.
    all_pages_verified = all(run.verify_page(p) for p in range(1, len(files) + 1))
    if not all_pages_verified:
        status = "failed"
    elif quarantined:
        status = "partial" if files else "failed"
    else:
        status = "success"

    run.write_manifest(
        status=status,
        started_at=started_at,
        requested_window={
            "filters": filters,
            "quarter_ends": quarter_ends,
            "window_quarters": window_quarters,
        },
        files=files,
        record_count=record_count,
        quarantined=quarantined,
    )

    return {
        "source": SOURCE,
        "run_id": run.run_id,
        "run_dir": str(run.run_dir),
        "status": status,
        "page_count": len(files),
        "record_count": record_count,
        "quarantined_count": len(quarantined),
        "requested_window": {
            "filters": filters,
            "quarter_ends": quarter_ends,
        },
    }


def main() -> None:
    """Job-task entry point. Optional API key comes from config, never code."""
    api_key = os.environ.get("BANKSCOPE_FDIC_API_KEY") or None
    summary = run_ingestion(api_key=api_key)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
