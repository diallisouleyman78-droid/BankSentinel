# Source Contract: Treasury Average Interest Rates (`treasury_avg_interest_rates`)

Status: **Approved** — this document is the authoritative spec for the `treasury_avg_interest_rates` ingestion module and its tests. Code implements this contract; nothing else.

Last updated: 2027-01-01 · Verified against: Fiscal Data API v2 documentation + live probe 2027-01-01 (envelope keys, page-number pagination, string values, coverage 2001-01-31 → 2026-11-30, 5,057 records, field inventory).

---

## 1. Source identity

| Item | Value |
| --- | --- |
| Source name | `treasury_avg_interest_rates` |
| Provider | U.S. Department of the Treasury, Bureau of the Fiscal Service — Fiscal Data API v2 |
| Base URL | `https://api.fiscaldata.treasury.gov/services/api/fiscal_service` |
| Endpoint | `GET /v2/accounting/od/avg_interest_rates` (the data; the only endpoint called) |
| Output format | **JSON** (explicit `format=json` query param on every request — the API default is JSON, but the param is pinned anyway, same rule as FDIC/FRED) |
| Authentication | **None** — the API is open; no account, token, or secret. No `api_key` parameter is ever sent; no secret scope is involved. |

## 2. Request parameters

* `page[size]` — rows per page. The module pins `page[size]=10000`: the entire dataset (5,057 records at probe time) fits a single page, but the walk stays general (§4).
* `page[number]` — 1-based page index for pagination.
* `format` — `json`, always passed explicitly.
* **The `fields` parameter is NEVER used.** Per API documentation, field selection can trigger automatic aggregation of non-unique rows with summed numeric values. Ingestion must land raw rows, never silently aggregated ones.
* **No filters, no `sort`, no window parameters** — this source lands **full history** (§5). Sorting is left at the API default (ascending by record date).

## 3. Dataset shape (pinned by live probe 2027-01-01)

Average interest rates for marketable and non-marketable U.S. Treasury securities, by security type and description. This is the BankSentinel `treasury_yields` planned source, delivered via API instead of CSV.

* Frequency: **monthly** (`record_date` is a month-end date).
* Coverage: 2001-01-31 → present. Probe total: 5,057 records; grows by ~22 rows per month (one per security line).
* ~22 `security_type_desc` × `security_desc` combinations across `Marketable`, `Non-marketable`, and `Interest-bearing Debt` types.

Record fields (11, verified live; the API delivers **every value as a JSON string**, including nulls as the literal `"null"`):

| Field | Meaning | API data type / format |
| --- | --- | --- |
| `record_date` | Month-end record date | DATE / YYYY-MM-DD |
| `security_type_desc` | Marketable / Non-marketable / Interest-bearing Debt | STRING |
| `security_desc` | Security line, e.g. `Treasury Bills`, `Treasury Notes`, `Total Marketable` | STRING |
| `avg_interest_rate_amt` | Average interest rate | PERCENTAGE / 10.2% (e.g. `"4.101"`) |
| `src_line_nbr` | Source line number | INTEGER |
| `record_fiscal_year`, `record_fiscal_quarter` | Fiscal period | YEAR / QUARTER |
| `record_calendar_year`, `record_calendar_quarter`, `record_calendar_month`, `record_calendar_day` | Calendar period | YEAR / QUARTER / MONTH / DAY |

Notes:
* **Values land exactly as received** — string→number typing and `"null"`→NULL conversion belong to Silver, never to ingestion.
* **Known quirk (preserved verbatim; Silver's problem):** one historical row carries `security_desc` `"TotalMarketable"` (no space) alongside the regular `"Total Marketable"` line. Another row set uses `"Treasury Inflation-Indexed Bonds"` vs `"Treasury Inflation-Protected Securities (TIPS)"` for overlapping eras. Silver must treat these as-is, never silently merge them.

## 4. Pagination strategy (page-number walk)

1. Request page with `page[number]=n` (starting at **1**) and `page[size]=10000`.
2. Every valid JSON response carries `data` (array) and `meta.total-count` (int, total rows for the request — no filters, so the full dataset).
3. Advance `n += 1` after each page, accumulating `len(data)` rows landed.
4. **Termination rule:** stop when cumulative rows landed >= `meta.total-count`, **or** when `data` is an empty array — whichever comes first. Never rely on "received fewer rows than page size" as the sole stop condition.
5. One JSON response body = one landed file, numbered `part-00001.json`, `part-00002.json`, ... at the **run root** (flat layout, like `fdic_financials` — no subdirectories; single endpoint, single walk).

## 5. Incremental extraction

* Each run re-fetches **full history** (~5,000 rows, one page at pinned size — cheap by design).
* The API publishes monthly with no revision feed; a full re-land picks up corrections to any period without needing a cursor.
* The requested window is recorded in the manifest (§7) as `{"history": "full", "endpoint": "/v2/accounting/od/avg_interest_rates"}`.

## 6. Landing convention

```
/Volumes/banksentinel_dev/raw/landings/treasury_avg_interest_rates/ingest_date=YYYY-MM-DD/run_id=<uuid>/part-XXXXX.json
/Volumes/banksentinel_dev/raw/landings/treasury_avg_interest_rates/ingest_date=YYYY-MM-DD/run_id=<uuid>/manifest.json
/Volumes/banksentinel_dev/raw/landings/treasury_avg_interest_rates/ingest_date=YYYY-MM-DD/run_id=<uuid>/_quarantine/<name>.json
```

* `run_id` is a fresh UUID **every run** — reruns never overwrite prior raw data.
* Pages sit flat at the run root (§4); the recursive `**/part-*.json` glob in `landing_validation` covers this layout unchanged.
* Quarantined responses land beside the run with status code, headers, and truncated body preserved.

## 7. Manifest schema

Same 12-key schema as `fdic_financials`/`fred_macro` (contract section 7). One `manifest.json` per run, written **only after every page file is verified present**:

* `source` = `treasury_avg_interest_rates`
* `run_id` (UUID), `started_at`, `finished_at` (UTC ISO-8601)
* `requested_window` = `{"history": "full", "endpoint": "/v2/accounting/od/avg_interest_rates"}`
* `page_count` / `files` / `record_count` — pages landed, their paths, total rows
* `status` = `success` (walk completed to termination, every page verified, zero quarantined) | `partial` (at least one page landed, but a later page failed or was quarantined) | `failed` (zero pages landed, or page verification failed)
* `quarantined` — count and paths of quarantined responses

A run never ends without a manifest, and a failed run never pretends to be successful.

## 8. Rate limits, retries, backoff

* Open API with no published per-client rate limit; the job uses ~1 request per run. Policy remains self-imposed politeness: inter-page pacing delay + never-parallel fetching.
* **Retry policy:** identical to `fdic_financials` — HTTP 429/5xx: exponential backoff with jitter, honor `Retry-After`, max 5 attempts, then quarantine. HTTP 400/403/404 (contract bug or permanent condition) is **not** retried. Network errors follow the 5xx path.

## 9. Response validation & quarantine rules

A response is accepted for landing **only if all** hold:

1. HTTP status code == 200.
2. `Content-Type` contains `application/json`.
3. Body parses as JSON safely.
4. Parsed body contains `data` as a **list** and `meta.total-count` as an **int** (the `treasury_avg_interest_rates` envelope rule).

Anything else is routed to quarantine with the raw status code, headers, and truncated body — never into the page sequence, never allowed to crash the run.

## 10. Testing obligations (from this contract)

* `format=json` sent on every request; **no `api_key` parameter ever** (open API); **no `fields` parameter ever** (anti-aggregation rule).
* `meta.total-count`-driven pagination termination AND empty-`data` termination (both paths); a short page does not stop the walk; `page[number]` starts at 1 and increments by 1.
* Envelope gate: accept `{"data": [...], "meta": {"total-count": int}}`; reject missing `meta`, non-int `total-count`, `data` not a list (quarantine reason `invalid_envelope_shape`).
* Full walk: flat `part-XXXXX.json` at run root; manifest counts (page_count, record_count); values verbatim strings (including `"null"`); `validate_run` accepts the landed run.
* Mid-walk page failure → `partial` + quarantine file; zero pages → `failed` with manifest still written.
* Idempotency: two runs same day → two distinct run paths, both valid.
* Manifest written only after files verified.
