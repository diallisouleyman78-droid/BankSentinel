# Source Contract: FDIC Financials (`fdic_financials`)

Status: **Approved** — this document is the authoritative spec for the `fdic_financials` ingestion module and its tests. Code implements this contract; nothing else.

Last updated: 2026-12-31 · Verified against: FDIC BankFind Suite API Documentation + OpenAPI spec findings (page-size ceilings, meta.total termination, format-param quirk, Content-Type validation quirks).

---

## 1. Source identity

| Item | Value |
| --- | --- |
| Source name | `fdic_financials` |
| Provider | FDIC BankFind Suite API |
| Base URL | `https://banks.data.fdic.gov/api` |
| Endpoint | `GET /financials` — Financial Information for FDIC-Insured Institutions |
| Output format | **JSON** (explicit `format=json` query param, every request) |
| Authentication | None required today. FDIC has announced a **future** Data.gov API key requirement (Release 62.0 rollout). The client must read an **optional** api-key config (query param) from day one so enabling it later is config-only, not a code change. |

## 2. Request parameters

* **filters** — Elasticsearch query string syntax. The ingestion window is expressed on the reporting date field `REPDTE` as an inclusive range in **compact `yyyymmdd` format**: `REPDTE:[20250331 TO 20260930]`. (Verified live 2026-12-31: compact form matches ~4,500 banks × 12 quarters; the dashed `yyyy-mm-dd` form is silently misinterpreted by the API and under-counts.)
* **fields** — explicit, narrow field list (identifiers + metric inputs, roughly 20–30 fields). **Never request all fields.** Reasons: payload size, and the wide-query penalty below.
* **limit** — records per page. **Ceiling is 10,000** for normal queries; if more than 250 variables are requested in `fields`, the API drops the ceiling to **500**. With our narrow field list the 10,000 ceiling applies. Default page size used by the module: **pinned at 1,000** (conservative; must be ≤ 10,000).
* **offset** — zero-based record offset for pagination.
* **format** — `json`, always passed explicitly. **Do not rely on the `Accept` header for format selection**: live behavior can return JSON even when `Accept: text/csv` is sent unless `format` is explicit in the query string.
* **(optional, future)** api key parameter — read from configuration (env var / Databricks secret reference), never hardcoded, never committed.

## 3. Field selection (pinned 2026-12-31, verified live)

19 fields, all verified present in live responses (unverified names are silently dropped by the API — every name below was confirmed):

* **Identifiers / period:** `ID` (composite `<CERT>_<REPDTE>` natural key), `CERT`, `NAMEFULL`, `CITY`, `STALP`, `ACTIVE`, `REPDTE` (string `yyyymmdd`, e.g. `20260331`)
* **Core metrics ($ thousands):** `ASSET` (total assets), `DEP` (total deposits), `EQ` (total equity), `LNLSNET` (net loans & leases), `LNLSGR` (gross loans & leases), `NETINC` (net income), `NCLNLS` (noncurrent loans & leases)
* **Ratios (%):** `NCLNLSR` (noncurrent loans / total loans), `LNATRESR` (loan-loss allowance / total loans), `NPERFV` (nonperforming assets / total assets), `ROA`, `ROE`

Notes:
* **Provisions are NOT exposed by `/financials`** (`PRO`, `PROLLS` do not exist; `NCLNLSB`, `NCLNLSGR`, `NPER`, `NOINT` also absent and silently dropped). The available credit-quality inputs are `NCLNLS` / `NCLNLSR` / `LNATRESR` / `NPERFV`; downstream metrics that need provisions must use these or come from another source.
* **Record structure:** each element of the response `data` array is a wrapper `{"data": {...fields...}, "score": ...}` — the real fields live inside `rec["data"]`. Raw pages land the envelope exactly as received; unwrapping happens in bronze, never at ingest time.
* Contract rule: the requested field set stays under 250 variables at all times.

## 4. Pagination strategy

1. Request page with `limit` and `offset`.
2. Every valid JSON response carries `meta` (object) and `data` (array); `meta.total` is the total result count for the query.
3. Advance `offset += len(data)` after each page.
4. **Termination rule:** stop when `offset + len(data) >= meta.total`, **or** when `data` is an empty array — whichever comes first. Never rely on "received fewer rows than limit" as the sole stop condition.
5. One JSON response body = one landed file: `part-00001.json`, `part-00002.json`, … (5-digit, zero-padded, sequential).

## 5. Incremental extraction

* Each run re-fetches a **rolling window of recent reporting quarters** — **pinned at 8 completed quarters** (Mar/Jun/Sep/Dec ends only; a quarter whose end date is still in the future is never included) — so revised filings are picked up naturally.
* Downstream dedup/versioning (Silver) resolves revisions deterministically; ingestion never tries to update landed raw data.
* The requested window is recorded in the manifest (§7).

## 6. Landing convention

```
/Volumes/banksentinel_dev/raw/landings/fdic_financials/ingest_date=YYYY-MM-DD/run_id=<uuid>/part-XXXXX.json
```

* `run_id` is a fresh UUID **every run** — reruns never overwrite prior raw data; idempotency comes from unique run paths + manifest-only-after-verified-writes.
* `ingest_date` is the UTC date the run started.
* Quarantined responses land beside the run: `.../run_id=<uuid>/_quarantine/` with status code, headers, and truncated body preserved.

## 7. Manifest schema

One `manifest.json` per run, written **only after every page file is verified present** in the landing path:

* `source` = `fdic_financials`
* `run_id` (UUID)
* `started_at`, `finished_at` (UTC ISO-8601)
* `requested_window` (the filter range + quarters covered)
* `page_count`, `record_count` (sum of landed records)
* `status` = `success` | `partial` | `failed`
* `files` — full list of landed page-file paths
* `quarantined` — count and paths of quarantined responses (default 0)

If any page fails terminally (retries exhausted), the manifest is still written with `status=failed` (or `partial` if some pages landed) — a run never ends without a manifest, and a failed run never pretends to be successful.

## 8. Rate limits, retries, backoff

* FDIC publishes **no per-second quota**. Policy is self-imposed politeness: inter-page pacing delay + never-parallel page fetching.
* **Retry policy:** on HTTP 429 or 5xx — exponential backoff with jitter, **honor `Retry-After` header when present**, maximum 5 attempts per request, then quarantine that response and mark the run per §7.
* HTTP 400 (bad input parameter) is **not** retried — it is a contract bug, goes straight to quarantine.
* Network errors (timeouts, connection failures) follow the same retry/backoff path as 5xx.

## 9. Response validation & quarantine rules

A response is accepted for landing **only if all** hold:

1. HTTP status code == 200.
2. `Content-Type` contains `application/json`.
3. Body parses as JSON safely (no HTML error pages, no empty bodies).
4. Parsed body contains `data` as a **list** and `meta` as a **dict**.

Anything else is routed to quarantine with the raw status code, response headers, and a truncated body — never written into the normal page sequence, never allowed to crash the run.

## 10. Testing obligations (from this contract)

* Pagination termination on `meta.total` and on empty `data` (both paths).
* Wide-query penalty respected (no test requests >250 fields; guard in code optional).
* 200-but-invalid body (HTML error page, empty body, missing `data`/`meta`) → quarantined, not landed.
* Retry path: 429 with `Retry-After`, 429 without, 5xx, exhausted retries → manifest `failed`.
* 400 → no retry, quarantine immediately.
* Idempotency: two runs same day → two distinct run paths, both valid; no overwrites.
* Manifest written only after files verified (simulate a write failure → no success manifest).
