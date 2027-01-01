# Source Contract: FRED Macro Series (`fred_macro`)

Status: **Approved** — this document is the authoritative spec for the `fred_macro` ingestion module and its tests. Code implements this contract; nothing else.

Last updated: 2027-01-01 · Verified against: FRED® API v1 documentation + live probe 2027-01-01 (envelope keys, count-driven pagination, string values, missing-value sentinel, absent series_id echo, metadata fields).

---

## 1. Source identity

| Item | Value |
| --- | --- |
| Source name | `fred_macro` |
| Provider | FRED® (Federal Reserve Economic Data, St. Louis Fed) — API v1 |
| Base URL | `https://api.stlouisfed.org/fred` |
| Endpoints | `GET /series/observations` (the data) + `GET /series` (per-series metadata) |
| Output format | **JSON** (explicit `file_type=json` query param, every request — **FRED defaults to XML**; unlike FDIC, the param name is `file_type`, not `format`) |
| Authentication | **Required**: `api_key` query parameter. Value lives in the Databricks secret scope `banksentinel`, key `fred_api_key`; injected into the job as env var `BANKSCOPE_FRED_API_KEY` via `{{secrets/banksentinel/fred_api_key}}`. Never a literal in code, YAML, or Git. |

## 2. Request parameters

* `series_id` — one pinned series per request (§3). No discovery endpoints are ever called: series are pinned in this contract, not searched.
* `limit` — observations per page. **API ceiling 1,000**; the module pins `limit=1000`. Every pinned series fits in a single page (largest: UNRATE at ~947 obs).
* `offset` — zero-based observation offset for pagination.
* `file_type` — `json`, always passed explicitly.
* `api_key` — always passed (see §1).
* **No filters, no window parameters** — this source lands **full history** (§5).

## 3. Series selection (pinned 2027-01-01)

Four series, IDs verified live. Treasury yields (incl. the 10Y−2Y slope) are deliberately **NOT** here — they belong to the `treasury_yields` source; no duplication across sources.

| Series ID | Meaning | Frequency | Since | ~Observations |
| --- | --- | --- | --- | --- |
| `GDPC1` | Real GDP, billions of chained 2017 dollars, SA annual rate | quarterly | 1947 | ~305 |
| `UNRATE` | Civilian unemployment rate, percent, SA | monthly | 1948 | ~947 |
| `CPIAUCSL` | CPI for All Urban Consumers, index (1982-84=100), SA | monthly | 1947 | ~950 |
| `FEDFUNDS` | Effective federal funds rate, percent, NSA | monthly | 1954 | ~870 |

Observation record (verified live):

```
{"date": "2026-07-01", "value": "24663.36", "realtime_start": "2026-12-12", "realtime_end": "2026-12-12"}
```

Notes:
* **`value` is a string.** Missing observations are the literal string `"."` (FRED sentinel). Raw pages land values **exactly as received** — string→number and `"."`→NULL conversion belongs to Silver, never to ingestion.
* **The response does NOT echo `series_id`.** Series identity is carried by the landing path (`series=<ID>/` directory, §6) and the manifest — never inferred from response content.
* Metadata record (`GET /series`) fields used: `id`, `title`, `units`, `units_short`, `frequency`, `seasonal_adjustment`, `notes`, `popularity`, `observation_start`, `observation_end`, `last_updated`, `realtime_start`, `realtime_end`.
* `realtime_start`/`realtime_end` on each observation record vintage (when the value was valid) — preserved verbatim for later no-hindsight analysis.

## 4. Pagination strategy

1. Request page with `limit` and `offset` (per series).
2. Every valid JSON response carries `observations` (array) and `count` (int, total observations for the series).
3. Advance `offset += len(observations)` after each page.
4. **Termination rule:** stop when `offset >= count`, **or** when `observations` is an empty array — whichever comes first. Never rely on "received fewer rows than limit" as the sole stop condition.
5. One JSON response body = one landed file, numbered **per series** restarting at `part-00001.json` under that series' directory (§6).

## 5. Incremental extraction

* Each run re-fetches **full history** for every pinned series (~3,000 observations, ≤ 8 pages total — cheap by design, unlike FDIC's 1.7M records).
* FRED revises historical values; a full re-land picks up revisions to any period without needing an `updated_at` cursor. `fred/series/updates` is deliberately unused.
* The requested window is recorded in the manifest (§7) as `{"history": "full", "series": [...]}`.

## 6. Landing convention

```
/Volumes/banksentinel_dev/raw/landings/fred_macro/ingest_date=YYYY-MM-DD/run_id=<uuid>/series=<SERIES_ID>/part-XXXXX.json
/Volumes/banksentinel_dev/raw/landings/fred_macro/ingest_date=YYYY-MM-DD/run_id=<uuid>/series=<SERIES_ID>/_metadata.json
```

* `run_id` is a fresh UUID **every run** — reruns never overwrite prior raw data.
* `series=<SERIES_ID>` subdirectories give each series an isolated, self-describing page sequence (the response body does not name the series — §3).
* `_metadata.json` (one per series, from `GET /series`) is **not** a page: excluded from `page_count`/`files` in the manifest.
* Quarantined responses land beside the run: `.../run_id=<uuid>/_quarantine/` with status code, headers, and truncated body preserved.

## 7. Manifest schema

Same 12-key schema as `fdic_financials` (contract section 7). One `manifest.json` per run, written **only after every page file is verified present**:

* `source` = `fred_macro`
* `run_id` (UUID), `started_at`, `finished_at` (UTC ISO-8601)
* `requested_window` = `{"history": "full", "series": [pinned series list]}`
* `page_count` / `files` — observation pages only, across all series subdirectories; `record_count` = total observations landed
* `status` = `success` (every series walked to termination, verified, and metadata fetched) | `partial` (at least one series' pages landed, but some series or a metadata fetch failed) | `failed` (zero pages landed or page verification failed)
* `quarantined` — count and paths of quarantined responses

A run never ends without a manifest, and a failed run never pretends to be successful.

## 8. Rate limits, retries, backoff

* FRED free tier allows far more requests per minute than this job uses (~5 calls/run: 4 series observations + 4 metadata = ~8). Policy remains self-imposed politeness: inter-page pacing delay + never-parallel fetching.
* **Retry policy:** identical to `fdic_financials` — HTTP 429/5xx: exponential backoff with jitter, honor `Retry-After`, max 5 attempts, then quarantine. HTTP 400 (bad `series_id`, invalid key format) is **not** retried. Network errors follow the 5xx path.

## 9. Response validation & quarantine rules

A response is accepted for landing **only if all** hold:

1. HTTP status code == 200.
2. `Content-Type` contains `application/json`.
3. Body parses as JSON safely.
4. Parsed body contains `observations` as a **list** and `count` as an **int** (the `fred_macro` envelope rule).

Anything else is routed to quarantine with the raw status code, headers, and truncated body — never into the page sequence, never allowed to crash the run.

## 10. Testing obligations (from this contract)

* `count`-driven pagination termination AND empty-`observations` termination (both paths).
* `file_type=json` (not `format`) sent on every request; `api_key` always injected.
* String values and the `"."` missing sentinel are preserved verbatim in landed pages (no typing at ingest).
* Per-series page numbering + `series=<ID>/` subdirectory layout; `_metadata.json` excluded from `page_count`.
* Metadata fetch failure → `partial`, observations unaffected.
* Mid-walk failure on one series → `partial`; total failure (zero pages) → `failed` with manifest still written.
* Idempotency: two runs same day → two distinct run paths, both valid.
* Manifest written only after files verified.
