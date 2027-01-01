"""Shared ingestion primitives: API client, landing-zone writer, pagination.

Plain Python only (requests + stdlib) — this code NEVER runs inside the Spark
Declarative Pipeline. Each source module (fdic_financials, fred, treasury,
fdic_failures) implements its contract under docs/source-contracts/ on top of
these helpers.

Guarantees encoded here:
- a fetch never raises for HTTP/network problems; failures come back as
  quarantine records that can be landed and inspected
- retry policy: exponential backoff with jitter, Retry-After honored,
  max 5 attempts; 400-class responses are never retried
- landing runs are append-only: fresh UUID run_id every run, atomic writes
  (tmp file + rename), manifest written only after every page is verified
"""

from __future__ import annotations

import json
import random
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator, Optional

import requests

# The Unity Catalog Volume where raw API responses land. The physical volume
# is banksentinel_dev.raw.landings (user-created; plural name kept by decision
# 2026-12-31).
LANDING_VOLUME = "/Volumes/banksentinel_dev/raw/landings"

# Truncate quarantined response bodies so a pathological page cannot fill disk.
QUARANTINE_BODY_LIMIT = 8192

# Statuses that get the retry/backoff treatment. Everything else (404, 400,
# 403, ...) is a contract bug or a permanent condition -> quarantine now.
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


@dataclass(frozen=True)
class EnvelopeRule:
    """Per-source response envelope shape (contract section 9).

    `list_key` is the top-level key holding the records; `total_path` is the
    key path to the total record count that drives pagination;
    `required_keys` are additional top-level keys that must be present.
    """

    list_key: str
    total_path: tuple[str, ...]
    required_keys: tuple[str, ...] = ()

    def total_of(self, envelope: dict) -> Optional[int]:
        """Walk total_path; return None when it does not resolve to an int."""
        node = envelope
        for key in self.total_path:
            if not isinstance(node, dict) or key not in node:
                return None
            node = node[key]
        if isinstance(node, int) and not isinstance(node, bool):
            return node
        return None

    def shape_ok(self, body) -> bool:
        """True when a parsed 200 body matches this source's envelope.

        An empty total_path means the endpoint has no count field (FRED
        /series metadata): the list key alone decides the shape.
        """
        if not isinstance(body, dict):
            return False
        if not isinstance(body.get(self.list_key), list):
            return False
        if any(key not in body for key in self.required_keys):
            return False
        if not self.total_path:
            return True
        return self.total_of(body) is not None


# FDIC /financials: {"data": [...], "meta": {"total": N}}
FDIC_ENVELOPE = EnvelopeRule(list_key="data", total_path=("meta", "total"), required_keys=("meta",))

# FRED /series/observations: {"observations": [...], "count": N, ...}
FRED_ENVELOPE = EnvelopeRule(list_key="observations", total_path=("count",), required_keys=("count",))

# FRED /series (per-series metadata): {"seriess": [...]} — no count field.
FRED_META_ENVELOPE = EnvelopeRule(list_key="seriess", total_path=())

# Treasury Fiscal Data v2: {"data": [...], "meta": {"total-count": N, ...}}
# Same shape family as FDIC but the count lives under a hyphenated meta key.
TREASURY_ENVELOPE = EnvelopeRule(
    list_key="data", total_path=("meta", "total-count"), required_keys=("meta",)
)


def utc_now_iso() -> str:
    """Current UTC time as ISO-8601, second precision, +00:00 suffix."""
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


@dataclass
class FetchResult:
    """Outcome of one HTTP request: either a valid envelope or a quarantine.

    Exactly one of `envelope` (ok) / `quarantine` (not ok) is populated.
    `envelope` is the parsed response body shaped by `rule`
    (FDIC: {"data": [...], "meta": {...}}; FRED: {"observations": [...], ...}).
    """

    ok: bool
    status_code: Optional[int]
    envelope: Optional[dict]
    quarantine: Optional[dict]
    rule: EnvelopeRule = FDIC_ENVELOPE

    @property
    def data(self) -> list:
        if not self.ok:
            raise ValueError("data is only available on a successful fetch")
        return self.envelope[self.rule.list_key]

    @property
    def total(self) -> int:
        if not self.ok:
            raise ValueError("total is only available on a successful fetch")
        total = self.rule.total_of(self.envelope)
        if total is None:
            raise ValueError("envelope does not carry a usable total")
        return total


class ApiClient:
    """HTTP client with retries, backoff, and a strict 200-path validation gate.

    `session` is injectable so tests can pass a fake session — no real network
    in unit tests, ever.
    """

    def __init__(
        self,
        base_url: str,
        api_key: Optional[str] = None,
        max_attempts: int = 5,
        timeout_seconds: float = 30.0,
        inter_page_delay_seconds: float = 1.0,
        session: Optional[requests.Session] = None,
        envelope_rule: Optional[EnvelopeRule] = None,
        format_param: str = "format",
    ):
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        self.max_attempts = max_attempts
        self.timeout_seconds = timeout_seconds
        self.inter_page_delay_seconds = inter_page_delay_seconds
        self.session = session if session is not None else requests.Session()
        # Envelope shape used by the validation gate (contract section 9).
        # Default keeps FDIC behavior; fred passes FRED_ENVELOPE + file_type.
        self.envelope_rule = envelope_rule if envelope_rule is not None else FDIC_ENVELOPE
        # Name of the explicit format query parameter: 'format' (FDIC) vs
        # 'file_type' (FRED — XML is its default, JSON is opt-in).
        self.format_param = format_param

    # -- helpers ---------------------------------------------------------

    def _url(self, path: str) -> str:
        return f"{self.base_url}/{path.lstrip('/')}"

    def _base_params(self, params: Optional[dict]) -> dict:
        query = dict(params or {})
        # Contract: format is ALWAYS explicit; never rely on Accept headers.
        # FRED names this parameter 'file_type' (XML is its default).
        query.setdefault(self.format_param, "json")
        if self.api_key:
            # Optional Data.gov key slot: config-only when FDIC enforces it.
            query["api_key"] = self.api_key
        return query

    @staticmethod
    def _sleep_backoff(attempt: int, retry_after: Optional[str]) -> None:
        """Exponential backoff (1s, 2s, 4s, 8s...) + jitter, capped at 60s.

        Retry-After, when parseable, replaces the computed base delay.
        """
        if retry_after is not None:
            try:
                base = float(retry_after)
            except (TypeError, ValueError):
                base = 2.0 ** (attempt - 1)
        else:
            base = 2.0 ** (attempt - 1)
        delay = min(base + random.uniform(0, 1), 60.0)
        time.sleep(delay)

    def _quarantine(
        self,
        reason: str,
        url: str,
        params: dict,
        status_code: Optional[int] = None,
        headers: Optional[dict] = None,
        body: Optional[str] = None,
        exception: Optional[BaseException] = None,
    ) -> dict:
        return {
            "reason": reason,
            "url": url,
            "params": params,
            "captured_at": utc_now_iso(),
            "status_code": status_code,
            "headers": dict(headers or {}),
            "body_excerpt": (body or "")[:QUARANTINE_BODY_LIMIT],
            "exception": repr(exception) if exception else None,
        }

    # -- main entry ------------------------------------------------------

    def get(self, path: str, params: Optional[dict] = None) -> FetchResult:
        """GET `path` with `params`. Never raises for HTTP/network problems."""
        url = self._url(path)
        query = self._base_params(params)
        last_exception: Optional[BaseException] = None

        for attempt in range(1, self.max_attempts + 1):
            try:
                response = self.session.get(url, params=query, timeout=self.timeout_seconds)
            except requests.RequestException as exc:
                last_exception = exc
                if attempt == self.max_attempts:
                    break
                self._sleep_backoff(attempt, None)
                continue

            status = response.status_code

            if status == 200:
                # Validation gate (contract section 9)
                content_type = response.headers.get("Content-Type", "")
                if "application/json" not in content_type.lower():
                    return FetchResult(
                        ok=False,
                        status_code=status,
                        envelope=None,
                        quarantine=self._quarantine(
                            "invalid_content_type",
                            url,
                            query,
                            status_code=status,
                            headers=response.headers,
                            body=response.text,
                        ),
                    )
                try:
                    body = response.json()
                except ValueError as exc:
                    return FetchResult(
                        ok=False,
                        status_code=status,
                        envelope=None,
                        quarantine=self._quarantine(
                            "invalid_json",
                            url,
                            query,
                            status_code=status,
                            headers=response.headers,
                            body=response.text,
                            exception=exc,
                        ),
                    )
                if not self.envelope_rule.shape_ok(body):
                    return FetchResult(
                        ok=False,
                        status_code=status,
                        envelope=None,
                        quarantine=self._quarantine(
                            "invalid_envelope_shape",
                            url,
                            query,
                            status_code=status,
                            headers=response.headers,
                            body=response.text,
                        ),
                    )
                return FetchResult(
                    ok=True,
                    status_code=200,
                    envelope=body,
                    quarantine=None,
                    rule=self.envelope_rule,
                )

            if status in RETRYABLE_STATUS:
                if attempt == self.max_attempts:
                    return FetchResult(
                        ok=False,
                        status_code=status,
                        envelope=None,
                        quarantine=self._quarantine(
                            f"retries_exhausted_status_{status}",
                            url,
                            query,
                            status_code=status,
                            headers=response.headers,
                            body=response.text,
                        ),
                    )
                self._sleep_backoff(attempt, response.headers.get("Retry-After"))
                continue

            # Non-retryable (400, 403, 404, ...): a contract bug or permanent
            # condition. Quarantine immediately, never retry.
            return FetchResult(
                ok=False,
                status_code=status,
                envelope=None,
                quarantine=self._quarantine(
                    f"non_retryable_status_{status}",
                    url,
                    query,
                    status_code=status,
                    headers=response.headers,
                    body=response.text,
                ),
            )

        # Network errors exhausted every attempt.
        return FetchResult(
            ok=False,
            status_code=None,
            envelope=None,
            quarantine=self._quarantine(
                "network_error_retries_exhausted",
                url,
                query,
                exception=last_exception,
            ),
        )


class LandingRun:
    """One append-only landing run under LANDING_VOLUME.

    Layout (contract section 6):
        <base>/<source>/ingest_date=YYYY-MM-DD/run_id=<uuid>/part-00001.json ...
        .../run_id=<uuid>/_quarantine/<name>.json
        .../run_id=<uuid>/manifest.json
    """

    def __init__(
        self,
        source: str,
        base_volume: str = LANDING_VOLUME,
        ingest_date: Optional[str] = None,
        run_id: Optional[str] = None,
    ):
        self.source = source
        self.ingest_date = ingest_date or datetime.now(timezone.utc).date().isoformat()
        # Fresh UUID every run: reruns NEVER overwrite prior raw data.
        self.run_id = run_id or str(uuid.uuid4())
        self.run_dir = (
            Path(base_volume)
            / source
            / f"ingest_date={self.ingest_date}"
            / f"run_id={self.run_id}"
        )
        self.quarantine_dir = self.run_dir / "_quarantine"

    def page_path(self, n: int, sub: str = "") -> Path:
        """Path of page n; `sub` places pages in a subdirectory
        (fred_macro: series=<ID>/ — page numbering restarts per sub)."""
        name = f"part-{n:05d}.json"
        if sub:
            return self.run_dir / sub / name
        return self.run_dir / name

    @staticmethod
    def _atomic_write(path: Path, text: str) -> Path:
        """Write to a .tmp sibling then rename — readers never see torn files."""
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(path.name + ".tmp")
        tmp.write_text(text, encoding="utf-8")
        tmp.replace(path)
        return path

    def write_page(self, n: int, envelope: dict, sub: str = "") -> Path:
        """Land one page: the raw response envelope, exactly as received."""
        return self._atomic_write(self.page_path(n, sub), json.dumps(envelope))

    def write_quarantine(self, name: str, record: dict) -> Path:
        """Land a quarantine record beside the run it belongs to."""
        return self._atomic_write(
            self.quarantine_dir / f"{name}.json", json.dumps(record, indent=2)
        )

    def verify_page(self, n: int, sub: str = "") -> bool:
        """A page is verified when it exists, is non-empty, and parses as JSON."""
        path = self.page_path(n, sub)
        try:
            if not path.is_file() or path.stat().st_size == 0:
                return False
            json.loads(path.read_text(encoding="utf-8"))
            return True
        except (OSError, ValueError):
            return False

    def write_manifest(
        self,
        *,
        status: str,
        started_at: str,
        requested_window: dict,
        files: list[str],
        record_count: int,
        quarantined: list[str],
    ) -> Path:
        """Write manifest.json (contract section 7 schema). Call ONLY after
        every page has been verified on disk."""
        manifest = {
            "source": self.source,
            "run_id": self.run_id,
            "ingest_date": self.ingest_date,
            "started_at": started_at,
            "finished_at": utc_now_iso(),
            "requested_window": requested_window,
            "page_count": len(files),
            "record_count": record_count,
            "status": status,
            "files": files,
            "quarantined_count": len(quarantined),
            "quarantined": quarantined,
        }
        return self._atomic_write(
            self.run_dir / "manifest.json", json.dumps(manifest, indent=2)
        )


def paginate(
    client: ApiClient,
    path: str,
    params: Optional[dict],
    limit: int,
) -> Iterator[FetchResult]:
    """Yield one FetchResult per page until the termination rule fires.

    Contract section 4: advance offset by len(data); stop when offset reaches
    meta.total or data is empty. Never stop merely because a page came back
    short. A non-ok result is yielded once, then the walk stops (the caller
    quarantines it and writes the manifest).
    """
    offset = 0
    while True:
        query = dict(params or {})
        query["limit"] = limit
        query["offset"] = offset

        result = client.get(path, query)
        yield result

        if not result.ok:
            return

        data = result.data
        offset += len(data)

        if not data or offset >= result.total:
            return

        time.sleep(client.inter_page_delay_seconds)


def paginate_numbered(
    client: ApiClient,
    path: str,
    params: Optional[dict],
    page_size: int,
) -> Iterator[FetchResult]:
    """Yield one FetchResult per page for page-number APIs (Fiscal Data v2).

    Contract section 4 of treasury_avg_interest_rates: advance
    page[number] (1-based) by exactly 1; stop when cumulative rows landed
    reach meta.total-count or a page comes back empty. Never stop merely
    because a page came back short. A non-ok result is yielded once, then
    the walk stops (the caller quarantines it and writes the manifest).
    """
    number = 1
    landed = 0
    while True:
        query = dict(params or {})
        query["page[size]"] = page_size
        query["page[number]"] = number

        result = client.get(path, query)
        yield result

        if not result.ok:
            return

        data = result.data
        landed += len(data)

        if not data or landed >= result.total:
            return

        number += 1
        time.sleep(client.inter_page_delay_seconds)
