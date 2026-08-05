"""Jira Cloud REST client.

Design notes (see docs/jira-api-pitfalls.md for the "why"):

* Base URL is the customer subdomain (https://<site>.atlassian.net), never
  api.atlassian.com. Unscoped API tokens only work against the site host.
* Auth is HTTP Basic with `email:api_token`. That is what "unscoped token"
  means for Jira Cloud - there is no bearer flow and no scope negotiation.
* Two independent rate-limit systems can bite us: per-second burst buckets
  (per tenant, per endpoint) and, for OAuth apps, an hourly points quota.
  API-token traffic is governed by the burst buckets, so we (a) throttle
  client-side well below the documented steady-state rate and (b) always obey
  Retry-After.
* Retries use exponential backoff with jitter and are only applied to
  idempotent reads.
"""

from __future__ import annotations

import base64
import logging
import random
import threading
import time
from collections import Counter
from collections.abc import Iterator
from typing import Any

import requests

log = logging.getLogger(__name__)

RETRYABLE_STATUS = {429, 500, 502, 503, 504}


class JiraError(RuntimeError):
    def __init__(self, status: int, url: str, body: str) -> None:
        super().__init__(f"{status} from {url}: {body[:500]}")
        self.status = status
        self.url = url
        self.body = body


class _TokenBucket:
    """Simple thread-safe client-side throttle."""

    def __init__(self, rate_per_second: float, capacity: float | None = None) -> None:
        self._rate = rate_per_second
        self._capacity = capacity if capacity is not None else max(rate_per_second, 1.0)
        self._tokens = self._capacity
        self._last = time.monotonic()
        self._lock = threading.Lock()

    def take(self) -> None:
        with self._lock:
            while True:
                now = time.monotonic()
                self._tokens = min(self._capacity, self._tokens + (now - self._last) * self._rate)
                self._last = now
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return
                time.sleep((1.0 - self._tokens) / self._rate)


class JiraClient:
    def __init__(
        self,
        site_url: str,
        email: str,
        api_token: str,
        requests_per_second: float = 8.0,
        max_retries: int = 6,
        timeout: int = 120,
    ) -> None:
        self.base = site_url.rstrip("/")
        self.max_retries = max_retries
        self.timeout = timeout
        self._bucket = _TokenBucket(requests_per_second)

        token = base64.b64encode(f"{email}:{api_token}".encode()).decode()
        self._session = requests.Session()
        self._session.headers.update(
            {
                "Authorization": f"Basic {token}",
                "Accept": "application/json",
                "Content-Type": "application/json",
                "User-Agent": "databricks-jira-bronze/1.0",
            }
        )
        adapter = requests.adapters.HTTPAdapter(pool_connections=8, pool_maxsize=8, max_retries=0)
        self._session.mount("https://", adapter)

        self._timezone: str | None = None
        self.request_count = 0
        #: how many responses were swallowed via `allow_status`, by status code.
        #: Callers diff this around a unit of work to tell "nothing there" apart
        #: from "we were not allowed to look".
        self.tolerated_statuses: Counter[int] = Counter()

    # ------------------------------------------------------------------ core

    def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        allow_status: tuple[int, ...] = (),
    ) -> tuple[int, Any]:
        """Perform one API call with throttling + retry. Returns (status, json).

        `allow_status` lists non-2xx codes the caller wants to handle itself
        (e.g. 404 when probing for a deleted issue) instead of raising.
        """
        url = f"{self.base}{path}"
        delay = 2.0

        for attempt in range(self.max_retries + 1):
            self._bucket.take()
            self.request_count += 1
            try:
                resp = self._session.request(
                    method, url, params=params, json=json_body, timeout=self.timeout
                )
            except requests.RequestException as exc:
                if attempt >= self.max_retries:
                    raise JiraError(0, url, f"transport error: {exc}") from exc
                self._sleep(delay, None)
                delay = min(delay * 2, 60.0)
                continue

            if resp.status_code in allow_status:
                if resp.status_code >= 400:
                    self.tolerated_statuses[resp.status_code] += 1
                return resp.status_code, self._body(resp)

            if resp.status_code == 410:
                raise JiraError(
                    410,
                    url,
                    "Endpoint has been removed by Atlassian. If this is "
                    "/rest/api/3/search, migrate to /rest/api/3/search/jql.",
                )

            if resp.status_code in RETRYABLE_STATUS and attempt < self.max_retries:
                reason = resp.headers.get("RateLimit-Reason", "")
                log.warning(
                    "retryable %s (attempt %s/%s) reason=%s remaining=%s url=%s",
                    resp.status_code,
                    attempt + 1,
                    self.max_retries,
                    reason or "-",
                    resp.headers.get("X-RateLimit-Remaining", "-"),
                    url,
                )
                self._sleep(delay, resp.headers.get("Retry-After"))
                delay = min(delay * 2, 120.0)
                continue

            if not resp.ok:
                raise JiraError(resp.status_code, url, resp.text)

            # Proactive slow-down: Jira flags when <20% of a budget is left.
            if resp.headers.get("X-RateLimit-NearLimit", "").lower() == "true":
                log.info("near rate limit, pausing 2s")
                time.sleep(2.0)

            return resp.status_code, self._body(resp)

        raise JiraError(0, url, "retries exhausted")

    def get(self, path: str, **kw: Any) -> Any:
        return self.request("GET", path, **kw)[1]

    def post(self, path: str, json_body: dict[str, Any], **kw: Any) -> Any:
        return self.request("POST", path, json_body=json_body, **kw)[1]

    @staticmethod
    def _body(resp: requests.Response) -> Any:
        if not resp.content:
            return None
        try:
            return resp.json()
        except ValueError:
            return {"_raw": resp.text}

    @staticmethod
    def _sleep(default: float, retry_after: str | None) -> None:
        wait = default
        if retry_after:
            try:
                wait = max(wait, float(retry_after))
            except ValueError:
                pass
        time.sleep(wait * random.uniform(0.9, 1.4))  # noqa: S311 - jitter, not crypto

    # ------------------------------------------------------------- metadata

    @property
    def account_timezone(self) -> str:
        """IANA timezone of the token owner.

        JQL date literals are evaluated in the *searching user's* timezone, so
        every watermark we put into JQL must be rendered in this zone.
        """
        if self._timezone is None:
            me = self.get("/rest/api/3/myself")
            self._timezone = (me or {}).get("timeZone") or "UTC"
            log.info("token account timezone: %s", self._timezone)
        return self._timezone

    # ----------------------------------------------------------- pagination

    def paginate_offset(
        self,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        page_size: int = 100,
        values_key: str | None = "values",
        allow_status: tuple[int, ...] = (),
    ) -> Iterator[dict[str, Any]]:
        """Classic startAt/maxResults pagination.

        Covers most /rest/api/3 list endpoints and all of /rest/agile/1.0.
        `values_key=None` is for endpoints that return a bare JSON array but
        still honour startAt (e.g. /rest/api/3/users/search).
        """
        start_at = 0
        while True:
            page_params = dict(params or {})
            page_params.update({"startAt": start_at, "maxResults": page_size})
            status, body = self.request("GET", path, params=page_params, allow_status=allow_status)
            if status >= 400 or body is None:
                return

            if values_key is None:
                values = body if isinstance(body, list) else []
            elif isinstance(body, list):
                yield from body  # endpoint ignores paging entirely
                return
            else:
                values = body.get(values_key) or []

            yield from values
            if isinstance(body, dict) and body.get("isLast") is True:
                return
            if len(values) < page_size:
                return
            start_at += len(values)

    def paginate_token(
        self,
        path: str,
        *,
        json_body: dict[str, Any],
        values_key: str,
        page_size_key: str = "maxResults",
        page_size: int = 100,
        max_pages: int = 100_000,
    ) -> Iterator[dict[str, Any]]:
        """Cursor pagination via nextPageToken (POST /search/jql,
        POST /changelog/bulkfetch).

        Guards against the known failure mode where a site keeps handing back a
        token that never advances: if a page returns nothing new we stop.
        """
        body = dict(json_body)
        body[page_size_key] = page_size
        seen_tokens: set[str] = set()

        for _ in range(max_pages):
            page = self.post(path, body)
            if page is None:
                return
            values = page.get(values_key) or []
            yield from values

            token = page.get("nextPageToken")
            if page.get("isLast") is True or not token:
                return
            if token in seen_tokens:
                log.warning("nextPageToken repeated for %s - stopping pagination", path)
                return
            if not values:
                log.warning("empty page with a nextPageToken for %s - stopping", path)
                return
            seen_tokens.add(token)
            body["nextPageToken"] = token

    def close(self) -> None:
        self._session.close()
