"""Shared Steam Web API HTTP client with pacing, retries, and secret redaction."""

from __future__ import annotations

import logging
import random
import re
import time

import requests

logger = logging.getLogger(__name__)

_KEY_QUERY_RE = re.compile(r"([?&]key=)([^&\s'\"]+)", re.IGNORECASE)
_RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})


def redact_secrets(text: str, secret: str | None = None) -> str:
    redacted = _KEY_QUERY_RE.sub(r"\1REDACTED", text)
    return redacted.replace(secret, "REDACTED") if secret else redacted


class SteamApiError(RuntimeError):
    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class SteamHttpClient:
    """GET client for api.steampowered.com with polite pacing, 429/5xx retries, and key redaction."""

    def __init__(
        self,
        api_key: str | None = None,
        *,
        min_interval_seconds: float = 1.0,
        adaptive_pacing: bool = True,
        max_interval_seconds: float = 20.0,
        jitter_fraction: float = 0.0,
        retry_on_429: bool = True,
        timeout_seconds: float = 30.0,
        max_retries: int = 5,
        base_backoff_seconds: float = 2.0,
        session: requests.Session | None = None,
        sleep_fn=time.sleep,
        clock_fn=time.monotonic,
    ) -> None:
        self._api_key = api_key or ""
        self._min_interval = min_interval_seconds
        self.current_interval_seconds = min_interval_seconds
        self._adaptive = adaptive_pacing
        self._max_interval = max(max_interval_seconds, min_interval_seconds)
        self._jitter = max(0.0, min(0.5, jitter_fraction))
        self._retry_on_429 = retry_on_429
        self._timeout = timeout_seconds
        self._max_retries = max_retries
        self._base_backoff = base_backoff_seconds
        self._owns_session = session is None
        self._session = session or requests.Session()
        self._session.headers.setdefault("User-Agent", "steam-catalog-sync/0.1")
        self._sleep = sleep_fn
        self._clock = clock_fn
        self._last_request_at: float | None = None
        self._clean_streak = 0

    def __enter__(self) -> SteamHttpClient:
        return self

    def __exit__(self, *_: object) -> None:
        if self._owns_session:
            self._session.close()

    def set_interval(self, seconds: float) -> None:
        self.current_interval_seconds = max(0.0, min(self._max_interval, round(float(seconds), 3)))
        self._clean_streak = 0

    def _pace(self) -> None:
        if self.current_interval_seconds <= 0 or self._last_request_at is None:
            return
        target = self.current_interval_seconds
        if self._jitter > 0:
            delta = target * self._jitter
            target = max(0.0, target + random.uniform(-delta, delta))
        remaining = target - (self._clock() - self._last_request_at)
        if remaining > 0:
            self._sleep(remaining)

    def _backoff(self, attempt: int, retry_after: str | None = None) -> float:
        if retry_after:
            try:
                val = float(retry_after)
                if val > 0:
                    return val
            except ValueError:
                pass
        return self._base_backoff * (2**attempt) + random.uniform(0.0, 0.5)

    def get_json(self, url: str, params: dict | None = None, *, include_key: bool = True) -> dict:
        data, _ = self.get_json_with_headers(url, params=params, include_key=include_key)
        return data

    def get_json_with_headers(
        self, url: str, params: dict | None = None, *, include_key: bool = True
    ) -> tuple[dict, dict[str, str]]:
        query = dict(params or {})
        if include_key:
            if not self._api_key:
                raise SteamApiError("STEAM_API_KEY is required when include_key=True.")
            query["key"] = self._api_key

        last_err: Exception | None = None
        for attempt in range(self._max_retries + 1):
            if attempt == 0:
                self._pace()
            self._last_request_at = self._clock()
            try:
                resp = self._session.get(url, params=query, timeout=self._timeout)
            except requests.RequestException as exc:
                last_err = exc
                safe = redact_secrets(str(exc), self._api_key)
                if attempt >= self._max_retries:
                    raise SteamApiError(f"Steam API network error after {attempt + 1} attempts: {safe}") from None
                delay = self._backoff(attempt)
                logger.warning("Steam network error (attempt %d/%d): %s; retrying in %.1fs", attempt + 1, self._max_retries + 1, safe, delay)
                self._sleep(delay)
                continue

            if resp.status_code == 200:
                data = resp.json()
                if attempt == 0 and self._adaptive and self.current_interval_seconds > self._min_interval:
                    self._clean_streak += 1
                    if self._clean_streak >= 25:
                        self._clean_streak = 0
                        relaxed = min(self.current_interval_seconds * 0.90, self.current_interval_seconds - 0.05)
                        self.current_interval_seconds = max(self._min_interval, round(relaxed, 3))
                return data, {str(k): str(v) for k, v in resp.headers.items()}

            if resp.status_code == 429:
                if self._adaptive:
                    self._clean_streak = 0
                    bumped = (
                        self.current_interval_seconds + 0.25
                        if attempt == 0
                        else max(self.current_interval_seconds * 1.25, self.current_interval_seconds + 0.25)
                    )
                    self.current_interval_seconds = min(self._max_interval, round(bumped, 3))
                if not self._retry_on_429:
                    snippet = redact_secrets(resp.text[:300].strip(), self._api_key)
                    raise SteamApiError(f"Steam API HTTP 429 from {url}: {snippet}", status_code=429)

            if resp.status_code in _RETRYABLE_STATUS and attempt < self._max_retries:
                delay = self._backoff(attempt, resp.headers.get("Retry-After"))
                logger.warning("Steam HTTP %d from %s (attempt %d/%d); retrying in %.1fs", resp.status_code, url, attempt + 1, self._max_retries + 1, delay)
                self._sleep(delay)
                continue

            snippet = redact_secrets(resp.text[:300].strip(), self._api_key)
            raise SteamApiError(f"Steam API HTTP {resp.status_code} from {url}: {snippet}", status_code=resp.status_code)

        raise SteamApiError(f"Steam API request failed: {redact_secrets(str(last_err), self._api_key)}")
