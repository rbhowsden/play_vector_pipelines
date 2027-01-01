"""Reusable Steam Web API HTTP client with key redaction, pacing, and backoff."""

from __future__ import annotations

import logging
import random
import re
import time
from collections.abc import Callable
from typing import Any

import requests

logger = logging.getLogger(__name__)

_KEY_QUERY_RE = re.compile(r"([?&]key=)([^&\s'\"]+)", re.IGNORECASE)
_RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


def redact_secrets(text: str, secret: str | None = None) -> str:
    """Mask Steam Web API keys in URLs or exception messages before logging."""
    redacted = _KEY_QUERY_RE.sub(r"\1REDACTED", text)
    if secret:
        redacted = redacted.replace(secret, "REDACTED")
    return redacted


class SteamApiError(RuntimeError):
    """Raised when a Steam Web API request fails after retries or with a non-retryable status."""

    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class SteamHttpClient:
    """HTTP client for `api.steampowered.com` with polite pacing and 429/5xx retries."""

    def __init__(
        self,
        api_key: str | None = None,
        *,
        min_interval_seconds: float = 1.0,
        adaptive_pacing: bool = True,
        max_interval_seconds: float = 20.0,
        backoff_factor: float = 1.25,
        soft_backoff_step_seconds: float = 0.25,
        recovery_streak: int = 25,
        recovery_factor: float = 0.90,
        jitter_fraction: float = 0.0,
        retry_on_429: bool = True,
        timeout_seconds: float = 30.0,
        max_retries: int = 5,
        base_backoff_seconds: float = 2.0,
        session: requests.Session | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self._api_key = api_key or ""
        self._min_interval = min_interval_seconds
        self._current_interval = min_interval_seconds
        self._adaptive_pacing = adaptive_pacing
        self._max_interval = max(max_interval_seconds, min_interval_seconds)
        self._backoff_factor = backoff_factor
        self._soft_backoff_step = soft_backoff_step_seconds
        self._recovery_streak = recovery_streak
        self._recovery_factor = recovery_factor
        self._jitter_fraction = max(0.0, min(0.5, jitter_fraction))
        self._retry_on_429 = retry_on_429
        self._consecutive_ok = 0
        self._timeout = timeout_seconds
        self._max_retries = max_retries
        self._base_backoff = base_backoff_seconds
        self._owns_session = session is None
        self._session = session or requests.Session()
        self._session.headers.setdefault("User-Agent", "steam-catalog-sync/0.1")
        self._sleep = sleep_fn
        self._clock = clock_fn
        self._last_request_at: float | None = None

    @property
    def current_interval_seconds(self) -> float:
        return self._current_interval

    def set_interval(self, interval_seconds: float) -> None:
        """Explicitly set the pacing interval (used by staircase / external controllers)."""
        clamped = max(0.0, min(self._max_interval, round(float(interval_seconds), 3)))
        self._current_interval = clamped
        self._consecutive_ok = 0

    def _on_rate_limited(self, *, attempt: int) -> None:
        if not self._adaptive_pacing:
            return
        self._consecutive_ok = 0
        if attempt == 0:
            bumped = self._current_interval + self._soft_backoff_step
        else:
            bumped = max(
                self._current_interval * self._backoff_factor,
                self._current_interval + self._soft_backoff_step,
            )
        self._current_interval = min(self._max_interval, round(bumped, 3))

    def _on_clean_success(self) -> None:
        if not self._adaptive_pacing or self._current_interval <= self._min_interval:
            return
        self._consecutive_ok += 1
        if self._consecutive_ok >= self._recovery_streak:
            self._consecutive_ok = 0
            relaxed = min(
                self._current_interval * self._recovery_factor,
                self._current_interval - 0.05,
            )
            next_interval = max(self._min_interval, round(relaxed, 3))
            if next_interval != self._current_interval:
                self._current_interval = next_interval
                logger.info(
                    "Adaptive pacing: %d clean responses; relaxing interval to %.2fs",
                    self._recovery_streak,
                    self._current_interval,
                )

    def __enter__(self) -> SteamHttpClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        if self._owns_session:
            self._session.close()

    def _pace(self) -> None:
        if self._current_interval <= 0 or self._last_request_at is None:
            return
        target = self._current_interval
        if self._jitter_fraction > 0:
            delta = target * self._jitter_fraction
            target = max(0.0, target + random.uniform(-delta, delta))
        elapsed = self._clock() - self._last_request_at
        remaining = target - elapsed
        if remaining > 0:
            self._sleep(remaining)

    def _backoff_seconds(self, attempt: int, retry_after_header: str | None = None) -> float:
        if retry_after_header:
            try:
                parsed = float(retry_after_header)
                if parsed > 0:
                    return parsed
            except ValueError:
                pass
        exp_delay = self._base_backoff * (2**attempt)
        jitter = random.uniform(0.0, 0.5)
        return exp_delay + jitter

    def get_json(
        self,
        url: str,
        params: dict[str, Any] | None = None,
        *,
        include_key: bool = True,
    ) -> dict[str, Any]:
        """Perform a GET request and return the parsed JSON payload."""
        data, _ = self.get_json_with_headers(url, params=params, include_key=include_key)
        return data

    def get_json_with_headers(
        self,
        url: str,
        params: dict[str, Any] | None = None,
        *,
        include_key: bool = True,
    ) -> tuple[dict[str, Any], dict[str, str]]:
        """Perform a GET request and return `(parsed_json, response_headers)`."""
        query = dict(params or {})
        if include_key:
            if not self._api_key:
                raise SteamApiError("STEAM_API_KEY is required when include_key=True.")
            query["key"] = self._api_key

        last_error: Exception | None = None
        for attempt in range(self._max_retries + 1):
            if attempt == 0:
                self._pace()
            self._last_request_at = self._clock()
            try:
                resp = self._session.get(url, params=query, timeout=self._timeout)
            except requests.RequestException as exc:
                last_error = exc
                safe_err = redact_secrets(str(exc), self._api_key)
                if attempt >= self._max_retries:
                    raise SteamApiError(
                        f"Steam API network error after {attempt + 1} attempts: {safe_err}"
                    ) from None
                delay = self._backoff_seconds(attempt)
                logger.warning(
                    "Steam API network error (attempt %d/%d): %s; retrying in %.1fs",
                    attempt + 1,
                    self._max_retries + 1,
                    safe_err,
                    delay,
                )
                self._sleep(delay)
                continue

            if resp.status_code == 200:
                try:
                    data = resp.json()
                except ValueError as exc:
                    raise SteamApiError(
                        f"Steam API returned invalid JSON from {url}: {exc}",
                        status_code=resp.status_code,
                    ) from None
                if not isinstance(data, dict):
                    raise SteamApiError(
                        f"Expected JSON object from {url}, got {type(data).__name__}",
                        status_code=resp.status_code,
                    )
                if attempt == 0:
                    self._on_clean_success()
                headers = {str(k): str(v) for k, v in resp.headers.items()}
                return data, headers

            if resp.status_code == 429:
                self._on_rate_limited(attempt=attempt)
                if attempt == 0:
                    safe_headers = redact_secrets(str(dict(resp.headers)), self._api_key)
                    logger.warning("Steam API HTTP 429 headers from %s: %s", url, safe_headers)
                if not self._retry_on_429:
                    snippet = redact_secrets(resp.text[:300].strip(), self._api_key)
                    raise SteamApiError(
                        f"Steam API returned HTTP 429 from {url}: {snippet}",
                        status_code=429,
                    )

            if resp.status_code in _RETRYABLE_STATUS_CODES and attempt < self._max_retries:
                delay = self._backoff_seconds(attempt, resp.headers.get("Retry-After"))
                logger.warning(
                    "Steam API HTTP %d from %s (attempt %d/%d); retrying in %.1fs (pacing=%.2fs)",
                    resp.status_code,
                    url,
                    attempt + 1,
                    self._max_retries + 1,
                    delay,
                    self._current_interval,
                )
                self._sleep(delay)
                continue

            snippet = redact_secrets(resp.text[:300].strip(), self._api_key)
            if resp.status_code == 403:
                raise SteamApiError(
                    "Steam API returned HTTP 403 Forbidden (check STEAM_API_KEY validity).",
                    status_code=403,
                )
            raise SteamApiError(
                f"Steam API returned HTTP {resp.status_code} from {url}: {snippet}",
                status_code=resp.status_code,
            )

        safe_err = redact_secrets(str(last_error), self._api_key)
        raise SteamApiError(f"Steam API request failed: {safe_err}")
