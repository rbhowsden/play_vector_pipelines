"""Shared PlayStation Network HTTP client (PSNAWP) with pacing, retries, and secret redaction."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import time
from pathlib import Path
from typing import Any

import requests
from psnawp_api import PSNAWP
from psnawp_api.core.psnawp_exceptions import (
    PSNAWPServerError,
    PSNAWPTooManyRequestsError,
    PSNAWPUnauthorizedError,
)
from pyrate_limiter.abstracts.rate import Rate

logger = logging.getLogger(__name__)

_NPSSO_RE = re.compile(r"(npsso=)([^&\s;'\"`]+)", re.IGNORECASE)
_BEARER_RE = re.compile(r"(Bearer\s+)([A-Za-z0-9._\-]+)", re.IGNORECASE)
DEFAULT_TOKEN_CACHE = Path(__file__).resolve().parents[1] / ".psn_token.json"
TOKEN_REFRESH_BUFFER_SECONDS = 120.0


def _npsso_hash(npsso: str) -> str:
    return hashlib.sha256(npsso.encode("utf-8")).hexdigest()


def _resolve_token_cache_path(token_cache_path: Path | str | None) -> Path | None:
    if token_cache_path is not None:
        raw = str(token_cache_path).strip()
        return Path(raw) if raw and raw.lower() != "none" else None
    env_val = os.getenv("PSN_TOKEN_CACHE")
    if env_val is not None:
        raw = env_val.strip()
        return Path(raw) if raw and raw.lower() != "none" else None
    return DEFAULT_TOKEN_CACHE


def load_cached_token(path: Path | None, npsso: str) -> dict[str, Any] | None:
    if path is None or not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if data.get("npsso_sha256") != _npsso_hash(npsso):
            return None
        tok = data.get("token_response")
        if not isinstance(tok, dict) or not tok.get("refresh_token"):
            return None
        ref_exp = tok.get("refresh_token_expires_at")
        if ref_exp is not None and float(ref_exp) <= time.time() + 60:
            return None
        return tok
    except Exception as exc:
        logger.warning("Ignoring unreadable PSN token cache %s: %s", path, exc)
        return None


def save_cached_token(path: Path | None, npsso: str, token_response: dict[str, Any] | None) -> None:
    if path is None or not token_response or not token_response.get("access_token"):
        return
    try:
        payload = {"npsso_sha256": _npsso_hash(npsso), "token_response": dict(token_response)}
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
        os.replace(tmp, path)
    except OSError as exc:
        logger.warning("Could not save PSN token cache %s: %s", path, exc)


def redact_secrets(text: str, secret: str | None = None) -> str:
    redacted = _NPSSO_RE.sub(r"\1REDACTED", text)
    redacted = _BEARER_RE.sub(r"\1REDACTED", redacted)
    return redacted.replace(secret, "REDACTED") if secret else redacted


def load_npsso() -> str:
    value = os.environ.get("PSN_NPSSO", "").strip()
    if value:
        return value
    # Local Windows convenience fallback when PSN_NPSSO is stored in user env registry.
    if os.name == "nt":
        try:
            import winreg

            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as key:
                reg_val, _ = winreg.QueryValueEx(key, "PSN_NPSSO")
                if isinstance(reg_val, str) and reg_val.strip():
                    return reg_val.strip()
        except OSError:
            pass
    raise RuntimeError(
        "PSN_NPSSO is not set. Sign in at playstation.com, fetch "
        "https://ca.account.sony.com/api/v1/ssocookie, and set PSN_NPSSO."
    )


class PsnApiError(RuntimeError):
    def __init__(self, message: str, *, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


class PsnHttpClient:
    """Authenticated PSN GET client backed by PSNAWP with polite pacing and transient retries."""

    def __init__(
        self,
        npsso: str,
        *,
        country: str = "US",
        language: str = "en-US",
        min_interval_seconds: float = 3.0,
        timeout_seconds: float = 30.0,
        max_retries: int = 3,
        base_backoff_seconds: float = 3.0,
        token_cache_path: Path | str | None = None,
        authenticator: Any | None = None,
        sleep_fn=time.sleep,
    ) -> None:
        self._npsso = npsso
        self._timeout = timeout_seconds
        self._max_retries = max_retries
        self._base_backoff = base_backoff_seconds
        self._sleep = sleep_fn
        self._token_cache_path = None if authenticator is not None else _resolve_token_cache_path(token_cache_path)
        self._last_saved_access_token: str | None = None
        if authenticator is not None:
            self.psnawp = None
            self._authenticator = authenticator
        else:
            cached = load_cached_token(self._token_cache_path, npsso)
            if cached is not None:
                self._last_saved_access_token = cached.get("access_token")
                logger.debug("Reusing cached PSN OAuth token from %s", self._token_cache_path)
            interval_ms = max(100, int(round(min_interval_seconds * 1000)))
            self.psnawp = PSNAWP(
                npsso,
                headers={
                    "Country": country,
                    "Accept-Language": f"{language},en;q=0.9",
                },
                rate_limit=Rate(1, interval_ms),
                token_response=cached,
            )
            self._authenticator = self.psnawp.authenticator

    def _persist_token_if_changed(self) -> None:
        if self._token_cache_path is None:
            return
        tok = getattr(self._authenticator, "token_response", None)
        if not isinstance(tok, dict):
            return
        access = tok.get("access_token")
        if access and access != self._last_saved_access_token:
            save_cached_token(self._token_cache_path, self._npsso, tok)
            self._last_saved_access_token = access

    def _ensure_fresh_access_token(self, *, force: bool = False) -> bool:
        """Refresh the PSN access token proactively before expiry (or forcefully after a 401)."""
        tok = getattr(self._authenticator, "token_response", None)
        if not isinstance(tok, dict) or not tok.get("refresh_token"):
            return False
        ref_exp = tok.get("refresh_token_expires_at")
        if ref_exp is not None and float(ref_exp) <= time.time() + 60:
            return False
        acc_exp = tok.get("access_token_expires_at")
        needs_refresh = force or (
            acc_exp is not None and float(acc_exp) <= time.time() + TOKEN_REFRESH_BUFFER_SECONDS
        )
        if not needs_refresh:
            return False
        tok["access_token_expires_at"] = 0.0
        self._authenticator.fetch_access_token_from_refresh()
        self._persist_token_if_changed()
        return True

    def __enter__(self) -> PsnHttpClient:
        return self

    def __exit__(self, *_: object) -> None:
        self._persist_token_if_changed()
        return None

    def get_json(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        last_err: Exception | None = None
        refreshed_on_401 = False
        attempt = 0
        while attempt <= self._max_retries:
            try:
                self._ensure_fresh_access_token()
                resp = self._authenticator.get(
                    url=url,
                    params=params,
                    headers=dict(headers) if headers else {},
                    timeout=self._timeout,
                )
                self._persist_token_if_changed()
                return resp.json()
            except PSNAWPUnauthorizedError:
                if not refreshed_on_401 and self._ensure_fresh_access_token(force=True):
                    refreshed_on_401 = True
                    logger.info("Refreshed PSN access token after 401 on %s; retrying once.", url)
                    continue
                raise
            except (PSNAWPTooManyRequestsError, PSNAWPServerError, requests.RequestException) as exc:
                last_err = exc
                safe = redact_secrets(str(exc), self._npsso)
                if attempt >= self._max_retries:
                    status = 429 if isinstance(exc, PSNAWPTooManyRequestsError) else None
                    raise PsnApiError(
                        f"PSN API error after {attempt + 1} attempts ({type(exc).__name__}): {safe}",
                        status_code=status,
                    ) from None
                delay = (2**attempt) * self._base_backoff
                logger.warning(
                    "Transient PSN error (%s) on %s (attempt %d/%d): %s; retrying in %.1fs",
                    type(exc).__name__,
                    url,
                    attempt + 1,
                    self._max_retries + 1,
                    safe,
                    delay,
                )
                self._sleep(delay)
                attempt += 1
        raise PsnApiError(f"PSN API request failed: {redact_secrets(str(last_err), self._npsso)}")
