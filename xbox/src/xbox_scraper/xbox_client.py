from __future__ import annotations

import base64
import json
import logging
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import requests

from xbox_scraper.config import Config
from xbox_scraper.parsers import parse_iso_ts

logger = logging.getLogger(__name__)

EMERALD_BROWSE_URL = "https://emerald.xboxservices.com/xboxcomfd/browse"
DISPLAY_CATALOG_URL = "https://displaycatalog.mp.microsoft.com/v7.0/products"
GAMEPASS_SIGLS_URL = "https://catalog.gamepass.com/sigls/v2"

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

# Verified live Microsoft Game Pass / EA Play catalog SIGL IDs.
SUBSCRIPTION_SIGLS: dict[str, tuple[str, str]] = {
    "gamepass_console": ("f6f1f99f-9b49-4ccd-b3bf-4d9767a77f5e", "GAME_PASS_CONSOLE"),
    "gamepass_pc": ("fdd9e2a7-0fee-49f6-ad69-4354098401ff", "GAME_PASS_PC"),
    "gamepass_all": ("29a81209-df6f-41fd-a528-2ae6b91f719c", "GAME_PASS_ALL"),
    "ea_play_console": ("b8900d09-a491-44cc-916e-32b5acae621b", "EA_PLAY"),
    "ea_play_pc": ("1d33fbb9-b895-4732-a8ca-a55c8b99fa2c", "EA_PLAY"),
}

RETRYABLE_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})


def encode_browse_filters(filters: dict[str, list[str]] | None = None) -> str:
    if not filters:
        return "e30="
    payload = {
        key: {"id": key, "choices": [{"id": choice} for choice in choices]}
        for key, choices in filters.items()
        if choices
    }
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return base64.b64encode(raw).decode("ascii")


def decode_continuation_token(encoded_ct: str | None) -> dict[str, Any]:
    if not encoded_ct:
        return {}
    try:
        padding = "=" * (-len(encoded_ct) % 4)
        decoded = base64.b64decode(encoded_ct + padding).decode("utf-8")
        data = json.loads(decoded)
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


class XboxClient:
    def __init__(self, config: Config, *, session: requests.Session | None = None) -> None:
        self.config = config
        self.session = session or requests.Session()
        self._last_request_at = 0.0
        self._cv_base = base64.b64encode(uuid.uuid4().bytes[:12]).decode("ascii").rstrip("=")
        self._cv_seq = 0

    def _next_cv(self) -> str:
        self._cv_seq += 1
        return f"{self._cv_base}.{self._cv_seq}"

    def _throttle(self) -> None:
        interval = self.config.request_interval_seconds
        if interval <= 0:
            return
        elapsed = time.monotonic() - self._last_request_at
        if elapsed < interval:
            time.sleep(interval - elapsed)

    def _request_json(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        req_headers = {"User-Agent": USER_AGENT}
        if headers:
            req_headers.update(headers)

        last_error: Exception | None = None
        for attempt in range(self.config.max_retries + 1):
            self._throttle()
            try:
                response = self.session.request(
                    method=method,
                    url=url,
                    params=params,
                    json=json_body,
                    headers=req_headers,
                    timeout=self.config.timeout_seconds,
                )
                self._last_request_at = time.monotonic()
                if response.status_code in RETRYABLE_STATUS_CODES:
                    raise requests.HTTPError(
                        f"HTTP {response.status_code} from {url}",
                        response=response,
                    )
                response.raise_for_status()
                return response.json()
            except (requests.RequestException, ValueError) as exc:
                self._last_request_at = time.monotonic()
                last_error = exc
                if attempt >= self.config.max_retries:
                    raise
                sleep_seconds = (2**attempt) * 2.0
                if isinstance(exc, requests.HTTPError) and exc.response is not None:
                    retry_after = exc.response.headers.get("Retry-After")
                    if retry_after and retry_after.isdigit():
                        sleep_seconds = max(sleep_seconds, float(retry_after))
                logger.warning(
                    "Transient Xbox API error (%s) on %s; retrying in %.1fs (%d/%d)",
                    type(exc).__name__,
                    url,
                    sleep_seconds,
                    attempt + 1,
                    self.config.max_retries,
                )
                time.sleep(sleep_seconds)
        raise RuntimeError(f"Xbox request failed after retries: {last_error}")

    def fetch_browse_page(
        self,
        *,
        filters: dict[str, list[str]] | None = None,
        encoded_ct: str | None = None,
        return_filters: bool = False,
    ) -> dict[str, Any]:
        body: dict[str, Any] = {
            "ChannelKeyToBeUsedInResponse": "BROWSE_",
            "Filters": encode_browse_filters(filters),
            "ReturnFilters": return_filters,
        }
        if encoded_ct:
            body["EncodedCT"] = encoded_ct

        headers = {
            "Content-Type": "application/json",
            "x-ms-api-version": "1.1",
            "ms-cv": self._next_cv(),
        }
        return self._request_json(
            "POST",
            EMERALD_BROWSE_URL,
            params={"locale": self.config.language},
            json_body=body,
            headers=headers,
        )

    def discover_browse_products(
        self,
        *,
        mode: str = "daily",
        lookback_days: int | None = None,
        max_pages: int | None = None,
        now: datetime | None = None,
    ) -> dict[str, str | None]:
        if mode not in ("daily", "full"):
            raise ValueError(f"Unsupported discovery mode: {mode!r} (expected 'daily' or 'full')")

        ref_now = now or datetime.now(timezone.utc)
        effective_lookback = lookback_days if lookback_days is not None else self.config.daily_lookback_days
        cutoff = ref_now - timedelta(days=effective_lookback)
        page_limit = max_pages if max_pages is not None else (
            self.config.daily_max_pages if mode == "daily" else None
        )
        filters = {"orderby": ["ReleaseDate desc"]} if mode == "daily" else None

        discovered: dict[str, str | None] = {}
        encoded_ct: str | None = None
        seen_tokens: set[str] = set()
        page_num = 0

        while True:
            page_num += 1
            data = self.fetch_browse_page(
                filters=filters,
                encoded_ct=encoded_ct,
                return_filters=False,
            )
            channel = (data.get("channels") or {}).get("BROWSE_") or {}
            channel_products = channel.get("products") or []
            summaries = data.get("productSummaries") or []
            summary_by_id = {
                str(s["productId"]).strip().upper(): s
                for s in summaries
                if s.get("productId")
            }

            page_ids: list[str] = []
            for entry in channel_products:
                pid = str(entry.get("productId") or "").strip().upper()
                if pid:
                    page_ids.append(pid)
            for pid in summary_by_id:
                if pid not in page_ids:
                    page_ids.append(pid)

            for pid in page_ids:
                title = (summary_by_id.get(pid) or {}).get("title")
                if pid not in discovered or (title and not discovered[pid]):
                    discovered[pid] = title

            if page_num == 1 or page_num % 50 == 0:
                logger.info(
                    "Browse (%s) page %d: total_items=%s cumulative_unique=%d",
                    mode,
                    page_num,
                    channel.get("totalItems"),
                    len(discovered),
                )

            if not page_ids:
                break

            if mode == "daily":
                # ReleaseDate desc places TBA (null) and upcoming titles first, then newest releases.
                # Stop once every product with a real release date on this page is older than cutoff.
                page_dates = [
                    parse_iso_ts((summary_by_id.get(pid) or {}).get("releaseDate"))
                    for pid in page_ids
                ]
                valid_dates = [dt for dt in page_dates if dt is not None]
                if valid_dates and all(dt < cutoff for dt in valid_dates):
                    logger.info(
                        "Browse (daily) reached lookback cutoff (%s) on page %d; stopping.",
                        cutoff.date().isoformat(),
                        page_num,
                    )
                    break

            if page_limit is not None and page_num >= page_limit:
                logger.info("Browse (%s) reached page limit (%d); stopping.", mode, page_limit)
                break

            next_ct = channel.get("encodedCT")
            if not next_ct or next_ct in seen_tokens:
                break
            ct_info = decode_continuation_token(next_ct)
            if ct_info and not ct_info.get("HasMore", True):
                break
            seen_tokens.add(next_ct)
            encoded_ct = next_ct

        return discovered

    def fetch_sigl_ids(self, sigl_id: str) -> list[str]:
        data = self._request_json(
            "GET",
            GAMEPASS_SIGLS_URL,
            params={
                "id": sigl_id,
                "language": self.config.language.lower(),
                "market": self.config.market,
            },
        )
        if not isinstance(data, list):
            return []
        ids: list[str] = []
        for entry in data:
            if isinstance(entry, dict) and entry.get("id") and "siglId" not in entry:
                pid = str(entry["id"]).strip().upper()
                if pid:
                    ids.append(pid)
        return list(dict.fromkeys(ids))

    def fetch_subscription_sigls(self) -> dict[str, set[str]]:
        """Returns mapping of product_id -> set of subscription brand names from live SIGLs."""
        brands_by_product: dict[str, set[str]] = {}
        for feed_name, (sigl_id, brand) in SUBSCRIPTION_SIGLS.items():
            try:
                ids = self.fetch_sigl_ids(sigl_id)
            except Exception as exc:
                logger.warning("Failed to fetch SIGL %s (%s): %s", feed_name, sigl_id, exc)
                continue
            logger.info("SIGL %s (%s): %d product(s)", feed_name, brand, len(ids))
            for pid in ids:
                brands_by_product.setdefault(pid, set()).add(brand)
        return brands_by_product

    def fetch_products_batch(self, product_ids: list[str]) -> list[dict[str, Any]]:
        cleaned = [str(pid).strip().upper() for pid in product_ids if str(pid).strip()]
        if not cleaned:
            return []
        data = self._request_json(
            "GET",
            DISPLAY_CATALOG_URL,
            params={
                "bigIds": ",".join(cleaned),
                "market": self.config.market,
                "languages": self.config.language,
                "MS-CV": self._next_cv(),
            },
        )
        if not isinstance(data, dict):
            return []
        products = data.get("Products") or []
        return products if isinstance(products, list) else []
