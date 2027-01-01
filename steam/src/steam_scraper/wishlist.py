"""Keyless client for Steam's `IWishlistService/GetWishlist/v1` endpoint.

Uses the `X-eresult` HTTP response header to distinguish genuinely empty public
wishlists (`X-eresult: 1`, `{"response": {}}`) from private profiles / private
Game Details (`X-eresult: 15`, `{"response": {}}`) in a single keyless request.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

from .http_client import SteamApiError, SteamHttpClient

logger = logging.getLogger(__name__)

GET_WISHLIST_URL = "https://api.steampowered.com/IWishlistService/GetWishlist/v1/"
SCOPE_PROBE_URL = "https://api.steampowered.com/ISteamChartsService/GetMostPlayedGames/v1/"

ERESULT_OK = 1
ERESULT_ACCESS_DENIED = 15
ERESULT_RATE_LIMIT_EXCEEDED = 84


@dataclass(frozen=True)
class WishlistItemRecord:
    """Single wishlisted app entry from `IWishlistService/GetWishlist/v1`."""

    steamid: str
    appid: int
    priority: int
    date_added_unix: int | None


@dataclass(frozen=True)
class WishlistResult:
    """Normalized wishlist response distinguishing public-empty (`eresult=1`) from private (`eresult=15`)."""

    steamid: str
    is_public: bool
    eresult: int
    item_count: int
    items: list[WishlistItemRecord]


def _opt_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _opt_positive_int(val: Any) -> int | None:
    parsed = _opt_int(val)
    if parsed is None or parsed <= 0:
        return None
    return parsed


def _parse_eresult(headers: dict[str, str]) -> int | None:
    """Extract case-insensitive `X-eresult` integer header from a Steam API response."""
    for k, v in headers.items():
        if k.lower() == "x-eresult":
            return _opt_int(v)
    return None


def parse_wishlist_item(steamid: str, raw: dict[str, Any]) -> WishlistItemRecord:
    """Normalize a single wishlist item entry."""
    appid = _opt_int(raw.get("appid"))
    if appid is None:
        raise SteamApiError(f"Wishlist item missing appid for steamid={steamid}")
    return WishlistItemRecord(
        steamid=str(steamid).strip(),
        appid=appid,
        priority=_opt_int(raw.get("priority")) or 0,
        date_added_unix=_opt_positive_int(raw.get("date_added")),
    )


class WishlistClient:
    """Keyless client wrapping `IWishlistService/GetWishlist/v1` + scope probe."""

    def __init__(self, http_client: SteamHttpClient) -> None:
        self._http = http_client

    def fetch_wishlist(self, steamid: str) -> WishlistResult:
        """Fetch a user's full wishlist (unpaginated, keyless).

        Steam returns HTTP 200 `{"response": {}}` for BOTH private Game Details and
        genuinely empty public wishlists. We inspect the `X-eresult` response header:
          - `1` (`k_EResultOK`): public Game Details (`items` may be empty -> 0 wishlisted games).
          - `15` (`k_EResultAccessDenied`): private profile or private Game Details.
          - `84` (`k_EResultRateLimitExceeded`): raises `SteamApiError(status_code=429)`.
          - anything else (or missing header on an empty response): raises `SteamApiError`
            so transient errors or soft-throttling are never misclassified as private.
        """
        sid = str(steamid).strip()
        if not sid:
            raise ValueError("steamid must be non-empty")

        payload, headers = self._http.get_json_with_headers(
            GET_WISHLIST_URL,
            params={"steamid": sid},
            include_key=False,
        )
        response = payload.get("response")
        if not isinstance(response, dict):
            raise SteamApiError(f"Unexpected GetWishlist response for steamid={sid}")

        eresult = _parse_eresult(headers)
        if eresult == ERESULT_RATE_LIMIT_EXCEEDED:
            raise SteamApiError(
                f"Steam GetWishlist rate limit exceeded (X-eresult=84) for steamid={sid}",
                status_code=429,
            )

        if eresult == ERESULT_ACCESS_DENIED:
            return WishlistResult(
                steamid=sid,
                is_public=False,
                eresult=ERESULT_ACCESS_DENIED,
                item_count=0,
                items=[],
            )

        raw_items = response.get("items")
        if eresult == ERESULT_OK:
            if raw_items is None:
                return WishlistResult(
                    steamid=sid,
                    is_public=True,
                    eresult=ERESULT_OK,
                    item_count=0,
                    items=[],
                )
            if not isinstance(raw_items, list):
                raise SteamApiError(f"Unexpected GetWishlist 'items' field for steamid={sid}")
            items = [parse_wishlist_item(sid, item) for item in raw_items if isinstance(item, dict)]
            return WishlistResult(
                steamid=sid,
                is_public=True,
                eresult=ERESULT_OK,
                item_count=len(items),
                items=items,
            )

        # Fallback only if header was somehow stripped by a proxy AND actual items arrived.
        if eresult is None and isinstance(raw_items, list) and len(raw_items) > 0:
            items = [parse_wishlist_item(sid, item) for item in raw_items if isinstance(item, dict)]
            return WishlistResult(
                steamid=sid,
                is_public=True,
                eresult=ERESULT_OK,
                item_count=len(items),
                items=items,
            )

        raise SteamApiError(
            f"Ambiguous GetWishlist response for steamid={sid}: X-eresult={eresult!r}, keys={list(response.keys())}"
        )

    def probe_scope_keyless(self) -> int:
        """Fire a single keyless call to `GetMostPlayedGames/v1` to test IP-wide vs endpoint-only throttling.

        Returns HTTP status code (`200` on success, or `exc.status_code` / `0` on failure).
        """
        try:
            self._http.get_json_with_headers(SCOPE_PROBE_URL, include_key=False)
            return 200
        except SteamApiError as exc:
            return int(exc.status_code) if exc.status_code is not None else 0
