"""Client for Steam's `IUserReviewsService/GetAppReviews/v1` endpoint."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import Any, Sequence

from .http_client import SteamApiError, SteamHttpClient

logger = logging.getLogger(__name__)

GET_APP_REVIEWS_URL = "https://api.steampowered.com/IUserReviewsService/GetAppReviews/v1/"

FILTER_HELPFUL = 0
FILTER_RECENT = 1
FILTER_UPDATED = 2
FILTER_FUNNY = 3

# EUserReviewsPurchaseType (verified live: 0 = Steam paid only, 1 = All including F2P & keys, 2 = Non-Steam/F2P)
PURCHASE_TYPE_STEAM_ONLY = 0
PURCHASE_TYPE_ALL = 1
PURCHASE_TYPE_NON_STEAM = 2


@dataclass(frozen=True)
class ReviewRecord:
    """Normalized Steam user review split logically into core fields + query-time metrics."""

    # Core fields (`steam_reviews`)
    recommendationid: str
    appid: int
    author_steamid: str
    language: str
    review: str | None
    voted_up: bool
    timestamp_created_unix: int
    timestamp_updated_unix: int
    playtime_at_review: int | None
    steam_purchase: bool
    received_for_free: bool
    written_during_early_access: bool
    refunded: bool

    # Disposable query-time fields (`steam_review_metrics`)
    votes_up: int
    votes_funny: int
    weighted_vote_score: float | None
    comment_count: int
    primarily_steam_deck: bool
    author_num_reviews: int | None
    author_playtime_forever: int | None
    author_playtime_last_two_weeks: int | None
    author_last_played_unix: int | None


@dataclass(frozen=True)
class ReviewPage:
    """Single page returned by `IUserReviewsService/GetAppReviews/v1`."""

    appid: int
    reviews: list[ReviewRecord]
    next_cursor: str | None
    total_matching: int | None


def _opt_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _opt_float(val: Any) -> float | None:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def parse_review(appid: int, raw: dict[str, Any]) -> ReviewRecord:
    """Normalize a single review object from `GetAppReviews`."""
    rec_id = str(raw.get("recommendationid") or "").strip()
    if not rec_id:
        raise SteamApiError(f"Review missing recommendationid for appid={appid}")

    author = raw.get("author") or {}
    author_steamid = str(author.get("steamid") or "").strip()

    ts_created = int(raw.get("timestamp_created") or 0)
    ts_updated = int(raw.get("timestamp_updated") or ts_created)

    raw_text = raw.get("review")
    review_text = str(raw_text) if raw_text is not None else None

    last_played = _opt_int(author.get("last_played"))
    if last_played is not None and last_played <= 0:
        last_played = None

    return ReviewRecord(
        recommendationid=rec_id,
        appid=int(appid),
        author_steamid=author_steamid,
        language=str(raw.get("language") or "unknown"),
        review=review_text,
        voted_up=bool(raw.get("voted_up", False)),
        timestamp_created_unix=ts_created,
        timestamp_updated_unix=ts_updated,
        playtime_at_review=_opt_int(author.get("playtime_at_review")),
        steam_purchase=bool(raw.get("steam_purchase", False)),
        received_for_free=bool(raw.get("received_for_free", False)),
        written_during_early_access=bool(raw.get("written_during_early_access", False)),
        refunded=bool(raw.get("refunded", False)),
        votes_up=int(raw.get("votes_up") or 0),
        votes_funny=int(raw.get("votes_funny") or 0),
        weighted_vote_score=_opt_float(raw.get("weighted_vote_score")),
        comment_count=int(raw.get("comment_count") or 0),
        primarily_steam_deck=bool(raw.get("primarily_steam_deck", False)),
        author_num_reviews=_opt_int(author.get("num_reviews")),
        author_playtime_forever=_opt_int(author.get("playtime_forever")),
        author_playtime_last_two_weeks=_opt_int(author.get("playtime_last_two_weeks")),
        author_last_played_unix=last_played,
    )


class ReviewsClient:
    """Paginated client for `IUserReviewsService/GetAppReviews/v1`."""

    def __init__(
        self,
        http_client: SteamHttpClient,
        *,
        languages: Sequence[str] = ("all",),
        num_per_page: int = 100,
        purchase_type: int = PURCHASE_TYPE_ALL,
        include_key: bool = False,
    ) -> None:
        if not (1 <= num_per_page <= 100):
            raise ValueError("num_per_page must be between 1 and 100.")
        self._http = http_client
        self._languages = list(languages)
        self._num_per_page = num_per_page
        self._purchase_type = int(purchase_type)
        self._include_key = bool(include_key)

    def fetch_page(
        self,
        appid: int,
        *,
        cursor: str = "*",
        filter_mode: int = FILTER_UPDATED,
        num_per_page: int | None = None,
        purchase_type: int | None = None,
    ) -> ReviewPage:
        """Fetch one page of reviews (up to 100) for a single App ID."""
        payload = {
            "appid": int(appid),
            "filter": int(filter_mode),
            "purchase_type": self._purchase_type if purchase_type is None else int(purchase_type),
            "languages": self._languages,
            "num_per_page": int(num_per_page or self._num_per_page),
            "cursor": cursor or "*",
        }

        data = self._http.get_json(
            GET_APP_REVIEWS_URL,
            params={"input_json": json.dumps(payload, separators=(",", ":"))},
            include_key=self._include_key,
        )
        response = data.get("response")
        if not isinstance(response, dict):
            raise SteamApiError(f"Unexpected GetAppReviews response structure: {list(data.keys())}")

        raw_reviews = response.get("reviews") or []
        reviews = [parse_review(appid, item) for item in raw_reviews if isinstance(item, dict)]

        total_matching = _opt_int(response.get("total_matching"))
        next_cursor_raw = response.get("cursor")
        next_cursor = str(next_cursor_raw).strip() if next_cursor_raw else None
        if (
            not reviews
            or next_cursor == cursor
            or (cursor == "*" and total_matching is not None and total_matching > 0 and len(reviews) >= total_matching)
        ):
            next_cursor = None

        return ReviewPage(
            appid=int(appid),
            reviews=reviews,
            next_cursor=next_cursor,
            total_matching=total_matching,
        )
