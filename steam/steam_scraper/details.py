"""Batched metadata client for Steam's `IStoreBrowseService/GetItems/v1`."""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import dataclass
from typing import Any, Sequence

from .http_client import SteamApiError, SteamHttpClient

logger = logging.getLogger(__name__)

GET_ITEMS_URL = "https://api.steampowered.com/IStoreBrowseService/GetItems/v1/"
IMAGE_CDN_BASE = "https://shared.fastly.steamstatic.com/store_item_assets/"
VIDEO_CDN_BASE = "https://video.fastly.steamstatic.com/store_trailers/"


@dataclass(frozen=True)
class AppDetailRecord:
    """Normalized full metadata row for a single Steam app."""

    appid: int
    fetch_success_code: int
    visible: bool
    name: str | None
    item_type: int | None
    app_type_code: int | None
    store_url_path: str | None
    short_description: str | None
    full_description_bbcode: str | None
    is_free: bool
    final_price_cents: int | None
    original_price_cents: int | None
    discount_pct: int | None
    formatted_final_price: str | None
    release_date_unix: int | None
    original_steam_release_date_unix: int | None
    original_release_date_unix: int | None
    is_coming_soon: bool
    is_early_access: bool
    custom_release_date_message: str | None
    review_count: int | None
    review_pct: int | None
    review_score: int | None
    review_score_label: str | None
    english_review_count: int | None
    english_review_pct: int | None
    developers: list[str]
    publishers: list[str]
    franchises: list[str]
    tag_ids: list[int]
    tag_weights_json: str
    player_category_ids: list[int]
    feature_category_ids: list[int]
    controller_category_ids: list[int]
    windows: bool
    mac: bool
    linux: bool
    vr_supported: bool
    steam_deck_compat: int | None
    steam_os_compat: int | None
    content_rating: str | None
    content_descriptors: list[str]
    required_age: int | None
    supported_languages_count: int
    full_audio_languages_count: int
    header_image_url: str | None
    cover_image_url: str | None
    cover_image_2x_url: str | None
    main_capsule_url: str | None
    library_hero_url: str | None
    assets_last_modified_unix: int | None
    screenshot_urls: list[str]
    screenshot_thumb_urls: list[str]
    trailer_micro_urls: list[str]
    trailer_hls_urls: list[str]
    links_json: str
    content_hash: str
    raw_json: str


def _opt_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _opt_pos_int(val: Any) -> int | None:
    parsed = _opt_int(val)
    if parsed is None or parsed <= 0:
        return None
    return parsed


def _opt_str(val: Any) -> str | None:
    if val is None:
        return None
    text = str(val).strip()
    return text if text else None


def _build_asset_url(url_format: str | None, filename: str | None) -> str | None:
    if not url_format or not filename:
        return None
    relative = url_format.replace("${FILENAME}", filename).lstrip("/")
    return f"{IMAGE_CDN_BASE}{relative}"


def _to_screenshot_thumb_url(full_url: str) -> str:
    """Convert `.../ss_<hash>.jpg?t=...` into Steam's smaller `.600x338.jpg` CDN variant."""
    base, sep, query = full_url.partition("?")
    if base.lower().endswith(".jpg"):
        thumb = f"{base[:-4]}.600x338.jpg"
        return f"{thumb}{sep}{query}" if sep else thumb
    return full_url


def _extract_screenshots(screenshots_obj: dict[str, Any]) -> tuple[list[str], list[str]]:
    full_urls: list[str] = []
    thumb_urls: list[str] = []
    seen: set[str] = set()
    for bucket in ("all_ages_screenshots", "mature_content_screenshots"):
        entries = screenshots_obj.get(bucket) or []
        for entry in entries:
            filename = _opt_str(entry.get("filename")) if isinstance(entry, dict) else None
            if not filename:
                continue
            url = f"{IMAGE_CDN_BASE}{filename.lstrip('/')}"
            if url in seen:
                continue
            seen.add(url)
            full_urls.append(url)
            thumb_urls.append(_to_screenshot_thumb_url(url))
    return full_urls, thumb_urls


def _extract_trailers(trailers_obj: dict[str, Any]) -> tuple[list[str], list[str]]:
    micro_urls: list[str] = []
    hls_urls: list[str] = []
    seen_micro: set[str] = set()
    seen_hls: set[str] = set()

    for bucket in ("highlights", "other_trailers"):
        entries = trailers_obj.get(bucket) or []
        for trailer in entries:
            if not isinstance(trailer, dict):
                continue
            # Prefer MP4 microtrailer if present; fall back to first available format.
            micros = trailer.get("microtrailer") or []
            chosen_micro = None
            for m in micros:
                if isinstance(m, dict) and m.get("type") == "video/mp4" and m.get("filename"):
                    chosen_micro = str(m["filename"])
                    break
            if chosen_micro is None:
                for m in micros:
                    if isinstance(m, dict) and m.get("filename"):
                        chosen_micro = str(m["filename"])
                        break
            if chosen_micro:
                m_url = f"{VIDEO_CDN_BASE}{chosen_micro.lstrip('/')}"
                if m_url not in seen_micro:
                    seen_micro.add(m_url)
                    micro_urls.append(m_url)

            for adaptive in trailer.get("adaptive_trailers") or []:
                if (
                    isinstance(adaptive, dict)
                    and adaptive.get("encoding") == "hls_h264"
                    and adaptive.get("cdn_path")
                ):
                    h_url = f"{VIDEO_CDN_BASE}{str(adaptive['cdn_path']).lstrip('/')}"
                    if h_url not in seen_hls:
                        seen_hls.add(h_url)
                        hls_urls.append(h_url)
    return micro_urls, hls_urls


def parse_store_item(item: dict[str, Any]) -> AppDetailRecord:
    """Normalize one `store_items[]` dict from `IStoreBrowseService/GetItems/v1`."""
    appid = _opt_int(item.get("appid")) or _opt_int(item.get("id"))
    if appid is None:
        raise SteamApiError(f"Store item missing both 'appid' and 'id': {list(item.keys())}")

    basic = item.get("basic_info") or {}
    release = item.get("release") or {}
    reviews = item.get("reviews") or {}
    summary_all = reviews.get("summary_filtered") or {}
    summary_lang = reviews.get("summary_language_specific") or {}
    best_opt = item.get("best_purchase_option") or {}
    categories = item.get("categories") or {}
    platforms = item.get("platforms") or {}
    vr_support = platforms.get("vr_support") or {}
    rating = item.get("game_rating") or {}
    assets = item.get("assets") or {}
    asset_fmt = _opt_str(assets.get("asset_url_format"))

    developers = [str(d["name"]) for d in (basic.get("developers") or []) if isinstance(d, dict) and d.get("name")]
    publishers = [str(p["name"]) for p in (basic.get("publishers") or []) if isinstance(p, dict) and p.get("name")]
    franchises = [str(f["name"]) for f in (basic.get("franchises") or []) if isinstance(f, dict) and f.get("name")]

    raw_tags = item.get("tags") or []
    tag_weights = [
        {"tagid": int(t["tagid"]), "weight": int(t.get("weight") or 0)}
        for t in raw_tags
        if isinstance(t, dict) and t.get("tagid") is not None
    ]
    tag_ids = [t["tagid"] for t in tag_weights] or [int(tid) for tid in (item.get("tagids") or [])]
    tag_weights_json = json.dumps(tag_weights, separators=(",", ":"))

    player_cat_ids = [int(c) for c in (categories.get("supported_player_categoryids") or [])]
    feature_cat_ids = [int(c) for c in (categories.get("feature_categoryids") or [])]
    controller_cat_ids = [int(c) for c in (categories.get("controller_categoryids") or [])]

    langs = item.get("supported_languages") or []
    supported_langs_count = sum(1 for lang in langs if isinstance(lang, dict) and lang.get("supported"))
    full_audio_langs_count = sum(1 for lang in langs if isinstance(lang, dict) and lang.get("full_audio"))

    screenshot_urls, screenshot_thumb_urls = _extract_screenshots(item.get("screenshots") or {})
    trailer_micro_urls, trailer_hls_urls = _extract_trailers(item.get("trailers") or {})

    links_json = json.dumps(item.get("links") or [], separators=(",", ":"))
    raw_json = json.dumps(item, separators=(",", ":"), ensure_ascii=False)

    final_price_cents = _opt_int(best_opt.get("final_price_in_cents"))
    original_price_cents = _opt_int(best_opt.get("original_price_in_cents"))
    if original_price_cents is None and final_price_cents is not None:
        original_price_cents = final_price_cents
    discount_pct = _opt_int(best_opt.get("discount_pct"))

    fetch_success_code = int(item.get("success") or 0)
    visible = bool(item.get("visible", False))
    name = _opt_str(item.get("name"))
    short_description = _opt_str(basic.get("short_description"))
    is_free = bool(item.get("is_free", False))
    release_date_unix = _opt_pos_int(release.get("steam_release_date"))
    orig_steam_release_unix = _opt_pos_int(release.get("original_steam_release_date"))
    orig_release_unix = _opt_pos_int(release.get("original_release_date"))
    is_coming_soon = bool(release.get("is_coming_soon", False))
    is_early_access = bool(release.get("is_early_access", False))
    review_count = _opt_int(summary_all.get("review_count"))
    review_pct = _opt_int(summary_all.get("percent_positive"))
    review_score = _opt_int(summary_all.get("review_score"))
    steam_deck_compat = _opt_int(platforms.get("steam_deck_compat_category"))
    assets_last_modified_unix = _opt_pos_int(assets.get("last_modified"))

    # Stable hash over tracked history fields so we only append history snapshots when state changes.
    hash_payload = {
        "fetch_success_code": fetch_success_code,
        "visible": visible,
        "name": name,
        "is_free": is_free,
        "final_price_cents": final_price_cents,
        "original_price_cents": original_price_cents,
        "discount_pct": discount_pct,
        "release_date_unix": release_date_unix,
        "is_coming_soon": is_coming_soon,
        "is_early_access": is_early_access,
        "review_count": review_count,
        "review_pct": review_pct,
        "review_score": review_score,
        "tag_ids": tag_ids,
        "tag_weights_json": tag_weights_json,
        "steam_deck_compat": steam_deck_compat,
        "assets_last_modified_unix": assets_last_modified_unix,
        "short_description": short_description,
    }
    content_hash = hashlib.sha256(
        json.dumps(hash_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()

    return AppDetailRecord(
        appid=appid,
        fetch_success_code=fetch_success_code,
        visible=visible,
        name=name,
        item_type=_opt_int(item.get("item_type")),
        app_type_code=_opt_int(item.get("type")),
        store_url_path=_opt_str(item.get("store_url_path")),
        short_description=short_description,
        full_description_bbcode=_opt_str(item.get("full_description_bbcode")),
        is_free=is_free,
        final_price_cents=final_price_cents,
        original_price_cents=original_price_cents,
        discount_pct=discount_pct,
        formatted_final_price=_opt_str(best_opt.get("formatted_final_price")),
        release_date_unix=release_date_unix,
        original_steam_release_date_unix=orig_steam_release_unix,
        original_release_date_unix=orig_release_unix,
        is_coming_soon=is_coming_soon,
        is_early_access=is_early_access,
        custom_release_date_message=_opt_str(release.get("custom_release_date_message")),
        review_count=review_count,
        review_pct=review_pct,
        review_score=review_score,
        review_score_label=_opt_str(summary_all.get("review_score_label")),
        english_review_count=_opt_int(summary_lang.get("review_count")),
        english_review_pct=_opt_int(summary_lang.get("percent_positive")),
        developers=developers,
        publishers=publishers,
        franchises=franchises,
        tag_ids=tag_ids,
        tag_weights_json=tag_weights_json,
        player_category_ids=player_cat_ids,
        feature_category_ids=feature_cat_ids,
        controller_category_ids=controller_cat_ids,
        windows=bool(platforms.get("windows", False)),
        mac=bool(platforms.get("mac", False)),
        linux=bool(platforms.get("linux", False)),
        vr_supported=bool(vr_support and any(vr_support.values())),
        steam_deck_compat=steam_deck_compat,
        steam_os_compat=_opt_int(platforms.get("steam_os_compat_category")),
        content_rating=_opt_str(rating.get("rating")),
        content_descriptors=[str(d) for d in (rating.get("descriptors") or []) if d],
        required_age=_opt_int(rating.get("required_age")),
        supported_languages_count=supported_langs_count,
        full_audio_languages_count=full_audio_langs_count,
        header_image_url=_build_asset_url(asset_fmt, _opt_str(assets.get("header"))),
        cover_image_url=_build_asset_url(asset_fmt, _opt_str(assets.get("library_capsule"))),
        cover_image_2x_url=_build_asset_url(asset_fmt, _opt_str(assets.get("library_capsule_2x"))),
        main_capsule_url=_build_asset_url(asset_fmt, _opt_str(assets.get("main_capsule"))),
        library_hero_url=_build_asset_url(asset_fmt, _opt_str(assets.get("library_hero"))),
        assets_last_modified_unix=assets_last_modified_unix,
        screenshot_urls=screenshot_urls,
        screenshot_thumb_urls=screenshot_thumb_urls,
        trailer_micro_urls=trailer_micro_urls,
        trailer_hls_urls=trailer_hls_urls,
        links_json=links_json,
        content_hash=content_hash,
        raw_json=raw_json,
    )


class AppDetailsClient:
    """Batched fetcher for `IStoreBrowseService/GetItems/v1`."""

    def __init__(
        self,
        http_client: SteamHttpClient,
        *,
        language: str = "english",
        country_code: str = "US",
        tag_count: int = 20,
    ) -> None:
        self._http = http_client
        self._language = language
        self._country_code = country_code
        self._tag_count = tag_count

    def fetch_batch(self, appids: Sequence[int]) -> list[AppDetailRecord]:
        """Fetch full store metadata for one batch of App IDs (recommended <= 100)."""
        if not appids:
            return []

        unique_ids = list(dict.fromkeys(int(a) for a in appids))
        request_payload = {
            "ids": [{"appid": appid} for appid in unique_ids],
            "context": {
                "language": self._language,
                "country_code": self._country_code,
            },
            "data_request": {
                "include_assets": True,
                "include_release": True,
                "include_platforms": True,
                "include_all_purchase_options": False,
                "include_screenshots": True,
                "include_trailers": True,
                "include_ratings": True,
                "include_tag_count": self._tag_count,
                "include_reviews": True,
                "include_basic_info": True,
                "include_supported_languages": True,
                "include_full_description": True,
                "include_links": True,
            },
        }

        payload = self._http.get_json(
            GET_ITEMS_URL,
            params={"input_json": json.dumps(request_payload, separators=(",", ":"))},
            include_key=True,
        )
        response = payload.get("response")
        if not isinstance(response, dict):
            raise SteamApiError(f"Unexpected GetItems response structure: {list(payload.keys())}")

        raw_items = response.get("store_items") or []
        by_appid: dict[int, AppDetailRecord] = {}
        for item in raw_items:
            if not isinstance(item, dict):
                continue
            record = parse_store_item(item)
            by_appid[record.appid] = record

        # Ensure any requested appid omitted completely by Steam gets a stub record so it isn't retried forever.
        for requested_id in unique_ids:
            if requested_id not in by_appid:
                by_appid[requested_id] = parse_store_item(
                    {"id": requested_id, "success": 0, "visible": False}
                )

        return [by_appid[a] for a in unique_ids]
