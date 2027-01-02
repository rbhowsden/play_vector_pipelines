"""Batched Steam GetItems sync -> app_details, app_media, app_pricing (+ history), app_ratings."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

from google.cloud import bigquery

from .bq import (
    bq_env,
    ensure_datasets,
    ensure_pipeline_runs,
    ensure_table,
    load_rows_parquet,
    load_sql,
    record_run,
    safe_record_failed_run,
)
from .http_client import SteamHttpClient, redact_secrets

logger = logging.getLogger(__name__)

GET_ITEMS_URL = "https://api.steampowered.com/IStoreBrowseService/GetItems/v1/"
IMAGE_CDN = "https://shared.fastly.steamstatic.com/store_item_assets/"
VIDEO_CDN = "https://video.fastly.steamstatic.com/store_trailers/"

_DETAILS_CORE_FIELDS = [
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("fetch_success_code", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("visible", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("item_type", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("app_type_code", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("store_url_path", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("store_url_slug", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("parent_appid", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("short_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("long_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("full_description_bbcode", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("original_steam_release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("original_release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("is_coming_soon", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_early_access", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("coming_soon_display", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("custom_release_date_message", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("developers", "STRING", mode="REPEATED"),
    bigquery.SchemaField("developer_clan_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("publishers", "STRING", mode="REPEATED"),
    bigquery.SchemaField("publisher_clan_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("franchises", "STRING", mode="REPEATED"),
    bigquery.SchemaField("franchise_clan_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("featured_creator_clan_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("tag_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("tag_weights_json", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("player_category_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("feature_category_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("controller_category_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("windows", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("mac", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("linux", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("vr_supported", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("vr_only", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("vr_headsets", "STRING", mode="REPEATED"),
    bigquery.SchemaField("steam_deck_compat", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("steam_os_compat", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("steam_frame_compat", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("steam_machine_compat", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("content_rating", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("content_rating_agency", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("content_rating_agency_code", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("content_descriptors", "STRING", mode="REPEATED"),
    bigquery.SchemaField("content_descriptor_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("interactive_elements", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("content_survey_notes", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("required_age", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("use_age_gate", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_banned", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("supported_language_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("full_audio_language_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("subtitle_language_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("supported_languages_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("full_audio_languages_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("links_json", "STRING", mode="REQUIRED"),
]

DETAILS_BQ_SCHEMA = [
    *_DETAILS_CORE_FIELDS,
    bigquery.SchemaField("first_enriched_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

DETAILS_STAGING_BQ_SCHEMA = [
    *_DETAILS_CORE_FIELDS,
    bigquery.SchemaField("enriched_at", "TIMESTAMP", mode="REQUIRED"),
]

MEDIA_BQ_SCHEMA = [
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("header_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("header_2x_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("small_capsule_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("small_capsule_2x_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("main_capsule_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("main_capsule_2x_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("hero_capsule_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("hero_capsule_2x_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("cover_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("cover_image_2x_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("library_hero_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("library_hero_2x_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("page_background_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("raw_page_background_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("edition_comparison_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("community_icon_hash", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("screenshot_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("screenshot_thumb_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("mature_screenshot_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_micro_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_hls_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailers_json", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("assets_last_modified", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

PRICING_BQ_SCHEMA = [
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("package_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("purchase_option_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("included_game_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_amount_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("discount_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("formatted_final_price", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("formatted_original_price", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("pricing_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

PRICING_HISTORY_BQ_SCHEMA = [
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("pricing_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_end_at", "TIMESTAMP", mode="NULLABLE"),
]

RATINGS_BQ_SCHEMA = [
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("counts_all_purchases", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("review_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("review_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("review_score", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("review_score_label", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("english_review_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("english_review_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("english_review_score", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("english_review_score_label", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]


def _int_or_none(v) -> int | None:
    return int(v) if v not in (None, "") else None


def _pos_ts(v) -> datetime | None:
    n = _int_or_none(v)
    return datetime.fromtimestamp(n, tz=timezone.utc) if n and n > 0 else None


def _str_or_none(v) -> str | None:
    if v is None:
        return None
    s = str(v).strip()
    return s or None


def _asset_url(fmt: str | None, filename: str | None) -> str | None:
    if not fmt or not filename:
        return None
    return IMAGE_CDN + fmt.replace("${FILENAME}", filename).lstrip("/")


def _thumb_url(full_url: str) -> str:
    base, sep, query = full_url.partition("?")
    if base.lower().endswith(".jpg"):
        return f"{base[:-4]}.600x338.jpg{sep}{query}"
    return full_url


_BBCODE_MEDIA_RE = re.compile(r"\[(?:img|previewyoutube|video|dynamiclink)\b[^\]]*\].*?\[/(?:img|previewyoutube|video|dynamiclink)\]", re.IGNORECASE | re.DOTALL)
_BBCODE_BULLET_RE = re.compile(r"\s*\[\*\]\s*")
_BBCODE_TAG_RE = re.compile(r"\[/?(?:b|i|u|s|strike|h[1-6]|p|br|url|quote|code|noparse|spoiler|list|olist|table|tr|th|td|hr|color|size|left|center|right|expand|callout|img|previewyoutube|video|dynamiclink)\b[^\]]*\]", re.IGNORECASE)
_MULTI_NEWLINE_RE = re.compile(r"\n{3,}")


def strip_bbcode(text: str | None) -> str | None:
    if not text:
        return None
    cleaned = text.replace("\r\n", "\n").replace("\r", "\n")
    cleaned = _BBCODE_MEDIA_RE.sub("", cleaned)
    cleaned = _BBCODE_BULLET_RE.sub("\n• ", cleaned)
    cleaned = _BBCODE_TAG_RE.sub("", cleaned)
    cleaned = "\n".join(line.strip() for line in cleaned.split("\n"))
    cleaned = _MULTI_NEWLINE_RE.sub("\n\n", cleaned).strip()
    return cleaned or None


def _extract_creators(entries: list[dict] | None) -> tuple[list[str], list[int]]:
    names: list[str] = []
    clan_ids: list[int] = []
    for entry in entries or []:
        if entry.get("name"):
            names.append(str(entry["name"]))
        cid = _int_or_none(entry.get("creator_clan_account_id"))
        if cid is not None:
            clan_ids.append(cid)
    return names, clan_ids


def parse_store_item(item: dict) -> dict[str, dict]:
    """Split one GetItems `store_items[]` payload into details, media, pricing, and ratings dicts."""
    appid = int(item.get("appid") or item["id"])
    basic = item.get("basic_info") or {}
    release = item.get("release") or {}
    reviews = item.get("reviews") or {}
    summary_all = reviews.get("summary_filtered") or {}
    summary_lang = reviews.get("summary_language_specific") or {}
    best_opt = item.get("best_purchase_option") or {}
    cats = item.get("categories") or {}
    platforms = item.get("platforms") or {}
    vr = platforms.get("vr_support") or {}
    rating = item.get("game_rating") or {}
    assets = item.get("assets") or {}
    related = item.get("related_items") or {}
    fmt = _str_or_none(assets.get("asset_url_format"))

    developers, developer_clan_ids = _extract_creators(basic.get("developers"))
    publishers, publisher_clan_ids = _extract_creators(basic.get("publishers"))
    franchises, franchise_clan_ids = _extract_creators(basic.get("franchises"))
    featured_clan_ids = [int(c) for c in (basic.get("featured_creator_home_clan_account_ids") or [])]

    tag_weights = [
        {"tagid": int(t["tagid"]), "weight": int(t.get("weight") or 0)}
        for t in (item.get("tags") or [])
        if t.get("tagid") is not None
    ]
    tag_ids = [t["tagid"] for t in tag_weights] or [int(tid) for tid in (item.get("tagids") or [])]

    langs = item.get("supported_languages") or []
    supported_lang_ids = [int(l["elanguage"]) for l in langs if l.get("supported") and l.get("elanguage") is not None]
    full_audio_lang_ids = [int(l["elanguage"]) for l in langs if l.get("full_audio") and l.get("elanguage") is not None]
    subtitle_lang_ids = [int(l["elanguage"]) for l in langs if l.get("subtitles") and l.get("elanguage") is not None]

    # Media: screenshots
    screenshots, thumbs, mature_screenshots = [], [], []
    seen_ss: set[str] = set()
    for bucket in ("all_ages_screenshots", "mature_content_screenshots"):
        for entry in (item.get("screenshots") or {}).get(bucket) or []:
            fn = _str_or_none(entry.get("filename"))
            if not fn:
                continue
            url = IMAGE_CDN + fn.lstrip("/")
            if url in seen_ss:
                continue
            seen_ss.add(url)
            screenshots.append(url)
            thumbs.append(_thumb_url(url))
            if bucket == "mature_content_screenshots":
                mature_screenshots.append(url)

    # Media: trailers
    micros_out, hls_out, trailers_meta = [], [], []
    seen_m, seen_h = set(), set()
    for bucket in ("highlights", "other_trailers"):
        for tr in (item.get("trailers") or {}).get(bucket) or []:
            m_list = tr.get("microtrailer") or []
            chosen_m = next((m["filename"] for m in m_list if m.get("type") == "video/mp4" and m.get("filename")), None)
            if not chosen_m:
                chosen_m = next((m["filename"] for m in m_list if m.get("filename")), None)
            mp4_url = VIDEO_CDN + str(chosen_m).lstrip("/") if chosen_m else None
            if mp4_url and mp4_url not in seen_m:
                seen_m.add(mp4_url)
                micros_out.append(mp4_url)

            hls_url = dash_av1 = dash_h264 = None
            for ad in tr.get("adaptive_trailers") or []:
                if not ad.get("cdn_path"):
                    continue
                u = VIDEO_CDN + str(ad["cdn_path"]).lstrip("/")
                enc = ad.get("encoding")
                if enc == "hls_h264":
                    hls_url = u
                    if u not in seen_h:
                        seen_h.add(u)
                        hls_out.append(u)
                elif enc == "dash_av1":
                    dash_av1 = u
                elif enc == "dash_h264":
                    dash_h264 = u

            trailers_meta.append({
                "id": _int_or_none(tr.get("trailer_id")),
                "name": _str_or_none(tr.get("trailer_name")),
                "category": _int_or_none(tr.get("trailer_category")),
                "all_ages": bool(tr.get("all_ages", True)),
                "is_highlight": bucket == "highlights",
                "thumb": _str_or_none(tr.get("screenshot_medium")),
                "mp4": mp4_url,
                "hls": hls_url,
                "dash_av1": dash_av1,
                "dash_h264": dash_h264,
            })

    # Pricing: hash ONLY main price & discount so description/end-date noise doesn't spam history
    is_free = bool(item.get("is_free", False))
    final_price = _int_or_none(best_opt.get("final_price_in_cents"))
    orig_price = _int_or_none(best_opt.get("original_price_in_cents"))
    if orig_price is None and final_price is not None:
        orig_price = final_price
    discount_pct = _int_or_none(best_opt.get("discount_pct"))
    active_discounts = best_opt.get("active_discounts") or []
    first_discount = active_discounts[0] if active_discounts else {}

    price_hash_payload = {
        "is_free": is_free,
        "final_price_cents": final_price,
        "original_price_cents": orig_price,
        "discount_pct": discount_pct,
    }
    pricing_hash = hashlib.sha256(
        json.dumps(price_hash_payload, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()

    vr_headsets = [k for k, v in vr.items() if v and k != "vrhmd_only"]
    details = {
        "appid": appid,
        "fetch_success_code": int(item.get("success") or 0),
        "visible": bool(item.get("visible", False)),
        "name": _str_or_none(item.get("name")),
        "item_type": _int_or_none(item.get("item_type")),
        "app_type_code": _int_or_none(item.get("type")),
        "store_url_path": _str_or_none(item.get("store_url_path")),
        "store_url_slug": _str_or_none(item.get("store_url_slug")),
        "parent_appid": _int_or_none(related.get("parent_appid")),
        "short_description": _str_or_none(basic.get("short_description")),
        "long_description": strip_bbcode(item.get("full_description_bbcode")),
        "full_description_bbcode": _str_or_none(item.get("full_description_bbcode")),
        "release_date": _pos_ts(release.get("steam_release_date")),
        "original_steam_release_date": _pos_ts(release.get("original_steam_release_date")),
        "original_release_date": _pos_ts(release.get("original_release_date")),
        # Steam sets is_coming_soon at top-level or inside `release`.
        "is_coming_soon": bool(item.get("is_coming_soon") or release.get("is_coming_soon")),
        "is_early_access": bool(release.get("is_early_access", False)),
        "coming_soon_display": _str_or_none(release.get("coming_soon_display")),
        "custom_release_date_message": _str_or_none(release.get("custom_release_date_message")),
        "developers": developers,
        "developer_clan_ids": developer_clan_ids,
        "publishers": publishers,
        "publisher_clan_ids": publisher_clan_ids,
        "franchises": franchises,
        "franchise_clan_ids": franchise_clan_ids,
        "featured_creator_clan_ids": featured_clan_ids,
        "tag_ids": tag_ids,
        "tag_weights_json": json.dumps(tag_weights, separators=(",", ":")),
        "player_category_ids": [int(c) for c in (cats.get("supported_player_categoryids") or [])],
        "feature_category_ids": [int(c) for c in (cats.get("feature_categoryids") or [])],
        "controller_category_ids": [int(c) for c in (cats.get("controller_categoryids") or [])],
        "windows": bool(platforms.get("windows", False)),
        "mac": bool(platforms.get("mac", False)),
        # Steam's live key is `steamos_linux` (not `linux`).
        "linux": bool(platforms.get("steamos_linux") or platforms.get("linux")),
        "vr_supported": bool(vr and any(vr.values())),
        "vr_only": bool(vr.get("vrhmd_only", False)),
        "vr_headsets": vr_headsets,
        "steam_deck_compat": _int_or_none(platforms.get("steam_deck_compat_category")),
        "steam_os_compat": _int_or_none(platforms.get("steam_os_compat_category")),
        "steam_frame_compat": _int_or_none(platforms.get("steam_frame_compat_category")),
        "steam_machine_compat": _int_or_none(platforms.get("steam_machine_compat_category")),
        "content_rating": _str_or_none(rating.get("rating")),
        "content_rating_agency": _str_or_none(rating.get("agency_rating")),
        "content_rating_agency_code": _int_or_none(rating.get("agency")),
        "content_descriptors": [str(d) for d in (rating.get("descriptors") or []) if d],
        "content_descriptor_ids": [int(d) for d in (item.get("content_descriptorids") or [])],
        "interactive_elements": _str_or_none(rating.get("interactive_elements")),
        "content_survey_notes": _str_or_none(rating.get("content_survey_notes")),
        "required_age": _int_or_none(rating.get("required_age")),
        "use_age_gate": bool(rating.get("use_age_gate", False)),
        "is_banned": bool(rating.get("banned", False)),
        "supported_language_ids": supported_lang_ids,
        "full_audio_language_ids": full_audio_lang_ids,
        "subtitle_language_ids": subtitle_lang_ids,
        "supported_languages_count": len(supported_lang_ids),
        "full_audio_languages_count": len(full_audio_lang_ids),
        "links_json": json.dumps(item.get("links") or [], separators=(",", ":")),
    }

    media = {
        "appid": appid,
        "header_image_url": _asset_url(fmt, _str_or_none(assets.get("header"))),
        "header_2x_image_url": _asset_url(fmt, _str_or_none(assets.get("header_2x"))),
        "small_capsule_url": _asset_url(fmt, _str_or_none(assets.get("small_capsule"))),
        "small_capsule_2x_url": _asset_url(fmt, _str_or_none(assets.get("small_capsule_2x"))),
        "main_capsule_url": _asset_url(fmt, _str_or_none(assets.get("main_capsule"))),
        "main_capsule_2x_url": _asset_url(fmt, _str_or_none(assets.get("main_capsule_2x"))),
        "hero_capsule_url": _asset_url(fmt, _str_or_none(assets.get("hero_capsule"))),
        "hero_capsule_2x_url": _asset_url(fmt, _str_or_none(assets.get("hero_capsule_2x"))),
        "cover_image_url": _asset_url(fmt, _str_or_none(assets.get("library_capsule"))),
        "cover_image_2x_url": _asset_url(fmt, _str_or_none(assets.get("library_capsule_2x"))),
        "library_hero_url": _asset_url(fmt, _str_or_none(assets.get("library_hero"))),
        "library_hero_2x_url": _asset_url(fmt, _str_or_none(assets.get("library_hero_2x"))),
        "page_background_url": _asset_url(fmt, _str_or_none(assets.get("page_background"))),
        "raw_page_background_url": _asset_url(fmt, _str_or_none(assets.get("raw_page_background"))),
        "edition_comparison_url": _asset_url(fmt, _str_or_none(assets.get("edition_comparison"))),
        "community_icon_hash": _str_or_none(assets.get("community_icon")),
        "screenshot_urls": screenshots,
        "screenshot_thumb_urls": thumbs,
        "mature_screenshot_urls": mature_screenshots,
        "trailer_micro_urls": micros_out,
        "trailer_hls_urls": hls_out,
        "trailers_json": json.dumps(trailers_meta, separators=(",", ":")),
        "assets_last_modified": _pos_ts(assets.get("last_modified")),
    }

    pricing = {
        "appid": appid,
        "is_free": is_free,
        "package_id": _int_or_none(best_opt.get("packageid")),
        "purchase_option_name": _str_or_none(best_opt.get("purchase_option_name")),
        "included_game_count": _int_or_none(best_opt.get("included_game_count")),
        "final_price_cents": final_price,
        "original_price_cents": orig_price,
        "discount_pct": discount_pct,
        "discount_amount_cents": _int_or_none(first_discount.get("discount_amount")),
        "discount_description": _str_or_none(first_discount.get("discount_description")),
        "discount_end_at": _pos_ts(first_discount.get("discount_end_date")),
        "formatted_final_price": _str_or_none(best_opt.get("formatted_final_price")),
        "formatted_original_price": _str_or_none(best_opt.get("formatted_original_price")),
        "pricing_hash": pricing_hash,
    }

    ratings = {
        "appid": appid,
        "counts_all_purchases": bool(reviews["counts_all_purchases"]) if "counts_all_purchases" in reviews else None,
        "review_count": _int_or_none(summary_all.get("review_count")),
        "review_pct": _int_or_none(summary_all.get("percent_positive")),
        "review_score": _int_or_none(summary_all.get("review_score")),
        "review_score_label": _str_or_none(summary_all.get("review_score_label")),
        "english_review_count": _int_or_none(summary_lang.get("review_count")),
        "english_review_pct": _int_or_none(summary_lang.get("percent_positive")),
        "english_review_score": _int_or_none(summary_lang.get("review_score")),
        "english_review_score_label": _str_or_none(summary_lang.get("review_score_label")),
    }

    return {"details": details, "media": media, "pricing": pricing, "ratings": ratings}


def fetch_details_batch(http: SteamHttpClient, appids: list[int], *, language: str = "english", country: str = "US") -> list[dict[str, dict]]:
    unique_ids = list(dict.fromkeys(int(a) for a in appids))
    req = {
        "ids": [{"appid": a} for a in unique_ids],
        "context": {"language": language, "country_code": country},
        "data_request": {
            "include_assets": True, "include_release": True, "include_platforms": True,
            "include_all_purchase_options": False, "include_screenshots": True, "include_trailers": True,
            "include_ratings": True, "include_tag_count": 20, "include_reviews": True,
            "include_basic_info": True, "include_supported_languages": True,
            "include_full_description": True, "include_links": True,
        },
    }
    resp = http.get_json(GET_ITEMS_URL, params={"input_json": json.dumps(req, separators=(",", ":"))}, include_key=True).get("response") or {}
    by_id = {s["details"]["appid"]: s for s in (parse_store_item(i) for i in (resp.get("store_items") or []))}
    # Stub omitted appids so delisted/invalid IDs aren't retried forever.
    return [by_id.get(a) or parse_store_item({"id": a, "success": 0, "visible": False}) for a in unique_ids]


def _ensure_tables(bq: bigquery.Client, ds_id: str) -> None:
    ensure_table(bq, f"{ds_id}.app_details", DETAILS_BQ_SCHEMA, clustering_fields=["appid"])
    ensure_table(bq, f"{ds_id}.app_media", MEDIA_BQ_SCHEMA, clustering_fields=["appid"])
    ensure_table(bq, f"{ds_id}.app_pricing", PRICING_BQ_SCHEMA, clustering_fields=["appid"])
    ensure_table(
        bq,
        f"{ds_id}.app_pricing_history",
        PRICING_HISTORY_BQ_SCHEMA,
        time_partitioning=bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="snapshot_at"),
        clustering_fields=["appid"],
    )
    ensure_table(bq, f"{ds_id}.app_ratings", RATINGS_BQ_SCHEMA, clustering_fields=["appid"])


def run_details_sync(
    *,
    limit: int | None = None,
    refresh_stale_days: int | None = 7,
    explicit_appids: list[int] | None = None,
    env_file: Path | str | None = None,
) -> dict[str, int]:
    project, dataset, staging, location = bq_env(env_file)
    api_key = os.environ["STEAM_API_KEY"].strip()
    interval = float(os.getenv("STEAM_REQUEST_INTERVAL_SECONDS", "1.0"))
    batch_size = int(os.getenv("STEAM_DETAILS_BATCH_SIZE", "100"))
    flush_size = int(os.getenv("STEAM_DETAILS_FLUSH_SIZE", "2500"))
    language = os.getenv("STEAM_LANGUAGE", "english").strip() or "english"
    country = os.getenv("STEAM_COUNTRY_CODE", "US").strip() or "US"

    ds_id = f"{project}.{dataset}"
    stg_id = f"{project}.{staging}"
    apps_tbl = f"{ds_id}.apps"
    details_tbl, details_stg = f"{ds_id}.app_details", f"{stg_id}.app_details_staging"
    media_tbl, media_stg = f"{ds_id}.app_media", f"{stg_id}.app_media_staging"
    pricing_tbl, pricing_stg = f"{ds_id}.app_pricing", f"{stg_id}.app_pricing_staging"
    pricing_hist_tbl = f"{ds_id}.app_pricing_history"
    ratings_tbl, ratings_stg = f"{ds_id}.app_ratings", f"{stg_id}.app_ratings_staging"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id)
    _ensure_tables(bq, ds_id)

    run_id = uuid.uuid4().hex
    started_at = datetime.now(timezone.utc)
    sync_mode = "STALE_REFRESH" if refresh_stale_days is not None else "INCREMENTAL"
    fetched = inserted = updated = pricing_changes = cleared = 0

    def _flush(buf: list[dict[str, dict]]) -> None:
        nonlocal inserted, updated, pricing_changes, cleared
        if not buf:
            return
        now_ts = datetime.now(timezone.utc)
        load_rows_parquet(bq, details_stg, [{**s["details"], "enriched_at": now_ts} for s in buf], DETAILS_STAGING_BQ_SCHEMA, location=location)
        load_rows_parquet(bq, media_stg, [{**s["media"], "updated_at": now_ts} for s in buf], MEDIA_BQ_SCHEMA, location=location)
        load_rows_parquet(bq, pricing_stg, [{**s["pricing"], "updated_at": now_ts} for s in buf], PRICING_BQ_SCHEMA, location=location)
        load_rows_parquet(bq, ratings_stg, [{**s["ratings"], "updated_at": now_ts} for s in buf], RATINGS_BQ_SCHEMA, location=location)

        ph_job = bq.query(
            load_sql("pricing_history.sql", history_tbl=pricing_hist_tbl, staging_tbl=pricing_stg, pricing_tbl=pricing_tbl),
            location=location,
        )
        ph_job.result()
        pricing_changes += int(ph_job.dml_stats.inserted_row_count or 0)

        d_job = bq.query(load_sql("details_merge.sql", details_tbl=details_tbl, staging_tbl=details_stg), location=location)
        d_job.result()
        inserted += int(d_job.dml_stats.inserted_row_count or 0)
        updated += int(d_job.dml_stats.updated_row_count or 0)

        bq.query(load_sql("media_merge.sql", media_tbl=media_tbl, staging_tbl=media_stg), location=location).result()
        bq.query(load_sql("pricing_merge.sql", pricing_tbl=pricing_tbl, staging_tbl=pricing_stg), location=location).result()
        bq.query(load_sql("ratings_merge.sql", ratings_tbl=ratings_tbl, staging_tbl=ratings_stg), location=location).result()

        c_job = bq.query(load_sql("details_clear_flags.sql", apps_tbl=apps_tbl, staging_tbl=details_stg), location=location)
        c_job.result()
        cleared += int(c_job.dml_stats.updated_row_count or 0)
        buf.clear()

    try:
        with SteamHttpClient(api_key, min_interval_seconds=interval) as http:
            if explicit_appids is not None:
                targets = list(dict.fromkeys(explicit_appids))[:limit]
            else:
                q_params: list[bigquery.ScalarQueryParameter] = []
                limit_clause = ""
                if limit is not None:
                    limit_clause = "LIMIT @limit"
                    q_params.append(bigquery.ScalarQueryParameter("limit", "INT64", int(limit)))
                if refresh_stale_days is not None:
                    q_params.append(bigquery.ScalarQueryParameter("stale_days", "INT64", int(refresh_stale_days)))
                    sql = load_sql("details_pending_stale.sql", apps_tbl=apps_tbl, details_tbl=details_tbl, limit_clause=limit_clause)
                else:
                    sql = load_sql("details_pending.sql", apps_tbl=apps_tbl, limit_clause=limit_clause)
                q_cfg = bigquery.QueryJobConfig(query_parameters=q_params) if q_params else None
                targets = [int(r["appid"]) for r in bq.query(sql, job_config=q_cfg, location=location).result()]

            logger.info("Starting app_details run_id=%s mode=%s targets=%d stale_days=%s", run_id, sync_mode, len(targets), refresh_stale_days)
            buf: list[dict[str, dict]] = []
            batches = [targets[i : i + batch_size] for i in range(0, len(targets), batch_size)]
            for idx, batch in enumerate(batches, 1):
                recs = fetch_details_batch(http, batch, language=language, country=country)
                fetched += len(recs)
                buf.extend(recs)
                if len(buf) >= flush_size or idx == len(batches):
                    _flush(buf)
                if idx % 10 == 0 or idx == len(batches):
                    logger.info(
                        "Details progress: batch %d/%d | fetched=%d/%d | ins=%d upd=%d pricing_hist=%d",
                        idx, len(batches), fetched, len(targets), inserted, updated, pricing_changes,
                    )

        record_run(
            bq, ds_id, run_id=run_id, pipeline_name="app_details", sync_mode=sync_mode,
            started_at=started_at, status="SUCCESS",
            fetched=fetched, inserted=inserted, updated=updated, location=location,
        )
        logger.info(
            "app_details SUCCESS run_id=%s fetched=%d inserted=%d updated=%d pricing_changes=%d cleared=%d",
            run_id, fetched, inserted, updated, pricing_changes, cleared,
        )
        return {
            "targeted": len(targets), "fetched": fetched, "inserted": inserted,
            "updated": updated, "pricing_changes": pricing_changes, "cleared": cleared,
        }
    except Exception as exc:
        logger.error("app_details FAILED run_id=%s: %s", run_id, redact_secrets(str(exc), api_key))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="app_details", sync_mode=sync_mode,
            started_at=started_at, fetched=fetched, inserted=inserted, updated=updated,
            error_message=str(exc), secret=api_key, location=location,
        )
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Enrich Steam apps into app_details, app_media, app_pricing, and app_ratings.")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--refresh-stale-days", type=int, default=7, help="Re-fetch apps not updated in N days (default: 7; 0 to disable).")
    parser.add_argument("--appids", type=str, default=None)
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    explicit = [int(x.strip()) for x in args.appids.split(",") if x.strip()] if args.appids else None
    stale = args.refresh_stale_days if args.refresh_stale_days and args.refresh_stale_days > 0 else None
    run_details_sync(limit=args.limit, refresh_stale_days=stale, explicit_appids=explicit, env_file=args.env_file)
    return 0


if __name__ == "__main__":
    sys.exit(main())
