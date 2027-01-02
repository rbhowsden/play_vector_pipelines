"""Batched PlayStation catalog/v2/concepts sync -> games, media, pricing, subscriptions, ratings (+ history)."""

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
from decimal import ROUND_DOWN, Decimal
from pathlib import Path
from typing import Any

from google.cloud import bigquery

from .bq import (
    bq_env,
    check_no_partition_expiration,
    ensure_datasets,
    ensure_pipeline_runs,
    ensure_table,
    load_rows_parquet,
    load_sql,
    record_run,
    safe_record_failed_run,
)
from .http_client import PsnHttpClient, load_npsso, redact_secrets
from .sync_concepts import CONCEPTS_BQ_SCHEMA

logger = logging.getLogger(__name__)

CATALOG_CONCEPTS_URL = "https://m.np.playstation.com/api/catalog/v2/concepts"
PS_PLUS_ENTITLEMENT_ID = "IP9101-NPIA90005_00-PLUS00"
LEGACY_SUBSCRIPTION_BRANDS = frozenset({"PS_NOW"})
LEGACY_REWARD_ID_RE = re.compile(r"^IP9101-NPIA\d+_\d+-RWD-")
CONTENT_RATING_NORMALIZATION = {"ESRB_MATURE_17": "ESRB_MATURE"}

_GAMES_CORE_FIELDS = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("fetch_success", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("error_code", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("name_en", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("publisher_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("short_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("long_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("is_coming_soon", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("ps4", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("ps5", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("vr_supported", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("psvr2_supported", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("online_play", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("remote_play", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("ps5_pro_enhanced", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("max_offline_players", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("max_online_players", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("download_size_bytes", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("spoken_languages_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("screen_languages_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("content_rating", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("content_descriptors", "STRING", mode="REPEATED"),
    bigquery.SchemaField("interactive_elements", "STRING", mode="REPEATED"),
    bigquery.SchemaField("genres", "STRING", mode="REPEATED"),
    bigquery.SchemaField("sub_genres", "STRING", mode="REPEATED"),
    bigquery.SchemaField("synonyms", "STRING", mode="REPEATED"),
    bigquery.SchemaField("acronyms", "STRING", mode="REPEATED"),
    bigquery.SchemaField("title_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("default_product_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("default_title_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("game_product_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("addon_product_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("game_product_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("addon_product_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("first_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("first_price_at", "TIMESTAMP", mode="NULLABLE"),
]

GAMES_BQ_SCHEMA = [
    *_GAMES_CORE_FIELDS,
    bigquery.SchemaField("first_enriched_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

GAMES_STAGING_BQ_SCHEMA = [
    *_GAMES_CORE_FIELDS,
    bigquery.SchemaField("enriched_at", "TIMESTAMP", mode="REQUIRED"),
]

MEDIA_BQ_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("master_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("cover_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("background_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("logo_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("screenshot_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_hls_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

PRICING_BQ_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("default_sku_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("plus_final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("plus_discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("promo_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("is_best_selling", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_trending", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("pricing_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

PRICING_HISTORY_BQ_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("pricing_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("default_sku_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("plus_final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("plus_discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("promo_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("is_best_selling", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_trending", "BOOL", mode="NULLABLE"),
]

SUBSCRIPTIONS_BQ_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("subscription_brands", "STRING", mode="REPEATED"),
    bigquery.SchemaField("subscription_collection_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("subscriptions_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

SUBSCRIPTIONS_HISTORY_BQ_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("subscriptions_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("subscription_brands", "STRING", mode="REPEATED"),
    bigquery.SchemaField("subscription_collection_ids", "STRING", mode="REPEATED"),
]

RATINGS_BQ_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("star_rating_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("star_rating_total", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_5_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_4_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_3_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_2_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_1_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("ratings_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

RATINGS_HISTORY_BQ_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("ratings_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("star_rating_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("star_rating_total", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_5_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_4_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_3_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_2_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_1_count", "INT64", mode="NULLABLE"),
]


def int_or_none(v: Any) -> int | None:
    return int(v) if v not in (None, "") else None


def float_or_none(v: Any) -> float | None:
    return float(v) if v not in (None, "") else None


def parse_iso_ts(value: str | None) -> datetime | None:
    if not value:
        return None
    text = value.strip()
    if not text:
        return None
    dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).astimezone(timezone.utc)


def compute_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _apply_discount_cents(base_cents: int, discount_pct: int | float) -> int:
    if discount_pct <= 0:
        return base_cents
    if discount_pct >= 100:
        return 0
    # Sony truncates fractional cents down when applying percentage discounts.
    discounted = Decimal(base_cents) * (Decimal(100) - Decimal(str(discount_pct))) / Decimal(100)
    return int(discounted.quantize(Decimal("1"), rounding=ROUND_DOWN))


def _is_window_active(start_dt: datetime | None, end_dt: datetime | None, now: datetime) -> bool:
    if start_dt is not None and now < start_dt:
        return False
    if end_dt is not None and now >= end_dt:
        return False
    return True


def _select_primary_sku(skus: list[dict[str, Any]]) -> dict[str, Any] | None:
    # Filter streaming/offer-only, disc-upgrade, and entitlement-gated (e.g. Pre-Order) SKUs.
    candidates = [
        sku
        for sku in skus
        if not sku.get("offerOnlyFlag")
        and not any(e.get("featureType") == "DISC_REQUIRED" for e in (sku.get("entitlements") or []))
        and not any(str(el.get("operator") or "").upper() == "TRUE" for el in (sku.get("eligibilities") or []))
    ]
    if not candidates:
        return None

    def _is_trial_only(sku: dict[str, Any]) -> bool:
        ents = sku.get("entitlements") or []
        return any(e.get("featureType") == "TRIAL" for e in ents) and not any(e.get("featureType") == "FULL_GAME" for e in ents)

    pool = [s for s in candidates if not _is_trial_only(s)] or candidates
    pool = [s for s in pool if "WEB_STORE" in (s.get("storeFronts") or [])] or pool
    pool = [s for s in pool if s.get("type") == "STANDARD"] or pool
    pool = [s for s in pool if any(e.get("featureType") == "FULL_GAME" for e in (s.get("entitlements") or []))] or pool
    priced = [s for s in pool if s.get("price") is not None]
    return priced[0] if priced else pool[0]


def parse_sku_and_offers(
    skus: list[dict[str, Any]] | None,
    offers: dict[str, Any] | None,
    now: datetime,
) -> dict[str, Any]:
    sku_list = skus or []
    primary_sku = _select_primary_sku(sku_list)

    brands: set[str] = set()
    collection_ids: set[str] = set()
    for sku in sku_list:
        for coll in sku.get("contentCollections") or []:
            branding = str(coll.get("branding") or "")
            cid = str(coll.get("id") or "")
            # Exclude retired PS Now / legacy reward collection IDs that Sony never cleaned up.
            if branding in LEGACY_SUBSCRIPTION_BRANDS or LEGACY_REWARD_ID_RE.match(cid):
                continue
            if not _is_window_active(parse_iso_ts(coll.get("startDate")), parse_iso_ts(coll.get("endDate")), now):
                continue
            if branding:
                brands.add(branding)
            if cid:
                collection_ids.add(cid)

    result: dict[str, Any] = {
        "primary_sku_id": primary_sku.get("id") if primary_sku else None,
        "is_free": False,
        "original_price_cents": None,
        "final_price_cents": None,
        "discount_pct": None,
        "plus_final_price_cents": None,
        "plus_discount_pct": None,
        "promo_id": None,
        "promo_start_at": None,
        "promo_end_at": None,
        "subscription_brands": sorted(brands),
        "subscription_collection_ids": sorted(collection_ids),
        "download_size_bytes": None,
        "spoken_languages_count": 0,
        "screen_languages_count": 0,
    }
    if primary_sku is None:
        return result

    original_price = int_or_none(primary_sku.get("price"))
    result["original_price_cents"] = original_price
    result["is_free"] = original_price == 0

    spoken: set[str] = set()
    screen: set[str] = set()
    sizes: list[int] = []
    for ent in primary_sku.get("entitlements") or []:
        spoken.update(ent.get("spokenLanguages") or [])
        screen.update(ent.get("screenLanguages") or [])
        for pkg in ent.get("packages") or []:
            pkg_size = int_or_none(pkg.get("size"))
            if pkg_size is not None:
                sizes.append(pkg_size)
    result["spoken_languages_count"] = len(spoken)
    result["screen_languages_count"] = len(screen)
    result["download_size_bytes"] = max(sizes) if sizes else None

    if original_price is None:
        return result
    if original_price == 0:
        result["final_price_cents"] = 0
        result["discount_pct"] = 0
        result["plus_final_price_cents"] = 0
        result["plus_discount_pct"] = 0
        return result

    # Sony returns `offers.osls` entries as JSON-encoded strings.
    osls_by_id: dict[str, dict[str, Any]] = {}
    for raw_osl in (offers or {}).get("osls") or []:
        parsed = json.loads(raw_osl) if isinstance(raw_osl, str) else raw_osl
        oid = (parsed.get("metadata") or {}).get("id")
        if oid:
            osls_by_id[str(oid)] = parsed

    relevancy_entries: dict[str, tuple[datetime | None, datetime | None]] = {}
    matched_rel = next(
        (e for e in ((offers or {}).get("skuRelevancy") or []) if e.get("skuId") == primary_sku.get("id")),
        None,
    )
    if matched_rel is not None:
        for avail in matched_rel.get("offerAvailability") or []:
            if avail.get("offerId"):
                relevancy_entries[str(avail["offerId"])] = (
                    parse_iso_ts(avail.get("startDate")),
                    parse_iso_ts(avail.get("endDate")),
                )
    else:
        for oid, obj in osls_by_id.items():
            meta = obj.get("metadata") or {}
            relevancy_entries[oid] = (parse_iso_ts(meta.get("start")), parse_iso_ts(meta.get("end")))

    regular_pct = standalone_plus_pct = stacked_plus_pct = 0
    regular_meta: tuple[int | None, datetime | None, datetime | None] | None = None
    plus_meta: tuple[int | None, datetime | None, datetime | None] | None = None

    for oid, (rel_start, rel_end) in relevancy_entries.items():
        osl = osls_by_id.get(oid)
        if not osl:
            continue
        meta = osl.get("metadata") or {}
        start_dt = rel_start or parse_iso_ts(meta.get("start"))
        end_dt = rel_end or parse_iso_ts(meta.get("end"))
        if not _is_window_active(start_dt, end_dt, now):
            continue

        item_reward = (osl.get("reward") or {}).get("itemReward") or {}
        retail_pct = int_or_none(((item_reward.get("discount") or {}).get("percent") or {}).get("retail"))
        if not retail_pct or retail_pct <= 0:
            continue

        criteria = (osl.get("qualification") or {}).get("criteria") or {}
        entitled_to = criteria.get("entitledTo")
        branding = ((meta.get("display") or {}).get("branding") or "").upper()
        offer_meta = (int_or_none(meta.get("promoId")), start_dt, end_dt)

        is_plus = (branding == "PS_PLUS" or entitled_to == PS_PLUS_ENTITLEMENT_ID) and retail_pct < 100
        if is_plus:
            if item_reward.get("stackOnly"):
                if retail_pct > stacked_plus_pct:
                    stacked_plus_pct = retail_pct
                    plus_meta = offer_meta
            elif retail_pct > standalone_plus_pct:
                standalone_plus_pct = retail_pct
                plus_meta = offer_meta
        elif not criteria and not meta.get("exclusive"):
            if retail_pct > regular_pct:
                regular_pct = retail_pct
                regular_meta = offer_meta

    plus_pct = min(100, regular_pct + stacked_plus_pct) if stacked_plus_pct > 0 else max(regular_pct, standalone_plus_pct)
    chosen_meta = regular_meta or plus_meta

    result["discount_pct"] = regular_pct
    result["final_price_cents"] = _apply_discount_cents(original_price, regular_pct)
    result["plus_discount_pct"] = plus_pct
    result["plus_final_price_cents"] = _apply_discount_cents(original_price, plus_pct)
    if chosen_meta is not None:
        result["promo_id"], result["promo_start_at"], result["promo_end_at"] = chosen_meta
    return result


def extract_release_info(
    raw_value: Any,
    now: datetime,
    localized_fallback: str | None = None,
) -> tuple[datetime | None, bool]:
    dt: datetime | None = None
    display: str | None = localized_fallback
    if isinstance(raw_value, dict):
        dt = parse_iso_ts(raw_value.get("date"))
        display = raw_value.get("localizedDate") or raw_value.get("date") or display
    elif isinstance(raw_value, str):
        dt = parse_iso_ts(raw_value)
        display = display or raw_value

    is_coming_soon = (dt is not None and dt > now) or (
        dt is None and bool(display) and "coming soon" in str(display).lower()
    )
    return dt, is_coming_soon


def _split_csv_tags(value: Any) -> list[str]:
    if not value:
        return []
    raw_items = [str(item) for item in value] if isinstance(value, list) else str(value).split(",")
    return list(dict.fromkeys(item.strip() for item in raw_items if item and item.strip()))


def parse_concept(raw: dict[str, Any], now: datetime) -> dict[str, dict[str, Any]]:
    """Split one catalog/v2/concepts payload into game, media, pricing, subscriptions, and ratings dicts."""
    concept_id = int(raw["id"])

    if "errorCode" in raw:
        error_code = int_or_none(raw.get("errorCode"))
        err_hash = compute_hash({"concept_id": concept_id, "error_code": error_code})
        return {
            "game": {
                "concept_id": concept_id, "fetch_success": False, "error_code": error_code,
                "name": None, "name_en": None, "publisher_name": None,
                "short_description": None, "long_description": None,
                "release_date": None, "is_coming_soon": False,
                "ps4": False, "ps5": False, "vr_supported": False, "psvr2_supported": False,
                "online_play": False, "remote_play": False, "ps5_pro_enhanced": False,
                "max_offline_players": None, "max_online_players": None, "download_size_bytes": None,
                "spoken_languages_count": 0, "screen_languages_count": 0,
                "content_rating": None, "content_descriptors": [], "interactive_elements": [],
                "genres": [], "sub_genres": [], "synonyms": [], "acronyms": [], "title_ids": [],
                "default_product_id": None, "default_title_id": None,
                "game_product_ids": [], "addon_product_ids": [],
                "game_product_count": 0, "addon_product_count": 0,
                "first_price_cents": None, "first_price_at": None, "enriched_at": now,
            },
            "media": {
                "concept_id": concept_id, "master_image_url": None, "cover_image_url": None,
                "background_image_url": None, "logo_image_url": None,
                "screenshot_urls": [], "trailer_urls": [], "trailer_hls_urls": [], "updated_at": now,
            },
            "pricing": {
                "concept_id": concept_id, "default_sku_id": None, "is_free": False,
                "original_price_cents": None, "final_price_cents": None, "discount_pct": None,
                "plus_final_price_cents": None, "plus_discount_pct": None,
                "promo_id": None, "promo_start_at": None, "promo_end_at": None,
                "is_best_selling": None, "is_trending": None, "pricing_hash": err_hash, "updated_at": now,
            },
            "subscriptions": {
                "concept_id": concept_id, "subscription_brands": [], "subscription_collection_ids": [],
                "subscriptions_hash": err_hash, "updated_at": now,
            },
            "ratings": {
                "concept_id": concept_id, "star_rating_score": None, "star_rating_total": None,
                "star_5_count": None, "star_4_count": None, "star_3_count": None,
                "star_2_count": None, "star_1_count": None, "ratings_hash": err_hash, "updated_at": now,
            },
        }

    default_product = raw.get("defaultProduct") or {}

    desc_map = {e["type"]: e["desc"] for e in (raw.get("descriptions") or []) if e.get("type") and e.get("desc")}
    for e in default_product.get("descriptions") or []:
        if e.get("type") and e.get("desc") and e["type"] not in desc_map:
            desc_map[e["type"]] = e["desc"]

    release_date, is_coming_soon = extract_release_info(
        raw.get("releaseDate") or default_product.get("releaseDate"),
        now,
        localized_fallback=default_product.get("localizedReleaseDate"),
    )

    categorized = {
        grp["topCategory"]: list(dict.fromkeys(grp.get("ids") or []))
        for grp in (raw.get("categorizedProducts") or [])
        if grp.get("topCategory")
    }
    game_product_ids = categorized.get("GAME", [])
    addon_product_ids = categorized.get("ADD_ON", [])

    pricing_parsed = parse_sku_and_offers(default_product.get("skus"), default_product.get("offers"), now)
    first_price = default_product.get("firstPrice") or {}
    content_rating = raw.get("contentRating") or default_product.get("contentRating") or {}

    # Compatibility notices
    offline = online = None
    vr_supported = psvr2_supported = online_play = remote_play = ps5_pro_enhanced = False
    for notice in (raw.get("compatibilityNotices") or default_product.get("compatibilityNotices") or []):
        ntype, val = notice.get("type"), notice.get("value")
        if ntype == "NO_OF_PLAYERS":
            offline = int_or_none(val)
        elif ntype in ("NO_OF_NETWORK_PLAYERS_PS_PLUS", "NO_OF_NETWORK_PLAYERS"):
            ival = int_or_none(val)
            if ival is not None:
                online = max(online or 0, ival)
                online_play = True
        elif ntype == "ONLINE_PLAY_MODE" and str(val or "").upper() not in ("", "NONE", "FALSE"):
            online_play = True
        elif ntype in ("PLAYSTATION_VR_REQUIRED", "PLAYSTATION_VR_ENABLED") and val is not False:
            vr_supported = True
        elif ntype in ("CAESAR_HEADSET", "ASTON_CONTROLLER") and val is not False:
            vr_supported = psvr2_supported = True
        elif ntype == "REMOTE_PLAY_SUPPORTED" and bool(val):
            remote_play = True
        elif ntype == "GRAPHICS_ENHANCED" and bool(val):
            ps5_pro_enhanced = True

    # Media (with fallback to defaultProduct.media)
    p_media = raw.get("media") or {}
    f_media = default_product.get("media") or {}
    p_imgs, f_imgs = p_media.get("images") or [], f_media.get("images") or []
    videos = (p_media.get("videos") or []) or (f_media.get("videos") or [])

    def _first_image(*types: str) -> str | None:
        for imgs in (p_imgs, f_imgs):
            for t in types:
                for img in imgs:
                    if img.get("type") == t and img.get("url"):
                        return img["url"]
        return None

    screenshots = list(dict.fromkeys(i["url"] for i in p_imgs if i.get("type") == "SCREENSHOT" and i.get("url")))
    if not screenshots:
        screenshots = list(dict.fromkeys(i["url"] for i in f_imgs if i.get("type") == "SCREENSHOT" and i.get("url")))

    # Star rating (Sony returns score="0.00" when total=0; store NULL score instead)
    sr = raw.get("starRating") or default_product.get("starRating") or {}
    sr_total = int_or_none(sr.get("total"))
    sr_score = None if not sr_total else float_or_none(sr.get("score"))
    sr_counts = {
        int(e["score"]): int(e["count"])
        for e in (sr.get("count") or [])
        if e.get("score") is not None and e.get("count") is not None and int(e["score"]) in (1, 2, 3, 4, 5)
    }
    ratings_core = {
        "star_rating_score": sr_score,
        "star_rating_total": sr_total,
        "star_5_count": sr_counts.get(5),
        "star_4_count": sr_counts.get(4),
        "star_3_count": sr_counts.get(3),
        "star_2_count": sr_counts.get(2),
        "star_1_count": sr_counts.get(1),
    }

    title_ids = sorted(set(raw.get("titleIds") or []))
    target_platforms = set(default_product.get("targetPlatforms") or [])
    rating_name = content_rating.get("name")

    game = {
        "concept_id": concept_id,
        "fetch_success": True,
        "error_code": None,
        "name": raw.get("name"),
        "name_en": raw.get("nameEn"),
        "publisher_name": raw.get("publisherName"),
        "short_description": desc_map.get("SHORT"),
        "long_description": desc_map.get("LONG"),
        "release_date": release_date,
        "is_coming_soon": is_coming_soon,
        # Infer cross-gen PS4/PS5 from CUSA/PPSA title IDs when defaultProduct only lists one platform.
        "ps4": ("PS4" in target_platforms) or any(t.startswith("CUSA") for t in title_ids),
        "ps5": ("PS5" in target_platforms) or any(t.startswith("PPSA") for t in title_ids),
        "vr_supported": vr_supported,
        "psvr2_supported": psvr2_supported,
        "online_play": online_play,
        "remote_play": remote_play,
        "ps5_pro_enhanced": ps5_pro_enhanced,
        "max_offline_players": offline,
        "max_online_players": online,
        "download_size_bytes": pricing_parsed["download_size_bytes"],
        "spoken_languages_count": pricing_parsed["spoken_languages_count"],
        "screen_languages_count": pricing_parsed["screen_languages_count"],
        "content_rating": CONTENT_RATING_NORMALIZATION.get(rating_name, rating_name) if rating_name else None,
        "content_descriptors": list(dict.fromkeys(d["description"] for d in (content_rating.get("descriptors") or []) if d.get("description"))),
        "interactive_elements": list(dict.fromkeys(e["description"] for e in (content_rating.get("interactiveElements") or []) if e.get("description"))),
        "genres": list(dict.fromkeys(g["value"] for g in (raw.get("localizedGenres") or []) if g.get("value") and g.get("type") != "N/A")),
        "sub_genres": list(dict.fromkeys(g["value"] for g in (raw.get("localizedSubGenres") or []) if g.get("value") and g.get("type") != "N/A")),
        "synonyms": _split_csv_tags(raw.get("synonyms") or default_product.get("synonyms")),
        "acronyms": _split_csv_tags(raw.get("acronyms") or default_product.get("acronyms")),
        "title_ids": title_ids,
        "default_product_id": default_product.get("id"),
        "default_title_id": default_product.get("titleId"),
        "game_product_ids": game_product_ids,
        "addon_product_ids": addon_product_ids,
        "game_product_count": len(game_product_ids),
        "addon_product_count": len(addon_product_ids),
        "first_price_cents": int_or_none(first_price.get("price")),
        "first_price_at": parse_iso_ts(first_price.get("startDate")),
        "enriched_at": now,
    }

    media = {
        "concept_id": concept_id,
        "master_image_url": _first_image("MASTER"),
        "cover_image_url": _first_image("GAMEHUB_COVER_ART", "EDITION_KEY_ART"),
        "background_image_url": _first_image("BACKGROUND", "BACKGROUND_LAYER_ART"),
        "logo_image_url": _first_image("LOGO"),
        "screenshot_urls": screenshots,
        "trailer_urls": list(dict.fromkeys(v["url"] for v in videos if v.get("url"))),
        "trailer_hls_urls": list(dict.fromkeys(v["hlsUrl"] for v in videos if v.get("hlsUrl"))),
        "updated_at": now,
    }

    # Hash ONLY core price & discount fields so promo metadata / trending flips don't spam history.
    pricing_hash_payload = {
        "is_free": pricing_parsed["is_free"],
        "original_price_cents": pricing_parsed["original_price_cents"],
        "final_price_cents": pricing_parsed["final_price_cents"],
        "discount_pct": pricing_parsed["discount_pct"],
        "plus_final_price_cents": pricing_parsed["plus_final_price_cents"],
        "plus_discount_pct": pricing_parsed["plus_discount_pct"],
    }
    pricing = {
        "concept_id": concept_id,
        "default_sku_id": pricing_parsed["primary_sku_id"],
        "is_free": pricing_parsed["is_free"],
        "original_price_cents": pricing_parsed["original_price_cents"],
        "final_price_cents": pricing_parsed["final_price_cents"],
        "discount_pct": pricing_parsed["discount_pct"],
        "plus_final_price_cents": pricing_parsed["plus_final_price_cents"],
        "plus_discount_pct": pricing_parsed["plus_discount_pct"],
        "promo_id": pricing_parsed["promo_id"],
        "promo_start_at": pricing_parsed["promo_start_at"],
        "promo_end_at": pricing_parsed["promo_end_at"],
        "is_best_selling": default_product.get("isBestSelling"),
        "is_trending": default_product.get("isTrending"),
        "pricing_hash": compute_hash(pricing_hash_payload),
        "updated_at": now,
    }

    subs_core = {
        "subscription_brands": pricing_parsed["subscription_brands"],
        "subscription_collection_ids": pricing_parsed["subscription_collection_ids"],
    }
    subscriptions = {
        "concept_id": concept_id,
        **subs_core,
        "subscriptions_hash": compute_hash(subs_core),
        "updated_at": now,
    }

    ratings = {
        "concept_id": concept_id,
        **ratings_core,
        "ratings_hash": compute_hash(ratings_core),
        "updated_at": now,
    }

    return {"game": game, "media": media, "pricing": pricing, "subscriptions": subscriptions, "ratings": ratings}


def fetch_concepts_batch(
    http: PsnHttpClient,
    concept_ids: list[int],
    *,
    country: str = "US",
    language: str = "en-US",
    age: int = 99,
) -> list[dict[str, Any]]:
    if not concept_ids:
        return []
    data = http.get_json(
        CATALOG_CONCEPTS_URL,
        params={
            "conceptIds": ",".join(str(cid) for cid in concept_ids),
            "age": age,
            "country": country,
            "language": language,
        },
    )
    if not isinstance(data, list):
        raise RuntimeError(f"Expected list from catalog/v2/concepts, got {type(data).__name__}")
    return data


def _ensure_tables(bq: bigquery.Client, ds_id: str, location: str) -> None:
    day_snapshot = bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="snapshot_at")
    ensure_table(bq, f"{ds_id}.concepts", CONCEPTS_BQ_SCHEMA, clustering_fields=["concept_id"])
    ensure_table(bq, f"{ds_id}.games", GAMES_BQ_SCHEMA, clustering_fields=["concept_id"])
    ensure_table(bq, f"{ds_id}.media", MEDIA_BQ_SCHEMA, clustering_fields=["concept_id"])
    ensure_table(bq, f"{ds_id}.pricing", PRICING_BQ_SCHEMA, clustering_fields=["concept_id"])
    ensure_table(bq, f"{ds_id}.pricing_history", PRICING_HISTORY_BQ_SCHEMA, time_partitioning=day_snapshot, clustering_fields=["concept_id"])
    ensure_table(bq, f"{ds_id}.subscriptions", SUBSCRIPTIONS_BQ_SCHEMA, clustering_fields=["concept_id"])
    ensure_table(bq, f"{ds_id}.subscriptions_history", SUBSCRIPTIONS_HISTORY_BQ_SCHEMA, time_partitioning=day_snapshot, clustering_fields=["concept_id"])
    ensure_table(bq, f"{ds_id}.ratings", RATINGS_BQ_SCHEMA, clustering_fields=["concept_id"])
    ensure_table(bq, f"{ds_id}.ratings_history", RATINGS_HISTORY_BQ_SCHEMA, time_partitioning=day_snapshot, clustering_fields=["concept_id"])
    check_no_partition_expiration(
        bq,
        [f"{ds_id}.pricing_history", f"{ds_id}.subscriptions_history", f"{ds_id}.ratings_history"],
    )
    bq.query(
        load_sql("title_concept_map_view.sql", view_tbl=f"{ds_id}.title_concept_map", games_tbl=f"{ds_id}.games"),
        location=location,
    ).result()


def run_details_sync(
    *,
    only_dirty: bool = False,
    limit: int | None = None,
    explicit_concept_ids: list[int] | None = None,
    batch_size: int | None = None,
    flush_size: int | None = None,
    env_file: Path | str | None = None,
) -> dict[str, int]:
    project, dataset, staging, location = bq_env(env_file)
    npsso = load_npsso()
    country = os.getenv("PSN_COUNTRY", "US").strip() or "US"
    language = os.getenv("PSN_LANGUAGE", "en-US").strip() or "en-US"
    age = int(os.getenv("PSN_AGE", "99"))
    interval = float(os.getenv("PSN_REQUEST_INTERVAL_SECONDS", "3.0"))
    effective_batch = batch_size or int(os.getenv("PSN_CONCEPT_BATCH_SIZE", "500"))
    effective_flush = flush_size or int(os.getenv("PSN_DETAILS_FLUSH_SIZE", "2500"))

    ds_id = f"{project}.{dataset}"
    stg_id = f"{project}.{staging}"
    concepts_tbl = f"{ds_id}.concepts"
    games_tbl, games_stg = f"{ds_id}.games", f"{stg_id}.games_staging"
    media_tbl, media_stg = f"{ds_id}.media", f"{stg_id}.media_staging"
    pricing_tbl, pricing_stg, pricing_hist_tbl = f"{ds_id}.pricing", f"{stg_id}.pricing_staging", f"{ds_id}.pricing_history"
    subs_tbl, subs_stg, subs_hist_tbl = f"{ds_id}.subscriptions", f"{stg_id}.subscriptions_staging", f"{ds_id}.subscriptions_history"
    ratings_tbl, ratings_stg, ratings_hist_tbl = f"{ds_id}.ratings", f"{stg_id}.ratings_staging", f"{ds_id}.ratings_history"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id)
    _ensure_tables(bq, ds_id, location)

    run_id = uuid.uuid4().hex
    started_at = datetime.now(timezone.utc)
    sync_mode = "DIRTY" if only_dirty else "FULL"
    fetched = games_inserted = pricing_changes = subs_changes = ratings_changes = errors = 0
    buf: list[dict[str, dict[str, Any]]] = []

    def _flush() -> None:
        nonlocal games_inserted, pricing_changes, subs_changes, ratings_changes
        if not buf:
            return
        games_rows = list({s["game"]["concept_id"]: s["game"] for s in buf}.values())
        media_rows = list({s["media"]["concept_id"]: s["media"] for s in buf}.values())
        pricing_rows = list({s["pricing"]["concept_id"]: s["pricing"] for s in buf}.values())
        subs_rows = list({s["subscriptions"]["concept_id"]: s["subscriptions"] for s in buf}.values())
        ratings_rows = list({s["ratings"]["concept_id"]: s["ratings"] for s in buf}.values())

        load_rows_parquet(bq, games_stg, games_rows, GAMES_STAGING_BQ_SCHEMA, location=location)
        load_rows_parquet(bq, media_stg, media_rows, MEDIA_BQ_SCHEMA, location=location)
        load_rows_parquet(bq, pricing_stg, pricing_rows, PRICING_BQ_SCHEMA, location=location)
        load_rows_parquet(bq, subs_stg, subs_rows, SUBSCRIPTIONS_BQ_SCHEMA, location=location)
        load_rows_parquet(bq, ratings_stg, ratings_rows, RATINGS_BQ_SCHEMA, location=location)

        bq.query(
            load_sql("details_update_concepts.sql", concepts_tbl=concepts_tbl, games_tbl=games_tbl, staging_tbl=games_stg),
            location=location,
        ).result()

        g_job = bq.query(load_sql("games_merge.sql", games_tbl=games_tbl, staging_tbl=games_stg), location=location)
        g_job.result()
        games_inserted += int(g_job.dml_stats.inserted_row_count or 0)

        bq.query(load_sql("media_merge.sql", media_tbl=media_tbl, staging_tbl=media_stg), location=location).result()

        ph_job = bq.query(
            load_sql("pricing_history.sql", history_tbl=pricing_hist_tbl, staging_tbl=pricing_stg, pricing_tbl=pricing_tbl),
            location=location,
        )
        ph_job.result()
        pricing_changes += int(ph_job.dml_stats.inserted_row_count or 0)
        bq.query(load_sql("pricing_merge.sql", pricing_tbl=pricing_tbl, staging_tbl=pricing_stg), location=location).result()

        sh_job = bq.query(
            load_sql("subscriptions_history.sql", history_tbl=subs_hist_tbl, staging_tbl=subs_stg, subscriptions_tbl=subs_tbl),
            location=location,
        )
        sh_job.result()
        subs_changes += int(sh_job.dml_stats.inserted_row_count or 0)
        bq.query(load_sql("subscriptions_merge.sql", subscriptions_tbl=subs_tbl, staging_tbl=subs_stg), location=location).result()

        rh_job = bq.query(
            load_sql("ratings_history.sql", history_tbl=ratings_hist_tbl, staging_tbl=ratings_stg, ratings_tbl=ratings_tbl),
            location=location,
        )
        rh_job.result()
        ratings_changes += int(rh_job.dml_stats.inserted_row_count or 0)
        bq.query(load_sql("ratings_merge.sql", ratings_tbl=ratings_tbl, staging_tbl=ratings_stg), location=location).result()

        logger.info(
            "Flushed %d concepts -> new_games=%d pricing_hist=%d sub_hist=%d rating_hist=%d (fetched=%d)",
            len(games_rows), games_inserted, pricing_changes, subs_changes, ratings_changes, fetched,
        )
        buf.clear()

    try:
        if explicit_concept_ids is not None:
            targets = list(dict.fromkeys(explicit_concept_ids))[:limit]
        else:
            q_params: list[bigquery.ScalarQueryParameter] = []
            limit_clause = ""
            if limit is not None:
                limit_clause = "LIMIT @limit"
                q_params.append(bigquery.ScalarQueryParameter("limit", "INT64", int(limit)))
            where_clause = "WHERE needs_detail_refresh = TRUE" if only_dirty else ""
            sql = load_sql("details_pending.sql", concepts_tbl=concepts_tbl, where_clause=where_clause, limit_clause=limit_clause)
            q_cfg = bigquery.QueryJobConfig(query_parameters=q_params) if q_params else None
            targets = [int(r["concept_id"]) for r in bq.query(sql, job_config=q_cfg, location=location).result()]

        logger.info("Starting details sync run_id=%s mode=%s targets=%d batch_size=%d", run_id, sync_mode, len(targets), effective_batch)
        with PsnHttpClient(npsso, country=country, language=language, min_interval_seconds=interval) as http:
            batches = [targets[i : i + effective_batch] for i in range(0, len(targets), effective_batch)]
            for idx, batch in enumerate(batches, 1):
                raw_items = fetch_concepts_batch(http, batch, country=country, language=language, age=age)
                now = datetime.now(timezone.utc)
                if len(raw_items) != len(batch):
                    logger.warning("Requested %d concepts but received %d items", len(batch), len(raw_items))
                for raw in raw_items:
                    slices = parse_concept(raw, now)
                    if not slices["game"]["fetch_success"]:
                        errors += 1
                    buf.append(slices)
                    fetched += 1
                if len(buf) >= effective_flush or idx == len(batches):
                    _flush()

        total_changes = pricing_changes + subs_changes + ratings_changes
        record_run(
            bq, ds_id, run_id=run_id, pipeline_name="details", sync_mode=sync_mode,
            started_at=started_at, status="SUCCESS",
            fetched=fetched, inserted=games_inserted, updated=total_changes,
            secret=npsso, location=location,
        )
        logger.info(
            "details SUCCESS run_id=%s fetched=%d games_inserted=%d pricing=%d subs=%d ratings=%d errors=%d",
            run_id, fetched, games_inserted, pricing_changes, subs_changes, ratings_changes, errors,
        )
        return {
            "fetched": fetched,
            "games_inserted": games_inserted,
            "pricing_changes": pricing_changes,
            "subscriptions_changes": subs_changes,
            "ratings_changes": ratings_changes,
            "errors": errors,
        }
    except KeyboardInterrupt:
        logger.warning("Interrupted by user; flushing %d buffered concept(s)...", len(buf))
        _flush()
        record_run(
            bq, ds_id, run_id=run_id, pipeline_name="details", sync_mode=sync_mode,
            started_at=started_at, status="INTERRUPTED",
            fetched=fetched, inserted=games_inserted, updated=pricing_changes + subs_changes + ratings_changes,
            error_message="KeyboardInterrupt", secret=npsso, location=location,
        )
        raise
    except Exception as exc:
        logger.error("details FAILED run_id=%s: %s", run_id, redact_secrets(str(exc), npsso))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="details", sync_mode=sync_mode,
            started_at=started_at, fetched=fetched, inserted=games_inserted,
            updated=pricing_changes + subs_changes + ratings_changes,
            error_message=str(exc), secret=npsso, location=location,
        )
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Batch-sync PlayStation concept details into BigQuery.")
    parser.add_argument("--only-dirty", action="store_true", help="Only fetch concepts with needs_detail_refresh = TRUE.")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--concept-ids", type=str, default=None, help="Comma-separated concept IDs to sync explicitly.")
    parser.add_argument("--batch-size", type=int, default=None)
    parser.add_argument("--flush-size", type=int, default=None)
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    explicit = [int(x.strip()) for x in args.concept_ids.split(",") if x.strip()] if args.concept_ids else None
    run_details_sync(
        only_dirty=args.only_dirty,
        limit=args.limit,
        explicit_concept_ids=explicit,
        batch_size=args.batch_size,
        flush_size=args.flush_size,
        env_file=args.env_file,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
