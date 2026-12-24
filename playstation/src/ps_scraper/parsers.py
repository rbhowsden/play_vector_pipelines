from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from decimal import ROUND_DOWN, Decimal
from typing import Any

PS_PLUS_ENTITLEMENT_ID = "IP9101-NPIA90005_00-PLUS00"
LEGACY_SUBSCRIPTION_BRANDS = frozenset({"PS_NOW"})
LEGACY_REWARD_ID_RE = re.compile(r"^IP9101-NPIA\d+_\d+-RWD-")

CONTENT_RATING_NORMALIZATION = {
    "ESRB_MATURE_17": "ESRB_MATURE",
}


def _parse_iso_ts(value: str | None) -> datetime | None:
    if not value or not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _format_bq_ts(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _safe_int(value: Any) -> int | None:
    if value is None or value == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _safe_float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _split_csv_tags(value: Any) -> list[str]:
    if not value:
        return []
    if isinstance(value, list):
        raw_items = [str(item) for item in value]
    else:
        raw_items = str(value).split(",")
    cleaned = [item.strip() for item in raw_items if item and item.strip()]
    return list(dict.fromkeys(cleaned))


def _apply_discount_cents(base_cents: int, discount_pct: int | float) -> int:
    if discount_pct <= 0:
        return base_cents
    if discount_pct >= 100:
        return 0
    discounted = Decimal(base_cents) * (Decimal(100) - Decimal(str(discount_pct))) / Decimal(100)
    return int(discounted.quantize(Decimal("1"), rounding=ROUND_DOWN))


def _is_disc_upgrade_sku(sku: dict[str, Any]) -> bool:
    entitlements = sku.get("entitlements") or []
    return any(e.get("featureType") == "DISC_REQUIRED" for e in entitlements)


def _is_entitlement_gated_sku(sku: dict[str, Any]) -> bool:
    eligibilities = sku.get("eligibilities") or []
    return any(str(el.get("operator") or "").upper() == "TRUE" for el in eligibilities)


def _is_trial_only_sku(sku: dict[str, Any]) -> bool:
    entitlements = sku.get("entitlements") or []
    has_trial = any(e.get("featureType") == "TRIAL" for e in entitlements)
    has_full = any(e.get("featureType") == "FULL_GAME" for e in entitlements)
    return has_trial and not has_full


def _select_primary_sku(skus: list[dict[str, Any]]) -> dict[str, Any] | None:
    candidates = [
        sku
        for sku in skus
        if not sku.get("offerOnlyFlag")
        and not _is_disc_upgrade_sku(sku)
        and not _is_entitlement_gated_sku(sku)
    ]
    if not candidates:
        return None

    non_trial = [sku for sku in candidates if not _is_trial_only_sku(sku)]
    pool = non_trial or candidates

    web_candidates = [
        sku for sku in pool if "WEB_STORE" in (sku.get("storeFronts") or [])
    ]
    pool = web_candidates or pool

    standard_pool = [sku for sku in pool if sku.get("type") == "STANDARD"]
    pool = standard_pool or pool

    full_game_pool = [
        sku
        for sku in pool
        if any(e.get("featureType") == "FULL_GAME" for e in (sku.get("entitlements") or []))
    ]
    pool = full_game_pool or pool

    priced_pool = [sku for sku in pool if sku.get("price") is not None]
    return priced_pool[0] if priced_pool else pool[0]


def _is_window_active(start_dt: datetime | None, end_dt: datetime | None, now: datetime) -> bool:
    if start_dt is not None and now < start_dt:
        return False
    if end_dt is not None and now >= end_dt:
        return False
    return True


def _extract_subscriptions(skus: list[dict[str, Any]], now: datetime) -> tuple[list[str], list[str]]:
    brands: set[str] = set()
    collection_ids: set[str] = set()
    for sku in skus:
        for collection in sku.get("contentCollections") or []:
            branding = str(collection.get("branding") or "")
            cid = str(collection.get("id") or "")
            if branding in LEGACY_SUBSCRIPTION_BRANDS or LEGACY_REWARD_ID_RE.match(cid):
                continue
            start_dt = _parse_iso_ts(collection.get("startDate"))
            end_dt = _parse_iso_ts(collection.get("endDate"))
            if not _is_window_active(start_dt, end_dt, now):
                continue
            if branding:
                brands.add(branding)
            if cid:
                collection_ids.add(cid)
    return sorted(brands), sorted(collection_ids)


def parse_sku_and_offers(
    skus: list[dict[str, Any]] | None,
    offers: dict[str, Any] | None,
    now: datetime,
) -> dict[str, Any]:
    sku_list = skus or []
    primary_sku = _select_primary_sku(sku_list)
    subscription_brands, subscription_collection_ids = _extract_subscriptions(sku_list, now)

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
        "subscription_brands": subscription_brands,
        "subscription_collection_ids": subscription_collection_ids,
        "download_size_bytes": None,
        "spoken_languages_count": 0,
        "screen_languages_count": 0,
    }

    if primary_sku is None:
        return result

    original_price = _safe_int(primary_sku.get("price"))
    result["original_price_cents"] = original_price
    result["is_free"] = original_price == 0

    spoken: set[str] = set()
    screen: set[str] = set()
    sizes: list[int] = []
    for ent in primary_sku.get("entitlements") or []:
        spoken.update(ent.get("spokenLanguages") or [])
        screen.update(ent.get("screenLanguages") or [])
        for pkg in ent.get("packages") or []:
            pkg_size = _safe_int(pkg.get("size"))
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

    osls_by_id: dict[str, dict[str, Any]] = {}
    for raw_osl in (offers or {}).get("osls") or []:
        if isinstance(raw_osl, str):
            try:
                parsed = json.loads(raw_osl)
            except json.JSONDecodeError:
                continue
        elif isinstance(raw_osl, dict):
            parsed = raw_osl
        else:
            continue
        oid = (parsed.get("metadata") or {}).get("id")
        if oid:
            osls_by_id[str(oid)] = parsed

    relevancy_entries: dict[str, tuple[datetime | None, datetime | None]] = {}
    sku_relevancy = (offers or {}).get("skuRelevancy") or []
    matched_relevancy = next(
        (entry for entry in sku_relevancy if entry.get("skuId") == primary_sku.get("id")),
        None,
    )
    if matched_relevancy is not None:
        for avail in matched_relevancy.get("offerAvailability") or []:
            oid = avail.get("offerId")
            if oid:
                relevancy_entries[str(oid)] = (
                    _parse_iso_ts(avail.get("startDate")),
                    _parse_iso_ts(avail.get("endDate")),
                )
    else:
        for oid, obj in osls_by_id.items():
            meta = obj.get("metadata") or {}
            relevancy_entries[oid] = (
                _parse_iso_ts(meta.get("start")),
                _parse_iso_ts(meta.get("end")),
            )

    regular_pct = 0
    regular_meta: tuple[int | None, datetime | None, datetime | None] | None = None
    standalone_plus_pct = 0
    stacked_plus_pct = 0
    plus_meta: tuple[int | None, datetime | None, datetime | None] | None = None

    for oid, (rel_start, rel_end) in relevancy_entries.items():
        osl = osls_by_id.get(oid)
        if not osl:
            continue
        meta = osl.get("metadata") or {}
        start_dt = rel_start or _parse_iso_ts(meta.get("start"))
        end_dt = rel_end or _parse_iso_ts(meta.get("end"))
        if not _is_window_active(start_dt, end_dt, now):
            continue

        item_reward = (osl.get("reward") or {}).get("itemReward") or {}
        discount = item_reward.get("discount") or {}
        retail_pct = _safe_int((discount.get("percent") or {}).get("retail"))
        if retail_pct is None or retail_pct <= 0:
            continue

        qual = osl.get("qualification") or {}
        criteria = qual.get("criteria") or {}
        entitled_to = criteria.get("entitledTo")
        branding = ((meta.get("display") or {}).get("branding") or "").upper()
        offer_meta = (_safe_int(meta.get("promoId")), start_dt, end_dt)

        is_plus_discount = (
            branding == "PS_PLUS" or entitled_to == PS_PLUS_ENTITLEMENT_ID
        ) and retail_pct < 100

        if is_plus_discount:
            if item_reward.get("stackOnly"):
                if retail_pct > stacked_plus_pct:
                    stacked_plus_pct = retail_pct
                    plus_meta = offer_meta
            else:
                if retail_pct > standalone_plus_pct:
                    standalone_plus_pct = retail_pct
                    plus_meta = offer_meta
        elif not criteria and not meta.get("exclusive"):
            if retail_pct > regular_pct:
                regular_pct = retail_pct
                regular_meta = offer_meta

    if stacked_plus_pct > 0:
        plus_pct = min(100, regular_pct + stacked_plus_pct)
    else:
        plus_pct = max(regular_pct, standalone_plus_pct)

    chosen_meta = regular_meta or plus_meta
    result["discount_pct"] = regular_pct
    result["final_price_cents"] = _apply_discount_cents(original_price, regular_pct)
    result["plus_discount_pct"] = plus_pct
    result["plus_final_price_cents"] = _apply_discount_cents(original_price, plus_pct)
    if chosen_meta is not None:
        result["promo_id"] = chosen_meta[0]
        result["promo_start_at"] = _format_bq_ts(chosen_meta[1])
        result["promo_end_at"] = _format_bq_ts(chosen_meta[2])

    return result


def _compute_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _extract_descriptions(
    raw: dict[str, Any],
    fallback: dict[str, Any] | None = None,
) -> tuple[str | None, str | None]:
    desc_map = {
        entry.get("type"): entry.get("desc")
        for entry in (raw.get("descriptions") or [])
        if entry.get("type") and entry.get("desc")
    }
    if fallback:
        for entry in fallback.get("descriptions") or []:
            dtype = entry.get("type")
            if dtype and entry.get("desc") and dtype not in desc_map:
                desc_map[dtype] = entry.get("desc")
    return desc_map.get("SHORT"), desc_map.get("LONG")


def _extract_release_info(
    raw_value: Any,
    now: datetime,
    localized_fallback: str | None = None,
) -> tuple[str | None, bool]:
    dt: datetime | None = None
    display: str | None = localized_fallback
    if isinstance(raw_value, dict):
        dt = _parse_iso_ts(raw_value.get("date"))
        display = raw_value.get("localizedDate") or raw_value.get("date") or display
    elif isinstance(raw_value, str):
        dt = _parse_iso_ts(raw_value)
        display = display or raw_value

    is_coming_soon = (dt is not None and dt > now) or (
        dt is None and bool(display) and "coming soon" in str(display).lower()
    )
    return _format_bq_ts(dt), is_coming_soon


def _extract_media(
    raw: dict[str, Any],
    fallback: dict[str, Any] | None = None,
) -> dict[str, Any]:
    primary_media = raw.get("media") or {}
    fallback_media = (fallback or {}).get("media") or {}

    primary_images = primary_media.get("images") or []
    fallback_images = fallback_media.get("images") or []
    primary_videos = primary_media.get("videos") or []
    fallback_videos = fallback_media.get("videos") or []

    def first_image(*types: str) -> str | None:
        for images in (primary_images, fallback_images):
            for t in types:
                for img in images:
                    if img.get("type") == t and img.get("url"):
                        return img["url"]
        return None

    screenshots = list(
        dict.fromkeys(
            img["url"] for img in primary_images if img.get("type") == "SCREENSHOT" and img.get("url")
        )
    )
    if not screenshots:
        screenshots = list(
            dict.fromkeys(
                img["url"]
                for img in fallback_images
                if img.get("type") == "SCREENSHOT" and img.get("url")
            )
        )

    videos = primary_videos or fallback_videos
    trailer_urls = list(dict.fromkeys(vid["url"] for vid in videos if vid.get("url")))
    trailer_hls_urls = list(dict.fromkeys(vid["hlsUrl"] for vid in videos if vid.get("hlsUrl")))

    return {
        "master_image_url": first_image("MASTER"),
        "cover_image_url": first_image("GAMEHUB_COVER_ART", "EDITION_KEY_ART"),
        "background_image_url": first_image("BACKGROUND", "BACKGROUND_LAYER_ART"),
        "logo_image_url": first_image("LOGO"),
        "screenshot_urls": screenshots,
        "trailer_urls": trailer_urls,
        "trailer_hls_urls": trailer_hls_urls,
    }


def _extract_star_rating(raw_rating: dict[str, Any] | None) -> dict[str, Any]:
    sr = raw_rating or {}
    total = _safe_int(sr.get("total"))
    score = _safe_float(sr.get("score"))
    if total is None or total == 0:
        score = None
    counts: dict[int, int] = {}
    for entry in sr.get("count") or []:
        s = _safe_int(entry.get("score"))
        cnt = _safe_int(entry.get("count"))
        if s in (1, 2, 3, 4, 5) and cnt is not None:
            counts[s] = cnt
    return {
        "star_rating_score": score,
        "star_rating_total": total,
        "star_5_count": counts.get(5),
        "star_4_count": counts.get(4),
        "star_3_count": counts.get(3),
        "star_2_count": counts.get(2),
        "star_1_count": counts.get(1),
    }


def _extract_compatibility_features(notices: list[dict[str, Any]] | None) -> dict[str, Any]:
    offline: int | None = None
    online: int | None = None
    vr_supported = False
    psvr2_supported = False
    online_play = False
    remote_play = False
    ps5_pro_enhanced = False

    for notice in notices or []:
        ntype = notice.get("type")
        val = notice.get("value")
        if ntype == "NO_OF_PLAYERS":
            offline = _safe_int(val)
        elif ntype in ("NO_OF_NETWORK_PLAYERS_PS_PLUS", "NO_OF_NETWORK_PLAYERS"):
            ival = _safe_int(val)
            if ival is not None:
                online = max(online or 0, ival)
                online_play = True
        elif ntype == "ONLINE_PLAY_MODE":
            if str(val or "").upper() not in ("", "NONE", "FALSE"):
                online_play = True
        elif ntype in ("PLAYSTATION_VR_REQUIRED", "PLAYSTATION_VR_ENABLED"):
            if val is not False:
                vr_supported = True
        elif ntype in ("CAESAR_HEADSET", "ASTON_CONTROLLER"):
            if val is not False:
                vr_supported = True
                psvr2_supported = True
        elif ntype == "REMOTE_PLAY_SUPPORTED" and bool(val):
            remote_play = True
        elif ntype == "GRAPHICS_ENHANCED" and bool(val):
            ps5_pro_enhanced = True

    return {
        "max_offline_players": offline,
        "max_online_players": online,
        "vr_supported": vr_supported,
        "psvr2_supported": psvr2_supported,
        "online_play": online_play,
        "remote_play": remote_play,
        "ps5_pro_enhanced": ps5_pro_enhanced,
    }


def _normalize_content_rating(name: str | None) -> str | None:
    if not name:
        return None
    return CONTENT_RATING_NORMALIZATION.get(name, name)


def parse_concept(raw: dict[str, Any], now: datetime) -> dict[str, dict[str, Any]]:
    concept_id = int(raw["id"])
    raw_json = json.dumps(raw, separators=(",", ":"), ensure_ascii=False)
    enriched_at = _format_bq_ts(now)

    if "errorCode" in raw:
        error_code = _safe_int(raw.get("errorCode"))
        game = {
            "concept_id": concept_id,
            "fetch_success": False,
            "error_code": error_code,
            "name": None,
            "name_en": None,
            "publisher_name": None,
            "short_description": None,
            "long_description": None,
            "release_date": None,
            "is_coming_soon": False,
            "ps4": False,
            "ps5": False,
            "vr_supported": False,
            "psvr2_supported": False,
            "online_play": False,
            "remote_play": False,
            "ps5_pro_enhanced": False,
            "max_offline_players": None,
            "max_online_players": None,
            "download_size_bytes": None,
            "spoken_languages_count": 0,
            "screen_languages_count": 0,
            "content_rating": None,
            "content_descriptors": [],
            "interactive_elements": [],
            "genres": [],
            "sub_genres": [],
            "synonyms": [],
            "acronyms": [],
            "title_ids": [],
            "default_product_id": None,
            "default_title_id": None,
            "game_product_ids": [],
            "addon_product_ids": [],
            "game_product_count": 0,
            "addon_product_count": 0,
            "first_price_cents": None,
            "first_price_at": None,
            "raw_json": raw_json,
            "enriched_at": enriched_at,
        }
        media = {
            "concept_id": concept_id,
            "master_image_url": None,
            "cover_image_url": None,
            "background_image_url": None,
            "logo_image_url": None,
            "screenshot_urls": [],
            "trailer_urls": [],
            "trailer_hls_urls": [],
            "updated_at": enriched_at,
        }
        pricing = {
            "concept_id": concept_id,
            "default_sku_id": None,
            "is_free": False,
            "original_price_cents": None,
            "final_price_cents": None,
            "discount_pct": None,
            "plus_final_price_cents": None,
            "plus_discount_pct": None,
            "promo_id": None,
            "promo_start_at": None,
            "promo_end_at": None,
            "is_best_selling": None,
            "is_trending": None,
            "pricing_hash": _compute_hash({"concept_id": concept_id, "error_code": error_code}),
            "updated_at": enriched_at,
        }
        subscriptions = {
            "concept_id": concept_id,
            "subscription_brands": [],
            "subscription_collection_ids": [],
            "subscriptions_hash": _compute_hash({"concept_id": concept_id, "error_code": error_code}),
            "updated_at": enriched_at,
        }
        ratings = {
            "concept_id": concept_id,
            "star_rating_score": None,
            "star_rating_total": None,
            "star_5_count": None,
            "star_4_count": None,
            "star_3_count": None,
            "star_2_count": None,
            "star_1_count": None,
            "ratings_hash": _compute_hash({"concept_id": concept_id, "error_code": error_code}),
            "updated_at": enriched_at,
        }
        return {
            "game": game,
            "media": media,
            "pricing": pricing,
            "subscriptions": subscriptions,
            "ratings": ratings,
        }

    default_product = raw.get("defaultProduct") or {}
    short_desc, long_desc = _extract_descriptions(raw, fallback=default_product)
    release_date, is_coming_soon = _extract_release_info(
        raw.get("releaseDate") or default_product.get("releaseDate"),
        now,
        localized_fallback=default_product.get("localizedReleaseDate"),
    )

    categorized = {
        grp.get("topCategory"): list(dict.fromkeys(grp.get("ids") or []))
        for grp in (raw.get("categorizedProducts") or [])
        if grp.get("topCategory")
    }
    game_product_ids = categorized.get("GAME", [])
    addon_product_ids = categorized.get("ADD_ON", [])

    pricing_parsed = parse_sku_and_offers(
        default_product.get("skus"),
        default_product.get("offers"),
        now,
    )
    first_price = default_product.get("firstPrice") or {}
    star_rating = _extract_star_rating(raw.get("starRating") or default_product.get("starRating"))
    content_rating = raw.get("contentRating") or default_product.get("contentRating") or {}
    compat_notices = raw.get("compatibilityNotices") or default_product.get("compatibilityNotices") or []
    compat = _extract_compatibility_features(compat_notices)
    media_urls = _extract_media(raw, fallback=default_product)

    genres = list(
        dict.fromkeys(
            g["value"]
            for g in (raw.get("localizedGenres") or [])
            if g.get("value") and g.get("type") != "N/A"
        )
    )
    sub_genres = list(
        dict.fromkeys(
            g["value"]
            for g in (raw.get("localizedSubGenres") or [])
            if g.get("value") and g.get("type") != "N/A"
        )
    )
    title_ids = sorted(set(raw.get("titleIds") or []))
    target_platforms = set(default_product.get("targetPlatforms") or [])
    ps4 = ("PS4" in target_platforms) or any(tid.startswith("CUSA") for tid in title_ids)
    ps5 = ("PS5" in target_platforms) or any(tid.startswith("PPSA") for tid in title_ids)

    descriptors = list(
        dict.fromkeys(
            d["description"]
            for d in (content_rating.get("descriptors") or [])
            if d.get("description")
        )
    )
    interactive = list(
        dict.fromkeys(
            el["description"]
            for el in (content_rating.get("interactiveElements") or [])
            if el.get("description")
        )
    )

    game = {
        "concept_id": concept_id,
        "fetch_success": True,
        "error_code": None,
        "name": raw.get("name"),
        "name_en": raw.get("nameEn"),
        "publisher_name": raw.get("publisherName"),
        "short_description": short_desc,
        "long_description": long_desc,
        "release_date": release_date,
        "is_coming_soon": is_coming_soon,
        "ps4": ps4,
        "ps5": ps5,
        "vr_supported": compat["vr_supported"],
        "psvr2_supported": compat["psvr2_supported"],
        "online_play": compat["online_play"],
        "remote_play": compat["remote_play"],
        "ps5_pro_enhanced": compat["ps5_pro_enhanced"],
        "max_offline_players": compat["max_offline_players"],
        "max_online_players": compat["max_online_players"],
        "download_size_bytes": pricing_parsed["download_size_bytes"],
        "spoken_languages_count": pricing_parsed["spoken_languages_count"],
        "screen_languages_count": pricing_parsed["screen_languages_count"],
        "content_rating": _normalize_content_rating(content_rating.get("name")),
        "content_descriptors": descriptors,
        "interactive_elements": interactive,
        "genres": genres,
        "sub_genres": sub_genres,
        "synonyms": _split_csv_tags(raw.get("synonyms") or default_product.get("synonyms")),
        "acronyms": _split_csv_tags(raw.get("acronyms") or default_product.get("acronyms")),
        "title_ids": title_ids,
        "default_product_id": default_product.get("id"),
        "default_title_id": default_product.get("titleId"),
        "game_product_ids": game_product_ids,
        "addon_product_ids": addon_product_ids,
        "game_product_count": len(game_product_ids),
        "addon_product_count": len(addon_product_ids),
        "first_price_cents": _safe_int(first_price.get("price")),
        "first_price_at": _format_bq_ts(_parse_iso_ts(first_price.get("startDate"))),
        "raw_json": raw_json,
        "enriched_at": enriched_at,
    }

    media = {
        "concept_id": concept_id,
        **media_urls,
        "updated_at": enriched_at,
    }

    pricing_core = {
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
    }
    pricing = {
        "concept_id": concept_id,
        **pricing_core,
        "pricing_hash": _compute_hash(pricing_core),
        "updated_at": enriched_at,
    }

    subscriptions_core = {
        "subscription_brands": pricing_parsed["subscription_brands"],
        "subscription_collection_ids": pricing_parsed["subscription_collection_ids"],
    }
    subscriptions = {
        "concept_id": concept_id,
        **subscriptions_core,
        "subscriptions_hash": _compute_hash(subscriptions_core),
        "updated_at": enriched_at,
    }

    ratings = {
        "concept_id": concept_id,
        **star_rating,
        "ratings_hash": _compute_hash(star_rating),
        "updated_at": enriched_at,
    }

    return {
        "game": game,
        "media": media,
        "pricing": pricing,
        "subscriptions": subscriptions,
        "ratings": ratings,
    }


def parse_product(raw: dict[str, Any], concept_id: int, now: datetime) -> dict[str, Any]:
    product_id = str(raw["id"])
    raw_json = json.dumps(raw, separators=(",", ":"), ensure_ascii=False)
    enriched_at = _format_bq_ts(now)

    skus = raw.get("skus") or []
    pricing = parse_sku_and_offers(skus, raw.get("offers"), now)
    edition = raw.get("edition") or {}
    first_price = raw.get("firstPrice") or {}
    release_date, _ = _extract_release_info(
        raw.get("releaseDate"),
        now,
        localized_fallback=raw.get("localizedReleaseDate"),
    )

    full_game_concept_ids: set[int] = set()
    entitlement_ids: set[str] = set()
    for sku in skus:
        for ent in sku.get("entitlements") or []:
            eid = ent.get("id")
            if eid:
                entitlement_ids.add(str(eid))
            if ent.get("featureType") == "FULL_GAME":
                ecid = _safe_int(ent.get("conceptId"))
                if ecid is not None:
                    full_game_concept_ids.add(ecid)

    row: dict[str, Any] = {
        "product_id": product_id,
        "concept_id": _safe_int(raw.get("conceptId")) or concept_id,
        "title_id": raw.get("titleId"),
        "name": raw.get("name"),
        "top_category": raw.get("topCategory"),
        "store_classification": raw.get("storeClassification"),
        "store_display_classification": raw.get("storeDisplayClassification"),
        "edition_name": edition.get("name") or None,
        "edition_type": edition.get("type") or None,
        "edition_features": list(dict.fromkeys(edition.get("features") or [])),
        "is_default_product": bool(raw.get("isDefaultProduct", False)),
        "storefronts": list(dict.fromkeys(raw.get("storeFronts") or [])),
        "target_platforms": list(dict.fromkeys(raw.get("targetPlatforms") or [])),
        "release_date": release_date,
        "primary_sku_id": pricing["primary_sku_id"],
        "is_free": pricing["is_free"],
        "original_price_cents": pricing["original_price_cents"],
        "final_price_cents": pricing["final_price_cents"],
        "discount_pct": pricing["discount_pct"],
        "plus_final_price_cents": pricing["plus_final_price_cents"],
        "plus_discount_pct": pricing["plus_discount_pct"],
        "promo_id": pricing["promo_id"],
        "promo_start_at": pricing["promo_start_at"],
        "promo_end_at": pricing["promo_end_at"],
        "first_price_cents": _safe_int(first_price.get("price")),
        "first_price_at": _format_bq_ts(_parse_iso_ts(first_price.get("startDate"))),
        "subscription_brands": pricing["subscription_brands"],
        "subscription_collection_ids": pricing["subscription_collection_ids"],
        "entitlement_full_game_concept_ids": sorted(full_game_concept_ids),
        "entitlement_ids": sorted(entitlement_ids),
    }

    hash_fields = {
        "name": row["name"],
        "top_category": row["top_category"],
        "store_display_classification": row["store_display_classification"],
        "edition_name": row["edition_name"],
        "edition_features": row["edition_features"],
        "is_default_product": row["is_default_product"],
        "storefronts": row["storefronts"],
        "target_platforms": row["target_platforms"],
        "release_date": row["release_date"],
        "primary_sku_id": row["primary_sku_id"],
        "is_free": row["is_free"],
        "original_price_cents": row["original_price_cents"],
        "final_price_cents": row["final_price_cents"],
        "discount_pct": row["discount_pct"],
        "plus_final_price_cents": row["plus_final_price_cents"],
        "plus_discount_pct": row["plus_discount_pct"],
        "promo_id": row["promo_id"],
        "promo_start_at": row["promo_start_at"],
        "promo_end_at": row["promo_end_at"],
        "subscription_brands": row["subscription_brands"],
        "subscription_collection_ids": row["subscription_collection_ids"],
        "entitlement_full_game_concept_ids": row["entitlement_full_game_concept_ids"],
    }
    row["content_hash"] = _compute_hash(hash_fields)
    row["raw_json"] = raw_json
    row["enriched_at"] = enriched_at
    return row
