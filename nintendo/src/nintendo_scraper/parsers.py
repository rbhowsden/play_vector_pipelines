from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

MIN_VALID_YEAR = 1970
MAX_VALID_YEAR = 2099

NINTENDO_CDN_IMAGE_BASE = "https://assets.nintendo.com/image/upload/f_auto/q_auto"
NINTENDO_CDN_VIDEO_BASE = "https://assets.nintendo.com/video/upload"
NINTENDO_STORE_BASE = "https://www.nintendo.com"

ESRB_CODE_NORMALIZATION: dict[str, str] = {
    "EC": "ESRB_EARLY_CHILDHOOD",
    "E": "ESRB_EVERYONE",
    "E10": "ESRB_EVERYONE_10",
    "E10+": "ESRB_EVERYONE_10",
    "T": "ESRB_TEEN",
    "M": "ESRB_MATURE",
    "AO": "ESRB_ADULTS_ONLY",
    "RP": "ESRB_RATING_PENDING",
    "UR": "ESRB_UNRATED",
}

_APOLLO_SKU_RE = re.compile(r'Product:\{"sku":"([^"]+)"\}')


def parse_iso_ts(value: str | None) -> datetime | None:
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
    dt = dt.astimezone(timezone.utc)
    if not (MIN_VALID_YEAR <= dt.year <= MAX_VALID_YEAR):
        return None
    return dt


def format_bq_ts(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _safe_int(value: Any) -> int | None:
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _safe_float(value: Any) -> float | None:
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _clean_str(value: Any) -> str | None:
    if value is None or not isinstance(value, str):
        return None
    cleaned = value.strip()
    return cleaned or None


def _unique_strings(values: Any) -> list[str]:
    if not values or not isinstance(values, (list, tuple, set)):
        return []
    out: list[str] = []
    seen: set[str] = set()
    for val in values:
        text = _clean_str(val) if isinstance(val, str) else None
        if text and text not in seen:
            seen.add(text)
            out.append(text)
    return out


def _price_to_cents(value: Any) -> int | None:
    if value is None or value == "" or isinstance(value, bool):
        return None
    try:
        dec = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    if dec < 0:
        return None
    return int((dec * Decimal("100")).quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _compute_discount_pct(original_cents: int | None, final_cents: int | None) -> int | None:
    if original_cents is None or final_cents is None:
        return None
    if original_cents <= 0:
        return 0
    if final_cents >= original_cents:
        return 0
    pct = (Decimal(original_cents - final_cents) * Decimal("100")) / Decimal(original_cents)
    return int(pct.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def _compute_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def resolve_image_url(value: Any) -> str | None:
    if isinstance(value, dict):
        url = _clean_str(value.get("url"))
        if url:
            return url
        value = value.get("publicId")
    text = _clean_str(value)
    if not text:
        return None
    if text.startswith("http://") or text.startswith("https://"):
        return text
    if text.startswith("//"):
        return f"https:{text}"
    return f"{NINTENDO_CDN_IMAGE_BASE}/{text.lstrip('/')}"


def resolve_video_urls(public_id: Any) -> tuple[str | None, str | None]:
    text = _clean_str(public_id)
    if not text:
        return None, None
    if text.startswith("http://") or text.startswith("https://"):
        if text.endswith(".m3u8"):
            return None, text
        return text, None
    clean_id = text.lstrip("/")
    if clean_id.endswith(".mp4"):
        base_id = clean_id[:-4]
    elif clean_id.endswith(".m3u8"):
        base_id = clean_id[:-5]
    else:
        base_id = clean_id
    mp4_url = f"{NINTENDO_CDN_VIDEO_BASE}/{base_id}.mp4"
    hls_url = f"{NINTENDO_CDN_VIDEO_BASE}/sp_full_hd/{base_id}.m3u8"
    return mp4_url, hls_url


def normalize_esrb_rating(code: str | None) -> str | None:
    cleaned = _clean_str(code)
    if not cleaned:
        return None
    upper = cleaned.upper()
    if upper in ESRB_CODE_NORMALIZATION:
        return ESRB_CODE_NORMALIZATION[upper]
    # Handle compilation ratings like "E-E10" or "T-M"
    if "-" in upper:
        parts = [p.strip() for p in upper.split("-") if p.strip()]
        if parts and parts[-1] in ESRB_CODE_NORMALIZATION:
            return ESRB_CODE_NORMALIZATION[parts[-1]]
    return upper


def extract_sku_from_ref(ref: Any) -> str | None:
    if isinstance(ref, str):
        m = _APOLLO_SKU_RE.search(ref)
        return m.group(1).strip() if m else None
    if isinstance(ref, dict):
        if "__ref" in ref:
            return extract_sku_from_ref(ref["__ref"])
        sku = _clean_str(str(ref["sku"])) if ref.get("sku") is not None else None
        if sku:
            return sku
        if "product" in ref:
            return extract_sku_from_ref(ref["product"])
    return None


def _extract_media_from_algolia(hit: dict[str, Any], sku: str, updated_at: str) -> dict[str, Any]:
    hero_image_url = resolve_image_url(hit.get("productImage"))
    square_image_url = resolve_image_url(hit.get("productImageSquare"))

    screenshot_urls: list[str] = []
    trailer_mp4_urls: list[str] = []
    trailer_hls_urls: list[str] = []

    for item in hit.get("productGallery") or []:
        if not isinstance(item, dict):
            continue
        rtype = str(item.get("resourceType") or "").lower()
        pid = item.get("publicId") or item.get("url")
        if rtype == "video":
            mp4, hls = resolve_video_urls(pid)
            if mp4 and mp4 not in trailer_mp4_urls:
                trailer_mp4_urls.append(mp4)
            if hls and hls not in trailer_hls_urls:
                trailer_hls_urls.append(hls)
        elif rtype == "image" or not rtype:
            img = resolve_image_url(pid)
            if img and img not in screenshot_urls:
                screenshot_urls.append(img)

    return {
        "sku": sku,
        "hero_image_url": hero_image_url,
        "square_image_url": square_image_url,
        "screenshot_urls": screenshot_urls,
        "trailer_mp4_urls": trailer_mp4_urls,
        "trailer_hls_urls": trailer_hls_urls,
        "updated_at": updated_at,
    }


def _extract_pricing_from_algolia(
    hit: dict[str, Any],
    sku: str,
    nsuid: str | None,
    updated_at: str,
) -> dict[str, Any]:
    price = hit.get("price") or {}
    eshop = hit.get("eshopDetails") or {}

    reg_cents = _price_to_cents(eshop.get("regularPrice"))
    if reg_cents is None:
        reg_cents = _price_to_cents(price.get("regPrice"))

    sale_cents = _price_to_cents(eshop.get("discountPrice"))
    if sale_cents is None:
        sale_cents = _price_to_cents(price.get("salePrice"))

    final_cents = _price_to_cents(price.get("finalPrice"))
    if final_cents is None:
        final_cents = sale_cents if sale_cents is not None else reg_cents
    if reg_cents is None and final_cents is not None:
        reg_cents = final_cents

    is_discounted = bool(price.get("discounted")) or (
        reg_cents is not None and final_cents is not None and final_cents < reg_cents
    )
    if not is_discounted:
        sale_cents = None
    elif sale_cents is None:
        sale_cents = final_cents

    if reg_cents is not None and final_cents is not None and reg_cents < final_cents:
        reg_cents = final_cents

    amount_off_cents = (
        max(0, reg_cents - final_cents)
        if (is_discounted and reg_cents is not None and final_cents is not None)
        else _price_to_cents(price.get("amountOff"))
    )
    discount_pct = _compute_discount_pct(reg_cents, final_cents)
    is_free = reg_cents == 0 and final_cents == 0

    promo_start_at = (
        format_bq_ts(parse_iso_ts(eshop.get("discountPriceStart"))) if is_discounted else None
    )
    promo_end_at = (
        format_bq_ts(parse_iso_ts(eshop.get("discountPriceEnd"))) if is_discounted else None
    )

    currency_code = _clean_str(eshop.get("currency")) or ("USD" if final_cents is not None else None)
    is_purchasable = bool(eshop.get("isPurchasable")) if "isPurchasable" in eshop else bool(hit.get("isSalableQty"))
    is_preorderable = bool(eshop.get("isPreorderable"))
    price_range = _clean_str(hit.get("priceRange"))

    hash_payload = {
        "currency_code": currency_code,
        "is_free": is_free,
        "is_purchasable": is_purchasable,
        "is_preorderable": is_preorderable,
        "is_discounted": is_discounted,
        "original_price_cents": reg_cents,
        "final_price_cents": final_cents,
        "sale_price_cents": sale_cents,
        "discount_pct": discount_pct,
        "promo_start_at": promo_start_at,
        "promo_end_at": promo_end_at,
    }

    return {
        "sku": sku,
        "nsuid": nsuid,
        "currency_code": currency_code,
        "is_free": is_free,
        "is_purchasable": is_purchasable,
        "is_preorderable": is_preorderable,
        "is_discounted": is_discounted,
        "original_price_cents": reg_cents,
        "final_price_cents": final_cents,
        "sale_price_cents": sale_cents,
        "amount_off_cents": amount_off_cents,
        "discount_pct": discount_pct,
        "price_range": price_range,
        "promo_start_at": promo_start_at,
        "promo_end_at": promo_end_at,
        "pricing_hash": _compute_hash(hash_payload),
        "updated_at": updated_at,
    }


def _extract_rankings_from_algolia(
    hit: dict[str, Any],
    sku: str,
    updated_at: str,
) -> dict[str, Any]:
    popularity_rank = _safe_int(hit.get("popularityRank"))
    trending_rank = _safe_int(hit.get("trendingRank"))
    raw_not_bad = _safe_float(hit.get("notBadScore"))
    not_bad_score = round(raw_not_bad, 6) if raw_not_bad is not None else None
    featured_product = bool(hit.get("featuredProduct"))

    hash_payload = {
        "popularity_rank": popularity_rank,
        "trending_rank": trending_rank,
        "not_bad_score": not_bad_score,
        "featured_product": featured_product,
    }

    return {
        "sku": sku,
        "popularity_rank": popularity_rank,
        "trending_rank": trending_rank,
        "not_bad_score": not_bad_score,
        "featured_product": featured_product,
        "rankings_hash": _compute_hash(hash_payload),
        "updated_at": updated_at,
    }


def parse_algolia_hit(hit: dict[str, Any], now: datetime) -> dict[str, dict[str, Any]]:
    sku = _clean_str(str(hit.get("sku") or hit.get("objectID") or ""))
    if not sku:
        raise ValueError("Algolia hit missing both 'sku' and 'objectID'.")

    nsuid = _clean_str(str(hit["nsuid"])) if hit.get("nsuid") is not None else None
    url_key = _clean_str(hit.get("urlKey"))
    raw_url = _clean_str(hit.get("url"))
    store_url = (
        f"{NINTENDO_STORE_BASE}{raw_url}"
        if raw_url and raw_url.startswith("/")
        else raw_url
    )
    synced_at = format_bq_ts(now) or ""

    # Strip Algolia highlight noise before archiving raw JSON
    clean_raw = {k: v for k, v in hit.items() if k != "_highlightResult"}
    algolia_raw_json = json.dumps(clean_raw, separators=(",", ":"), ensure_ascii=False)

    availability = _unique_strings(hit.get("availability"))
    editions = _unique_strings(hit.get("editions"))
    editions_set = set(editions)
    availability_set = set(availability)

    release_dt = parse_iso_ts(hit.get("releaseDate"))
    eshop = hit.get("eshopDetails") or {}
    is_preorder = ("Pre-order" in availability_set) or bool(eshop.get("isPreorderable"))
    is_coming_soon = (
        ("Coming soon" in availability_set)
        or is_preorder
        or (release_dt is not None and release_dt > now)
    )

    dlc_type = _clean_str(hit.get("dlcType"))
    is_dlc = ("DLC" in editions_set) or bool(hit.get("isOnlyDlc"))
    is_only_dlc = bool(hit.get("isOnlyDlc"))
    has_dlc = bool(hit.get("hasDlc")) or ("Games with DLC" in editions_set)
    is_bundle = dlc_type in ("Bundle", "ROM Bundle")
    is_upgrade = bool(hit.get("isUpgrade")) or ("Upgrade pack" in editions_set)
    has_demo = ("Demo available" in editions_set) or bool(_clean_str(hit.get("demoNsuid")))
    is_digital = "Digital" in editions_set
    is_physical = "Physical" in editions_set

    nso_features = _unique_strings(hit.get("nsoFeatures"))
    nso_filter = _unique_strings(hit.get("nsoFeaturesFilter"))
    all_nso = _unique_strings(nso_features + nso_filter)
    all_nso_set = set(all_nso)
    top_level_filters = _unique_strings(hit.get("topLevelFilters"))

    content_rating_obj = hit.get("contentRating") or {}
    content_rating_code = _clean_str(hit.get("contentRatingCode")) or _clean_str(
        content_rating_obj.get("code")
    )
    if content_rating_code:
        content_rating_code = content_rating_code.upper()
    content_rating = normalize_esrb_rating(content_rating_code)

    content_descriptors: list[str] = []
    interactive_elements: list[str] = []
    for desc in hit.get("contentDescriptors") or []:
        if not isinstance(desc, dict):
            continue
        label = _clean_str(desc.get("label"))
        if not label:
            continue
        dtype = str(desc.get("type") or "").upper()
        if dtype == "INTERACTIVE_ELEMENT":
            if label not in interactive_elements:
                interactive_elements.append(label)
        else:
            if label not in content_descriptors:
                content_descriptors.append(label)

    # Filter out numeric internal mode codes (e.g. "3001") from playModes
    play_modes = [
        m for m in _unique_strings(hit.get("playModes")) if not m.isdigit()
    ]

    genres = _unique_strings(hit.get("gameGenreLabels")) or _unique_strings(hit.get("genres"))
    features = _unique_strings(hit.get("gameFeatureLabels"))
    ways_to_play = _unique_strings(hit.get("waysToPlayLabels"))
    accessibility_tags = _unique_strings(hit.get("gameAccessibilityTagLabels"))
    franchises = _unique_strings(hit.get("franchises"))
    core_platforms = _unique_strings(hit.get("corePlatforms"))
    collections = _unique_strings(hit.get("_collections"))

    platform = _clean_str(hit.get("platform"))
    platform_code = _clean_str(hit.get("platformCode"))
    is_switch = (
        platform == "Nintendo Switch"
        or platform_code == "NINTENDO_SWITCH"
        or "Nintendo Switch" in core_platforms
    )
    is_switch2 = (
        platform == "Nintendo Switch 2"
        or platform_code == "NINTENDO_SWITCH_2"
        or "Nintendo Switch 2" in core_platforms
    )

    product_row = {
        "sku": sku,
        "nsuid": nsuid,
        "url_key": url_key,
        "title": _clean_str(hit.get("title")),
        "platform": platform,
        "synced_at": synced_at,
    }

    catalog_game_row = {
        "sku": sku,
        "nsuid": nsuid,
        "url_key": url_key,
        "store_url": store_url,
        "title": _clean_str(hit.get("title")),
        "platform": platform,
        "platform_code": platform_code,
        "core_platforms": core_platforms,
        "is_switch": is_switch,
        "is_switch2": is_switch2,
        "release_date": format_bq_ts(release_dt),
        "release_date_display": _clean_str(hit.get("releaseDateDisplay")),
        "is_coming_soon": is_coming_soon,
        "is_preorder": is_preorder,
        "availability": availability,
        "editions": editions,
        "is_digital": is_digital,
        "is_physical": is_physical,
        "is_dlc": is_dlc,
        "is_only_dlc": is_only_dlc,
        "has_dlc": has_dlc,
        "is_bundle": is_bundle,
        "is_upgrade": is_upgrade,
        "has_demo": has_demo,
        "demo_nsuid": _clean_str(hit.get("demoNsuid")),
        "dlc_type": dlc_type,
        "developer_name": _clean_str(hit.get("softwareDeveloper")),
        "publisher_name": _clean_str(hit.get("softwarePublisher")),
        "short_description": _clean_str(hit.get("description")),
        "franchises": franchises,
        "genres": genres,
        "features": features,
        "ways_to_play": ways_to_play,
        "accessibility_tags": accessibility_tags,
        "play_modes": play_modes,
        "player_count_label": _clean_str(hit.get("playerCount")),
        "nso_features": all_nso,
        "nso_save_data_cloud": "Save Data Cloud" in all_nso_set,
        "nso_online_play": "Online Play" in all_nso_set,
        "nso_voucher_eligible": (
            "Game Voucher eligible" in all_nso_set
            or "Game Voucher eligible" in top_level_filters
        ),
        "content_rating": content_rating,
        "content_rating_code": content_rating_code,
        "content_descriptors": content_descriptors,
        "interactive_elements": interactive_elements,
        "stock_status": _clean_str(hit.get("stockStatus")),
        "is_salable": bool(hit.get("isSalableQty")),
        "is_exclusive": bool(hit.get("exclusive")),
        "top_level_category": _clean_str(hit.get("topLevelCategory")),
        "top_level_filters": top_level_filters,
        "collections": collections,
        "algolia_raw_json": algolia_raw_json,
        "catalog_updated_at": synced_at,
    }

    media_row = _extract_media_from_algolia(hit, sku, synced_at)
    pricing_row = _extract_pricing_from_algolia(hit, sku, nsuid, synced_at)
    rankings_row = _extract_rankings_from_algolia(hit, sku, synced_at)

    return {
        "product": product_row,
        "game": catalog_game_row,
        "media": media_row,
        "pricing": pricing_row,
        "rankings": rankings_row,
    }


def _extract_rom_sizes(software_details: dict[str, Any] | None) -> tuple[int | None, int | None, int | None]:
    if not isinstance(software_details, dict):
        return None, None, None

    switch_bytes: int | None = None
    switch2_bytes: int | None = None
    other_bytes: list[int] = []

    for entry in software_details.get("romSizes") or []:
        if not isinstance(entry, dict):
            continue
        val = _safe_int(entry.get("totalRomSize"))
        if val is None or val <= 0:
            val = _safe_int(entry.get("estimatedRomSize"))
        if val is None or val <= 0:
            continue
        plat = str(entry.get("platform") or "").upper()
        if plat == "HAC":
            switch_bytes = max(switch_bytes or 0, val)
        elif plat == "BEE":
            switch2_bytes = max(switch2_bytes or 0, val)
        else:
            other_bytes.append(val)

    all_vals = [v for v in [switch_bytes, switch2_bytes, *other_bytes] if v is not None]
    primary_bytes = max(all_vals) if all_vals else None
    return primary_bytes, switch_bytes, switch2_bytes


def _extract_player_max(player_block: Any) -> int | None:
    if not isinstance(player_block, dict):
        return None
    mx = _safe_int(player_block.get("max"))
    if mx is not None and mx > 0:
        return mx
    mn = _safe_int(player_block.get("min"))
    if mn is not None and mn > 0:
        return mn
    return None


def find_product_node_in_next_data(
    next_data: dict[str, Any],
    *,
    sku: str,
    url_key: str | None = None,
) -> dict[str, Any] | None:
    page_props = next_data.get("pageProps")
    if not isinstance(page_props, dict):
        page_props = (next_data.get("props") or {}).get("pageProps")
    if not isinstance(page_props, dict):
        return None

    apollo = page_props.get("initialApolloState")
    if not isinstance(apollo, dict):
        return None

    exact_key = f'Product:{{"sku":"{sku}"}}'
    node = apollo.get(exact_key)
    if isinstance(node, dict):
        return node

    # Fallback: match by sku or urlKey across Product:* nodes, preferring the richest node
    candidates: list[dict[str, Any]] = []
    for key, val in apollo.items():
        if not isinstance(val, dict):
            continue
        if not (key.startswith("Product:") or val.get("__typename") == "Product"):
            continue
        val_sku = _clean_str(str(val["sku"])) if val.get("sku") is not None else None
        val_uk = _clean_str(val.get("urlKey"))
        if val_sku == sku or (url_key and val_uk == url_key):
            candidates.append(val)

    if not candidates:
        return None
    candidates.sort(key=lambda d: len(d), reverse=True)
    return candidates[0]


def parse_detail_product(
    sku: str,
    product_node: dict[str, Any],
    now: datetime,
) -> dict[str, Any]:
    norm_sku = _clean_str(sku) or str(sku).strip()
    enriched_at = format_bq_ts(now) or ""

    software_details = product_node.get("softwareDetails") or {}
    download_size_bytes, switch_bytes, switch2_bytes = _extract_rom_sizes(software_details)

    application_id = _clean_str(product_node.get("applicationId"))
    title_ids: list[str] = []
    if application_id:
        title_ids.append(application_id.lower())

    is_lendable: bool | None = None
    for right in software_details.get("rights") or []:
        if not isinstance(right, dict):
            continue
        tid = _clean_str(right.get("titleId"))
        if tid and tid.lower() not in title_ids:
            title_ids.append(tid.lower())
        if isinstance(right.get("isLendable"), bool):
            is_lendable = bool(is_lendable) or right["isLendable"] if is_lendable is not None else right["isLendable"]

    if not application_id and title_ids:
        application_id = title_ids[0]

    languages = _unique_strings(product_node.get("supportedLanguages"))

    num_players = product_node.get("numberOfPlayers") or {}
    max_system_players = _extract_player_max(num_players.get("system"))
    max_local_players = _extract_player_max(num_players.get("local"))
    max_online_players = _extract_player_max(num_players.get("online"))

    compat = product_node.get("compatibility") or {}
    compat_status = _clean_str(compat.get("status")) if isinstance(compat, dict) else None
    compat_caption = _clean_str(compat.get("caption")) if isinstance(compat, dict) else None

    dlc_skus = _unique_strings(
        [extract_sku_from_ref(ref) for ref in (product_node.get("downloadableContents") or [])]
    )
    base_software_skus = _unique_strings(
        [extract_sku_from_ref(ref) for ref in (product_node.get("baseSoftware") or [])]
    )
    bundled_skus = _unique_strings(
        [extract_sku_from_ref(ref) for ref in (product_node.get("softwareContents") or [])]
    )
    variation_skus = [
        vsku
        for vsku in _unique_strings(
            [extract_sku_from_ref(v) for v in (product_node.get("variations") or [])]
        )
        if vsku != norm_sku
    ]

    long_desc = _clean_str(product_node.get("description"))
    long_desc_html = _clean_str(product_node.get('description({"html":true})'))

    nsuid = _clean_str(str(product_node["nsuid"])) if product_node.get("nsuid") is not None else None
    voucher_nsuid = (
        _clean_str(str(product_node["voucherNsuid"]))
        if product_node.get("voucherNsuid") is not None
        else None
    )

    detail_raw_json = json.dumps(product_node, separators=(",", ":"), ensure_ascii=False)

    return {
        "sku": norm_sku,
        "detail_fetch_success": True,
        "nsuid": nsuid,
        "developer_name": _clean_str(product_node.get("softwareDeveloper")),
        "publisher_name": _clean_str(product_node.get("softwarePublisher")),
        "headline": _clean_str(product_node.get("headline")),
        "long_description": long_desc,
        "long_description_html": long_desc_html,
        "application_id": application_id.lower() if application_id else None,
        "title_ids": title_ids,
        "product_code": _clean_str(product_node.get("productCode")),
        "edition_label": _clean_str(product_node.get("edition")),
        "download_size_bytes": download_size_bytes,
        "download_size_switch_bytes": switch_bytes,
        "download_size_switch2_bytes": switch2_bytes,
        "supported_languages": languages,
        "supported_languages_count": len(languages),
        "max_system_players": max_system_players,
        "max_local_players": max_local_players,
        "max_online_players": max_online_players,
        "is_virtual_game_card_lendable": is_lendable,
        "switch2_compatibility_status": compat_status,
        "switch2_compatibility_caption": compat_caption,
        "free_with_ex_nso": product_node.get("freeWithExNso") if isinstance(product_node.get("freeWithExNso"), bool) else None,
        "requires_subscription": product_node.get("requiresSubscription") if isinstance(product_node.get("requiresSubscription"), bool) else None,
        "voucher_nsuid": voucher_nsuid,
        "misc_network_descriptions": _clean_str(product_node.get("miscNetworkDescriptions")),
        "dlc_skus": dlc_skus,
        "base_software_skus": base_software_skus,
        "bundled_skus": bundled_skus,
        "variation_skus": variation_skus,
        "detail_raw_json": detail_raw_json,
        "detail_enriched_at": enriched_at,
    }


def parse_missing_detail(sku: str, now: datetime, *, reason: str = "not_found") -> dict[str, Any]:
    norm_sku = _clean_str(sku) or str(sku).strip()
    enriched_at = format_bq_ts(now) or ""
    return {
        "sku": norm_sku,
        "detail_fetch_success": False,
        "nsuid": None,
        "developer_name": None,
        "publisher_name": None,
        "headline": None,
        "long_description": None,
        "long_description_html": None,
        "application_id": None,
        "title_ids": [],
        "product_code": None,
        "edition_label": None,
        "download_size_bytes": None,
        "download_size_switch_bytes": None,
        "download_size_switch2_bytes": None,
        "supported_languages": [],
        "supported_languages_count": 0,
        "max_system_players": None,
        "max_local_players": None,
        "max_online_players": None,
        "is_virtual_game_card_lendable": None,
        "switch2_compatibility_status": None,
        "switch2_compatibility_caption": None,
        "free_with_ex_nso": None,
        "requires_subscription": None,
        "voucher_nsuid": None,
        "misc_network_descriptions": None,
        "dlc_skus": [],
        "base_software_skus": [],
        "bundled_skus": [],
        "variation_skus": [],
        "detail_raw_json": json.dumps({"sku": norm_sku, "missing": True, "reason": reason}, separators=(",", ":")),
        "detail_enriched_at": enriched_at,
    }
