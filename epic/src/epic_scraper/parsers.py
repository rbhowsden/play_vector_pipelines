from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

# Epic uses 2060 / 2099 sentinel dates for TBA / placeholder offers.
MIN_VALID_YEAR = 1970
MAX_VALID_YEAR = 2050

ESRB_RATING_NORMALIZATION: dict[str, str] = {
    "EARLY CHILDHOOD": "ESRB_EARLY_CHILDHOOD",
    "EC": "ESRB_EARLY_CHILDHOOD",
    "EVERYONE": "ESRB_EVERYONE",
    "E": "ESRB_EVERYONE",
    "EVERYONE 10+": "ESRB_EVERYONE_10",
    "E10+": "ESRB_EVERYONE_10",
    "TEEN": "ESRB_TEEN",
    "T": "ESRB_TEEN",
    "MATURE 17+": "ESRB_MATURE",
    "MATURE": "ESRB_MATURE",
    "M": "ESRB_MATURE",
    "ADULTS ONLY 18+": "ESRB_ADULTS_ONLY",
    "ADULTS ONLY": "ESRB_ADULTS_ONLY",
    "AO": "ESRB_ADULTS_ONLY",
    "RATING PENDING": "ESRB_RATING_PENDING",
    "RP": "ESRB_RATING_PENDING",
    "RATING PENDING LIKELY MATURE 17+": "ESRB_RATING_PENDING",
}

_HTML_COMMENT_RE = re.compile(r"<!--.*?-->", re.DOTALL)
_MD_IMAGE_RE = re.compile(r"!\[[^\]]*\]\([^)]+\)")
_MD_LINK_RE = re.compile(r"\[([^\]]+)\]\([^)]+\)")
_MD_HEADING_RE = re.compile(r"^\s*#{1,6}\s*", re.MULTILINE)
_MULTI_NEWLINE_RE = re.compile(r"\n{3,}")


def parse_iso_ts(value: str | None, *, allow_sentinel: bool = False) -> datetime | None:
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
    if not allow_sentinel and not (MIN_VALID_YEAR <= dt.year <= MAX_VALID_YEAR):
        return None
    return dt


def format_bq_ts(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _is_sentinel_future_date(value: str | None) -> bool:
    dt = parse_iso_ts(value, allow_sentinel=True)
    return dt is not None and dt.year > MAX_VALID_YEAR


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


def _clean_str(value: Any) -> str | None:
    if value is None or not isinstance(value, str):
        return None
    cleaned = value.strip()
    return cleaned or None


def _compute_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _compute_discount_pct(original_cents: int | None, final_cents: int | None) -> int | None:
    if original_cents is None or final_cents is None:
        return None
    if original_cents <= 0:
        return 0
    if final_cents >= original_cents:
        return 0
    pct = (Decimal(original_cents - final_cents) * Decimal("100")) / Decimal(original_cents)
    return int(pct.quantize(Decimal("1"), rounding=ROUND_HALF_UP))


def strip_epic_markdown(text: str | None) -> str | None:
    if not text or not isinstance(text, str):
        return None
    cleaned = _HTML_COMMENT_RE.sub("", text)
    cleaned = _MD_IMAGE_RE.sub("", cleaned)
    cleaned = _MD_LINK_RE.sub(r"\1", cleaned)
    cleaned = _MD_HEADING_RE.sub("", cleaned)
    cleaned = cleaned.replace("\r\n", "\n").replace("\r", "\n")
    lines = [line.strip() for line in cleaned.split("\n")]
    cleaned = "\n".join(lines)
    cleaned = _MULTI_NEWLINE_RE.sub("\n\n", cleaned).strip()
    return cleaned or None


def extract_product_slug(raw: dict[str, Any]) -> tuple[str | None, str | None, str | None]:
    """Return (product_slug, url_slug, store_url) resolving catalogNs/offerMappings cleanly."""
    product_home_slug: str | None = None
    offer_page_slug: str | None = None

    for mapping in (raw.get("catalogNs") or {}).get("mappings") or []:
        if not isinstance(mapping, dict):
            continue
        ps = _clean_str(mapping.get("pageSlug"))
        pt = str(mapping.get("pageType") or "").strip()
        if ps and pt == "productHome" and product_home_slug is None:
            product_home_slug = ps

    for mapping in raw.get("offerMappings") or []:
        if not isinstance(mapping, dict):
            continue
        ps = _clean_str(mapping.get("pageSlug"))
        pt = str(mapping.get("pageType") or "").strip()
        if ps and pt == "productHome" and product_home_slug is None:
            product_home_slug = ps
        elif ps and offer_page_slug is None:
            offer_page_slug = ps

    raw_product_slug = _clean_str(raw.get("productSlug"))
    raw_url_slug = _clean_str(raw.get("urlSlug"))

    product_slug = product_home_slug or raw_product_slug
    url_slug = offer_page_slug or raw_url_slug

    slug_for_url = product_slug or url_slug
    store_url: str | None = None
    if slug_for_url:
        base_slug = slug_for_url.lstrip("/")
        if not base_slug.startswith("http"):
            store_url = f"https://store.epicgames.com/en-US/p/{base_slug}"
        else:
            store_url = base_slug
    return product_slug, url_slug, store_url


def extract_free_giveaways(
    free_elements: list[dict[str, Any]],
    now: datetime,
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    """Parse Akamai freeGamesPromotions into maps keyed by offer_id and by product_home_slug.

    Epic sets discountType='PERCENTAGE' and discountPercentage=0 to denote 100%-off free giveaways.
    """
    by_offer_id: dict[str, dict[str, Any]] = {}
    by_slug: dict[str, dict[str, Any]] = {}

    for el in free_elements:
        if not isinstance(el, dict) or not el.get("id"):
            continue
        offer_id = str(el["id"]).strip()
        promos = el.get("promotions") or {}

        active_start: datetime | None = None
        active_end: datetime | None = None
        upcoming_start: datetime | None = None
        upcoming_end: datetime | None = None

        for group in promos.get("promotionalOffers") or []:
            for promo in (group or {}).get("promotionalOffers") or []:
                ds = promo.get("discountSetting") or {}
                if ds.get("discountType") == "PERCENTAGE" and _safe_int(ds.get("discountPercentage")) == 0:
                    s_dt = parse_iso_ts(promo.get("startDate"))
                    e_dt = parse_iso_ts(promo.get("endDate"))
                    if (s_dt is None or s_dt <= now) and (e_dt is None or now < e_dt):
                        active_start, active_end = s_dt, e_dt
                        break
            if active_start is not None or active_end is not None:
                break

        for group in promos.get("upcomingPromotionalOffers") or []:
            for promo in (group or {}).get("promotionalOffers") or []:
                ds = promo.get("discountSetting") or {}
                if ds.get("discountType") == "PERCENTAGE" and _safe_int(ds.get("discountPercentage")) == 0:
                    s_dt = parse_iso_ts(promo.get("startDate"))
                    e_dt = parse_iso_ts(promo.get("endDate"))
                    if s_dt is not None or e_dt is not None:
                        upcoming_start, upcoming_end = s_dt, e_dt
                        break
            if upcoming_start is not None or upcoming_end is not None:
                break

        is_active = active_start is not None or active_end is not None
        if not is_active and upcoming_start is None and upcoming_end is None:
            continue

        info = {
            "is_free_giveaway_active": is_active,
            "free_giveaway_start_at": format_bq_ts(active_start),
            "free_giveaway_end_at": format_bq_ts(active_end),
            "upcoming_free_giveaway_start_at": format_bq_ts(upcoming_start),
            "upcoming_free_giveaway_end_at": format_bq_ts(upcoming_end),
        }
        by_offer_id[offer_id] = info
        product_slug, _, _ = extract_product_slug(el)
        if product_slug:
            by_slug[product_slug] = info

    return by_offer_id, by_slug


def _extract_media(key_images: list[dict[str, Any]] | None) -> dict[str, Any]:
    images = [im for im in (key_images or []) if isinstance(im, dict) and im.get("url")]

    def first_url(*types: str) -> str | None:
        for img_type in types:
            for im in images:
                if im.get("type") == img_type:
                    url = _clean_str(im.get("url"))
                    if url and url.startswith(("http://", "https://")):
                        return url
        return None

    screenshots: list[str] = []
    video_ids: list[str] = []
    video_cover_urls: list[str] = []

    for im in images:
        img_type = str(im.get("type") or "")
        url = _clean_str(im.get("url"))
        if not url:
            continue
        if img_type == "featuredMedia" and url.startswith(("http://", "https://")):
            if url not in screenshots:
                screenshots.append(url)
        elif img_type == "heroCarouselVideo" or url.startswith("com.epicgames.video://"):
            parsed = urlparse(url)
            vid = (parsed.netloc or parsed.path.lstrip("/")).strip()
            if vid and vid not in video_ids:
                video_ids.append(vid)
            qs = parse_qs(parsed.query)
            for cover_raw in qs.get("cover") or []:
                cover_url = _clean_str(unquote(cover_raw))
                if cover_url and cover_url.startswith(("http://", "https://")) and cover_url not in video_cover_urls:
                    video_cover_urls.append(cover_url)

    return {
        "tall_image_url": first_url("OfferImageTall", "DieselStoreFrontTall", "CodeRedemption_340x440", "Thumbnail"),
        "wide_image_url": first_url("OfferImageWide", "DieselStoreFrontWide", "DieselGameBoxWide", "VaultClosed"),
        "thumbnail_url": first_url("Thumbnail", "OfferImageTall", "DieselStoreFrontTall"),
        "logo_url": first_url("ProductLogo", "DieselGameBoxLogo"),
        "screenshot_urls": screenshots,
        "video_ids": video_ids,
        "video_cover_urls": video_cover_urls,
    }


def _extract_age_ratings(age_gatings: list[dict[str, Any]] | None) -> dict[str, Any]:
    gatings = [g for g in (age_gatings or []) if isinstance(g, dict)]
    if not gatings:
        return {
            "content_rating": None,
            "minimum_user_age": None,
            "content_descriptors": [],
            "interactive_elements": [],
            "age_ratings_json": None,
        }

    esrb = next((g for g in gatings if str(g.get("ratingSystem") or "").upper() == "ESRB"), None)
    chosen = esrb or gatings[0]

    raw_rating = _clean_str(chosen.get("gameRating")) or _clean_str(chosen.get("title"))
    rating_sys = str(chosen.get("ratingSystem") or "").upper()
    if rating_sys == "ESRB" and raw_rating:
        content_rating = ESRB_RATING_NORMALIZATION.get(raw_rating.upper(), f"ESRB_{raw_rating.upper()}")
    elif raw_rating and rating_sys:
        content_rating = f"{rating_sys}:{raw_rating}"
    else:
        content_rating = raw_rating

    min_age = _safe_int(chosen.get("ageControl"))
    desc_raw = _clean_str(chosen.get("descriptor")) or ""
    descriptors = list(dict.fromkeys(part.strip() for part in desc_raw.split(",") if part.strip()))

    elem_raw = chosen.get("elements")
    interactive: list[str] = []
    if isinstance(elem_raw, str):
        interactive = list(dict.fromkeys(part.strip() for part in elem_raw.split(",") if part.strip()))
    elif isinstance(elem_raw, list):
        interactive = list(dict.fromkeys(str(x).strip() for x in elem_raw if x and str(x).strip()))

    return {
        "content_rating": content_rating,
        "minimum_user_age": min_age,
        "content_descriptors": descriptors,
        "interactive_elements": interactive,
        "age_ratings_json": json.dumps(gatings, separators=(",", ":"), ensure_ascii=False),
    }


def _extract_tags(tags: list[dict[str, Any]] | None) -> dict[str, Any]:
    tag_ids: list[str] = []
    tag_names: list[str] = []
    genres: list[str] = []
    features: list[str] = []
    epic_features: list[str] = []
    platforms: list[str] = []
    events: list[str] = []
    subscriptions: list[str] = []
    usersay_tags: list[str] = []

    seen_ids: set[str] = set()
    for t in tags or []:
        if not isinstance(t, dict):
            continue
        tid = _clean_str(str(t.get("id"))) if t.get("id") is not None else None
        name = _clean_str(t.get("name"))
        group = str(t.get("groupName") or "").strip().lower()
        if tid and tid not in seen_ids:
            seen_ids.add(tid)
            tag_ids.append(tid)
        if not name:
            continue
        if name not in tag_names:
            tag_names.append(name)

        if group == "genre" and name not in genres:
            genres.append(name)
        elif group == "feature" and name not in features:
            features.append(name)
        elif group == "epicfeature" and name not in epic_features:
            epic_features.append(name)
        elif group == "platform" and name not in platforms:
            platforms.append(name)
        elif group == "event" and name not in events:
            events.append(name)
        elif group == "subscription" and name not in subscriptions:
            subscriptions.append(name)
        elif group == "usersay" and name not in usersay_tags:
            usersay_tags.append(name)

    lower_names = {n.lower() for n in tag_names}
    lower_plats = {p.lower() for p in platforms}

    return {
        "tag_ids": tag_ids,
        "tag_names": tag_names,
        "genres": genres,
        "features": features,
        "epic_features": epic_features,
        "platforms": platforms,
        "events": events,
        "subscriptions": subscriptions,
        "usersay_tags": usersay_tags,
        "is_windows": "windows" in lower_plats or "9547" in seen_ids,
        "is_macos": "mac os" in lower_plats or "osx" in lower_names or "10719" in seen_ids or "9548" in seen_ids,
        "is_android": "android" in lower_plats or "39071" in seen_ids,
        "is_ios": "ios" in lower_plats or "39070" in seen_ids,
        "is_single_player": "single player" in lower_names or "1370" in seen_ids,
        "is_multiplayer": (
            "multiplayer" in lower_names
            or "online multiplayer" in lower_names
            or "local multiplayer" in lower_names
            or bool({"1203", "29088", "1183"} & seen_ids)
        ),
        "is_coop": "co-op" in lower_names or "1264" in seen_ids,
        "is_cross_platform": "cross platform" in lower_names or "22776" in seen_ids,
        "has_controller_support": "controller support" in lower_names or "9549" in seen_ids,
        "has_achievements": "achievements" in lower_names or "19847" in seen_ids,
        "has_cloud_saves": "cloud saves" in lower_names or "21894" in seen_ids,
        "is_vr": "vr" in lower_names or "1179" in seen_ids,
        "is_early_access": "early access" in lower_names or "1310" in seen_ids,
        "is_free_to_play": "free to play" in lower_names or "1141" in seen_ids,
        "is_blockchain_tag": "nft blockchain" in lower_names or "21739" in seen_ids,
        "in_ea_play": (
            "ea play" in lower_names
            or "ea play included" in lower_names
            or bool({"32709", "34567"} & seen_ids)
        ),
    }


def _extract_pricing(
    raw: dict[str, Any],
    now: datetime,
    *,
    giveaway: dict[str, Any] | None = None,
) -> dict[str, Any]:
    price_obj = raw.get("price") or {}
    total_price = price_obj.get("totalPrice") or {}

    currency_code = _clean_str(total_price.get("currencyCode"))
    original_cents = _safe_int(total_price.get("originalPrice"))
    final_cents = _safe_int(total_price.get("discountPrice"))
    discount_cents = _safe_int(total_price.get("discount"))
    voucher_discount_cents = _safe_int(total_price.get("voucherDiscount"))

    if original_cents is not None and final_cents is not None and original_cents < final_cents:
        original_cents = final_cents
    if discount_cents is None and original_cents is not None and final_cents is not None:
        discount_cents = max(0, original_cents - final_cents)

    discount_pct = _compute_discount_pct(original_cents, final_cents)
    is_discounted = bool(discount_pct and discount_pct > 0)
    is_free = original_cents == 0 and final_cents == 0

    promo_start_at: str | None = None
    promo_end_at: str | None = None
    upcoming_promo_start_at: str | None = None
    upcoming_promo_end_at: str | None = None

    promos = raw.get("promotions") or {}
    for group in promos.get("promotionalOffers") or []:
        for promo in (group or {}).get("promotionalOffers") or []:
            s_dt = parse_iso_ts(promo.get("startDate"))
            e_dt = parse_iso_ts(promo.get("endDate"))
            if (s_dt is None or s_dt <= now) and (e_dt is None or now < e_dt):
                promo_start_at = format_bq_ts(s_dt)
                promo_end_at = format_bq_ts(e_dt)
                break
        if promo_start_at or promo_end_at:
            break

    for group in promos.get("upcomingPromotionalOffers") or []:
        for promo in (group or {}).get("promotionalOffers") or []:
            s_dt = parse_iso_ts(promo.get("startDate"))
            e_dt = parse_iso_ts(promo.get("endDate"))
            if s_dt or e_dt:
                upcoming_promo_start_at = format_bq_ts(s_dt)
                upcoming_promo_end_at = format_bq_ts(e_dt)
                break
        if upcoming_promo_start_at or upcoming_promo_end_at:
            break

    # Fall back to price.lineOffers[].appliedRules[].endDate when promotions is null (common on DLCs)
    if promo_end_at is None and is_discounted:
        for line in price_obj.get("lineOffers") or []:
            for rule in (line or {}).get("appliedRules") or []:
                e_dt = parse_iso_ts(rule.get("endDate"))
                if e_dt is not None:
                    promo_end_at = format_bq_ts(e_dt)
                    break
            if promo_end_at:
                break

    gw = giveaway or {}
    is_free_giveaway_active = bool(gw.get("is_free_giveaway_active", False))
    free_giveaway_start_at = gw.get("free_giveaway_start_at")
    free_giveaway_end_at = gw.get("free_giveaway_end_at")
    upcoming_free_giveaway_start_at = gw.get("upcoming_free_giveaway_start_at")
    upcoming_free_giveaway_end_at = gw.get("upcoming_free_giveaway_end_at")

    if is_free_giveaway_active and promo_start_at is None:
        promo_start_at = free_giveaway_start_at
    if is_free_giveaway_active and promo_end_at is None:
        promo_end_at = free_giveaway_end_at

    core = {
        "currency_code": currency_code,
        "is_free": is_free,
        "is_discounted": is_discounted,
        "original_price_cents": original_cents,
        "final_price_cents": final_cents,
        "discount_cents": discount_cents,
        "discount_pct": discount_pct,
        "voucher_discount_cents": voucher_discount_cents,
        "promo_start_at": promo_start_at,
        "promo_end_at": promo_end_at,
        "upcoming_promo_start_at": upcoming_promo_start_at,
        "upcoming_promo_end_at": upcoming_promo_end_at,
        "is_free_giveaway_active": is_free_giveaway_active,
        "free_giveaway_start_at": free_giveaway_start_at,
        "free_giveaway_end_at": free_giveaway_end_at,
        "upcoming_free_giveaway_start_at": upcoming_free_giveaway_start_at,
        "upcoming_free_giveaway_end_at": upcoming_free_giveaway_end_at,
    }
    return {**core, "pricing_hash": _compute_hash(core)}


def parse_tag(raw: dict[str, Any], now: datetime) -> dict[str, Any]:
    return {
        "tag_id": str(raw["id"]).strip(),
        "name": _clean_str(raw.get("name")),
        "group_name": _clean_str(raw.get("groupName")),
        "status": _clean_str(raw.get("status")),
        "updated_at": format_bq_ts(now),
    }


def parse_offer(
    raw: dict[str, Any],
    now: datetime,
    *,
    giveaway: dict[str, Any] | None = None,
    ranking: dict[str, Any] | None = None,
) -> dict[str, dict[str, Any]]:
    offer_id = str(raw["id"]).strip()
    namespace = str(raw.get("namespace") or "").strip()
    updated_at = format_bq_ts(now)
    raw_json = json.dumps(raw, separators=(",", ":"), ensure_ascii=False)

    product_slug, url_slug, store_url = extract_product_slug(raw)
    categories = list(
        dict.fromkeys(
            str(c.get("path")).strip()
            for c in (raw.get("categories") or [])
            if isinstance(c, dict) and c.get("path") and str(c.get("path")).strip()
        )
    )
    cat_set = set(categories)
    offer_type = _clean_str(raw.get("offerType"))
    offer_type_upper = (offer_type or "").upper()

    tag_info = _extract_tags(raw.get("tags"))
    media_info = _extract_media(raw.get("keyImages"))
    age_info = _extract_age_ratings((raw.get("catalogNs") or {}).get("ageGatings"))
    pricing_info = _extract_pricing(raw, now, giveaway=giveaway)

    custom_attrs: dict[str, str] = {}
    for attr in raw.get("customAttributes") or []:
        if isinstance(attr, dict) and attr.get("key"):
            custom_attrs[str(attr["key"]).strip()] = str(attr.get("value") or "").strip()

    is_blockchain = (
        tag_info["is_blockchain_tag"]
        or custom_attrs.get("isBlockchainUsed", "").lower() == "true"
    )

    raw_release = raw.get("releaseDate")
    raw_effective = raw.get("effectiveDate")
    release_dt = parse_iso_ts(raw_release)
    pc_release_dt = parse_iso_ts(raw.get("pcReleaseDate"))
    effective_dt = parse_iso_ts(raw_effective)
    viewable_dt = parse_iso_ts(raw.get("viewableDate"))
    creation_dt = parse_iso_ts(raw.get("creationDate"))
    last_modified_dt = parse_iso_ts(raw.get("lastModifiedDate"))
    expiry_dt = parse_iso_ts(raw.get("expiryDate"))

    is_preorder = bool(raw.get("prePurchase"))
    is_coming_soon = (
        (release_dt is not None and release_dt > now)
        or (release_dt is None and _is_sentinel_future_date(raw_release))
        or (effective_dt is not None and effective_dt > now)
        or (effective_dt is None and _is_sentinel_future_date(raw_effective))
        or is_preorder
    )

    is_base_game = offer_type_upper == "BASE_GAME" or "games/edition/base" in cat_set
    is_edition = offer_type_upper == "EDITION" or ("games/edition" in cat_set and not is_base_game)
    is_dlc = offer_type_upper in ("DLC", "ADD_ON", "UNLOCKABLE", "CONSUMABLE", "DIGITAL_EXTRA") or "addons" in cat_set
    is_bundle = offer_type_upper in ("BUNDLE", "DYNAMIC_BUNDLE") or "bundles" in cat_set
    is_demo = offer_type_upper == "DEMO" or "games/demo" in cat_set

    seller = raw.get("seller") or {}
    catalog_item_ids = list(
        dict.fromkeys(
            str(it.get("id")).strip()
            for it in (raw.get("items") or [])
            if isinstance(it, dict) and it.get("id") and str(it.get("id")).strip()
        )
    )
    countries_blacklist = list(
        dict.fromkeys(
            str(c).strip().upper()
            for c in (raw.get("countriesBlacklist") or [])
            if c and str(c).strip()
        )
    )
    dependent_offer_ids = list(
        dict.fromkeys(
            str(d).strip()
            for d in (raw.get("allDependNsOfferIds") or [])
            if d and str(d).strip()
        )
    )

    long_desc = _clean_str(raw.get("longDescription"))
    long_desc_text = strip_epic_markdown(long_desc)

    offer_row = {
        "offer_id": offer_id,
        "namespace": namespace,
        "title": _clean_str(raw.get("title")),
        "offer_type": offer_type,
        "product_slug": product_slug,
        "url_slug": url_slug,
        "last_modified_date": format_bq_ts(last_modified_dt),
        "synced_at": updated_at,
    }

    game_row = {
        "offer_id": offer_id,
        "namespace": namespace,
        "title": _clean_str(raw.get("title")),
        "offer_type": offer_type,
        "status": _clean_str(raw.get("status")),
        "product_slug": product_slug,
        "url_slug": url_slug,
        "store_url": store_url,
        "short_description": _clean_str(raw.get("description")),
        "long_description": long_desc,
        "long_description_text": long_desc_text,
        "developer_name": _clean_str(raw.get("developerDisplayName")),
        "publisher_name": _clean_str(raw.get("publisherDisplayName")),
        "seller_id": _clean_str(seller.get("id")),
        "seller_name": _clean_str(seller.get("name")),
        "release_date": format_bq_ts(release_dt),
        "pc_release_date": format_bq_ts(pc_release_dt),
        "effective_date": format_bq_ts(effective_dt),
        "viewable_date": format_bq_ts(viewable_dt),
        "creation_date": format_bq_ts(creation_dt),
        "last_modified_date": format_bq_ts(last_modified_dt),
        "expiry_date": format_bq_ts(expiry_dt),
        "is_coming_soon": is_coming_soon,
        "is_preorder": is_preorder,
        "is_base_game": is_base_game,
        "is_edition": is_edition,
        "is_dlc": is_dlc,
        "is_bundle": is_bundle,
        "is_demo": is_demo,
        "is_code_redemption_only": bool(raw.get("isCodeRedemptionOnly")),
        "allow_purchase_for_partial_owned": bool(raw.get("allowPurchaseForPartialOwned")),
        "refund_type": _clean_str(raw.get("refundType")),
        "is_early_access": tag_info["is_early_access"],
        "is_free_to_play": tag_info["is_free_to_play"],
        "is_blockchain": is_blockchain,
        "in_ea_play": tag_info["in_ea_play"],
        "is_windows": tag_info["is_windows"],
        "is_macos": tag_info["is_macos"],
        "is_android": tag_info["is_android"],
        "is_ios": tag_info["is_ios"],
        "is_single_player": tag_info["is_single_player"],
        "is_multiplayer": tag_info["is_multiplayer"],
        "is_coop": tag_info["is_coop"],
        "is_cross_platform": tag_info["is_cross_platform"],
        "has_controller_support": tag_info["has_controller_support"],
        "has_achievements": tag_info["has_achievements"],
        "has_cloud_saves": tag_info["has_cloud_saves"],
        "is_vr": tag_info["is_vr"],
        "categories": categories,
        "tag_ids": tag_info["tag_ids"],
        "tag_names": tag_info["tag_names"],
        "genres": tag_info["genres"],
        "features": tag_info["features"],
        "epic_features": tag_info["epic_features"],
        "platforms": tag_info["platforms"],
        "events": tag_info["events"],
        "subscriptions": tag_info["subscriptions"],
        "usersay_tags": tag_info["usersay_tags"],
        "content_rating": age_info["content_rating"],
        "minimum_user_age": age_info["minimum_user_age"],
        "content_descriptors": age_info["content_descriptors"],
        "interactive_elements": age_info["interactive_elements"],
        "age_ratings_json": age_info["age_ratings_json"],
        "countries_blacklist": countries_blacklist,
        "catalog_item_ids": catalog_item_ids,
        "linked_offer_id": _clean_str(raw.get("linkedOfferId")),
        "dependent_offer_ids": dependent_offer_ids,
        "raw_json": raw_json,
        "updated_at": updated_at,
    }

    media_row = {
        "offer_id": offer_id,
        "namespace": namespace,
        **media_info,
        "updated_at": updated_at,
    }

    pricing_row = {
        "offer_id": offer_id,
        "namespace": namespace,
        **pricing_info,
        "updated_at": updated_at,
    }

    rk = ranking or {}
    ranking_core = {
        "top_sellers_rank": _safe_int(rk.get("top_sellers_rank")),
        "most_played_rank": _safe_int(rk.get("most_played_rank")),
        "top_wishlisted_rank": _safe_int(rk.get("top_wishlisted_rank")),
        "top_player_rated_rank": _safe_int(rk.get("top_player_rated_rank")),
        "top_new_releases_rank": _safe_int(rk.get("top_new_releases_rank")),
        "top_free_to_play_rank": _safe_int(rk.get("top_free_to_play_rank")),
        "most_popular_rank": _safe_int(rk.get("most_popular_rank")),
        "trending_rank": _safe_int(rk.get("trending_rank")),
        "top_addons_rank": _safe_int(rk.get("top_addons_rank")),
        "top_demos_rank": _safe_int(rk.get("top_demos_rank")),
        "is_featured_discount": bool(rk.get("is_featured_discount", False)),
        "is_epic_first_run": bool(rk.get("is_epic_first_run", False)),
        "is_recently_updated": bool(rk.get("is_recently_updated", False)),
        "is_free_giveaway_active": pricing_info["is_free_giveaway_active"],
        "storefront_collections": sorted(set(rk.get("storefront_collections") or [])),
    }
    rankings_row = {
        "offer_id": offer_id,
        "namespace": namespace,
        **ranking_core,
        "rankings_hash": _compute_hash(ranking_core),
        "updated_at": updated_at,
    }

    return {
        "offer": offer_row,
        "game": game_row,
        "media": media_row,
        "pricing": pricing_row,
        "rankings": rankings_row,
    }


def _clean_requirements(entries: list[dict[str, Any]] | None) -> list[dict[str, str]]:
    cleaned: list[dict[str, str]] = []
    for item in entries or []:
        if not isinstance(item, dict):
            continue
        title = _clean_str(item.get("title")) or ""
        minimum = _clean_str(item.get("minimum")) or ""
        recommended = _clean_str(item.get("recommended")) or ""
        if not minimum and not recommended:
            continue
        cleaned.append({"title": title, "minimum": minimum, "recommended": recommended})
    return cleaned


def parse_sandbox_enrichment(
    namespace: str,
    raw_bundle: dict[str, Any],
    now: datetime,
) -> dict[str, dict[str, Any]]:
    """Parse batched RatingsPolls, Achievement, and Product.sandbox StoreConfiguration."""
    ns = str(namespace).strip()
    updated_at = format_bq_ts(now)
    raw_json = json.dumps(raw_bundle, separators=(",", ":"), ensure_ascii=False)

    # 1. Product.sandbox -> StoreConfiguration
    sandbox_prod = raw_bundle.get("sandbox_product") or {}
    configs: dict[str, Any] = {}
    for cfg in sandbox_prod.get("configuration") or []:
        if isinstance(cfg, dict) and cfg.get("__typename") == "StoreConfiguration":
            if isinstance(cfg.get("configs"), dict):
                configs = cfg["configs"]
                break

    audio_langs = list(
        dict.fromkeys(str(x).strip() for x in (configs.get("supportedAudio") or []) if x and str(x).strip())
    )
    text_langs = list(
        dict.fromkeys(str(x).strip() for x in (configs.get("supportedText") or []) if x and str(x).strip())
    )
    all_langs = set(audio_langs) | set(text_langs)

    has_open_critic = bool(((configs.get("criticReviews") or {}).get("openCritic")))

    social_links = [
        {"platform": str(s.get("platform") or "").strip(), "url": str(s.get("url") or "").strip()}
        for s in (configs.get("socialLinks") or [])
        if isinstance(s, dict) and s.get("url")
    ]
    homepage_url = next(
        (s["url"] for s in social_links if s["platform"].lower() == "homepage"),
        None,
    )

    tech_reqs = configs.get("technicalRequirements") or {}
    win_reqs = _clean_requirements(tech_reqs.get("windows"))
    mac_reqs = _clean_requirements(tech_reqs.get("macos"))

    # 2. Achievement.productAchievementsRecordBySandbox
    ach = raw_bundle.get("achievements") or {}
    eos_product_id = _clean_str(ach.get("productId"))
    total_achievements = _safe_int(ach.get("totalAchievements"))
    total_xp = _safe_int(ach.get("totalProductXP"))

    ach_sets = [s for s in (ach.get("achievementSets") or []) if isinstance(s, dict)]
    base_achievements: int | None = None
    base_xp: int | None = None
    dlc_achievements: int | None = None
    dlc_xp: int | None = None
    if ach_sets:
        base_achievements = sum(int(s.get("totalAchievements") or 0) for s in ach_sets if s.get("isBase"))
        base_xp = sum(int(s.get("totalXP") or 0) for s in ach_sets if s.get("isBase"))
        dlc_achievements = sum(int(s.get("totalAchievements") or 0) for s in ach_sets if not s.get("isBase"))
        dlc_xp = sum(int(s.get("totalXP") or 0) for s in ach_sets if not s.get("isBase"))

    # 3. RatingsPolls.getProductResult
    rp = raw_bundle.get("ratings_polls") or {}
    avg_rating = _safe_float(rp.get("averageRating"))
    raw_polls = [p for p in (rp.get("pollResult") or []) if isinstance(p, dict)]

    normalized_polls: list[dict[str, Any]] = []
    for p in raw_polls:
        total = _safe_int(p.get("total")) or 0
        locs = p.get("localizations") or {}
        text = _clean_str(locs.get("text"))
        normalized_polls.append(
            {
                "id": _safe_int(p.get("id")),
                "poll_definition_id": _safe_int(p.get("pollDefinitionId")),
                "text": text,
                "total": total,
            }
        )
    normalized_polls.sort(key=lambda x: (-x["total"], x["id"] or 0))

    poll_total_votes = sum(p["total"] for p in normalized_polls) if normalized_polls else 0
    poll_max_votes = max((p["total"] for p in normalized_polls), default=0)
    poll_count = len(normalized_polls)
    top_poll_tags = [
        f"{p['poll_definition_id']}:{p['text']}" if p.get("poll_definition_id") is not None else str(p["text"])
        for p in normalized_polls[:10]
        if p.get("text")
    ]
    poll_results_json = (
        json.dumps(normalized_polls, separators=(",", ":"), ensure_ascii=False)
        if normalized_polls
        else None
    )

    fetch_success = bool(configs or ach or rp)

    sandbox_row = {
        "namespace": ns,
        "fetch_success": fetch_success,
        "eos_product_id": eos_product_id,
        "supported_audio_languages": audio_langs,
        "supported_text_languages": text_langs,
        "supported_languages_count": len(all_langs),
        "has_open_critic": has_open_critic,
        "homepage_url": homepage_url,
        "social_links_json": (
            json.dumps(social_links, separators=(",", ":"), ensure_ascii=False)
            if social_links
            else None
        ),
        "windows_requirements_json": (
            json.dumps(win_reqs, separators=(",", ":"), ensure_ascii=False) if win_reqs else None
        ),
        "macos_requirements_json": (
            json.dumps(mac_reqs, separators=(",", ":"), ensure_ascii=False) if mac_reqs else None
        ),
        "total_achievements": total_achievements,
        "total_xp": total_xp,
        "base_achievements": base_achievements,
        "base_xp": base_xp,
        "dlc_achievements": dlc_achievements,
        "dlc_xp": dlc_xp,
        "achievement_sets_count": len(ach_sets) if ach_sets else None,
        "raw_json": raw_json,
        "enriched_at": updated_at,
    }

    ratings_core = {
        "average_rating": avg_rating,
        "poll_total_votes": poll_total_votes,
        "poll_max_votes": poll_max_votes,
        "poll_count": poll_count,
        "top_poll_tags": top_poll_tags,
        "poll_results_json": poll_results_json,
    }
    ratings_row = {
        "namespace": ns,
        **ratings_core,
        "ratings_hash": _compute_hash(ratings_core),
        "updated_at": updated_at,
    }

    return {
        "sandbox": sandbox_row,
        "ratings": ratings_row,
    }
