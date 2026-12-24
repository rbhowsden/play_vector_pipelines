from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any

# Sentinel dates used by Microsoft Display Catalog for TBA / indefinite windows.
MIN_VALID_YEAR = 1970
MAX_VALID_YEAR = 2099

# Verified Microsoft subscription pass Product IDs -> normalized subscription brand names.
PASS_PRODUCT_ID_TO_BRAND: dict[str, str] = {
    "CFQ7TTC0KHS0": "GAME_PASS_ULTIMATE",
    "CFQ7TTC0P85B": "GAME_PASS_PREMIUM",
    "CFQ7TTC0K5DJ": "GAME_PASS_ESSENTIAL",
    "CFQ7TTC0K6L8": "GAME_PASS_CONSOLE",
    "CFQ7TTC0KGQ8": "GAME_PASS_PC",
    "CFQ7TTC0K5DH": "EA_PLAY",
    "CFQ7TTC0QH5H": "UBISOFT_PLUS",
}

ESRB_RATING_NORMALIZATION: dict[str, str] = {
    "ESRB:EC": "ESRB_EARLY_CHILDHOOD",
    "ESRB:E": "ESRB_EVERYONE",
    "ESRB:E10": "ESRB_EVERYONE_10",
    "ESRB:T": "ESRB_TEEN",
    "ESRB:M": "ESRB_MATURE",
    "ESRB:AO": "ESRB_ADULTS_ONLY",
    "ESRB:RP": "ESRB_RATING_PENDING",
    "ESRB:RPEVERYONE": "ESRB_RATING_PENDING",
    "ESRB:RPTEEN": "ESRB_RATING_PENDING",
    "ESRB:RPMATURE": "ESRB_RATING_PENDING",
    "ESRB:UR": "ESRB_UNRATED",
}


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


def _price_to_cents(value: Any) -> int | None:
    if value is None or value == "":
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


def _normalize_url(url: str | None) -> str | None:
    if not url or not isinstance(url, str):
        return None
    cleaned = url.strip()
    if not cleaned:
        return None
    if cleaned.startswith("//"):
        return f"https:{cleaned}"
    return cleaned


def _compute_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _is_window_active(start_raw: str | None, end_raw: str | None, now: datetime) -> bool:
    start_dt = parse_iso_ts(start_raw, allow_sentinel=True)
    end_dt = parse_iso_ts(end_raw, allow_sentinel=True)
    if start_dt is not None and now < start_dt:
        return False
    if end_dt is not None and now >= end_dt:
        return False
    return True


def _availability_platforms(avail: dict[str, Any]) -> list[str]:
    client_conds = (avail.get("Conditions") or {}).get("ClientConditions") or {}
    return [
        str(p["PlatformName"])
        for p in (client_conds.get("AllowedPlatforms") or [])
        if isinstance(p, dict) and p.get("PlatformName")
    ]


def _is_relevant_gaming_platform(platforms: list[str]) -> bool:
    if not platforms:
        return True
    return any(p in ("Windows.Xbox", "Windows.Desktop") for p in platforms)


def _select_primary_sku_availability(
    dsa_list: list[dict[str, Any]],
    preferred_sku_id: str | None,
) -> dict[str, Any] | None:
    if not dsa_list:
        return None

    def is_trial(dsa: dict[str, Any]) -> bool:
        sku = dsa.get("Sku") or {}
        sprops = sku.get("Properties") or {}
        return bool(sprops.get("IsTrial")) or str(sku.get("SkuType") or "").lower() == "trial"

    def is_preorder(dsa: dict[str, Any]) -> bool:
        return bool(((dsa.get("Sku") or {}).get("Properties") or {}).get("IsPreOrder"))

    def has_purchase(dsa: dict[str, Any]) -> bool:
        return any(
            "Purchase" in (av.get("Actions") or [])
            and _is_relevant_gaming_platform(_availability_platforms(av))
            for av in (dsa.get("Availabilities") or [])
        )

    non_trial = [d for d in dsa_list if not is_trial(d)]
    pool = non_trial or dsa_list

    if preferred_sku_id:
        for d in pool:
            if (d.get("Sku") or {}).get("SkuId") == preferred_sku_id:
                return d

    full_non_pre = [
        d for d in pool
        if str((d.get("Sku") or {}).get("SkuType") or "").lower() == "full" and not is_preorder(d)
    ]
    if full_non_pre:
        purchasable = [d for d in full_non_pre if has_purchase(d)]
        return purchasable[0] if purchasable else full_non_pre[0]

    purchasable = [d for d in pool if has_purchase(d)]
    return purchasable[0] if purchasable else pool[0]


def _map_pass_brand(big_id: str) -> str:
    pid = big_id.strip().upper()
    return PASS_PRODUCT_ID_TO_BRAND.get(pid, f"PASS_{pid}")


def parse_pricing_and_subscriptions(
    dsa_list: list[dict[str, Any]] | None,
    preferred_sku_id: str | None,
    now: datetime,
    *,
    sigl_brands: set[str] | None = None,
) -> dict[str, Any]:
    entries = dsa_list or []
    primary_dsa = _select_primary_sku_availability(entries, preferred_sku_id)

    sku = (primary_dsa or {}).get("Sku") or {}
    sku_props = sku.get("Properties") or {}
    primary_sku_id = sku.get("SkuId")

    # Package size, supported languages, bundled product IDs, and platforms across non-trial SKUs
    sizes: list[int] = []
    languages: set[str] = set()
    platforms: set[str] = set()
    bundled_product_ids: list[str] = []

    target_dsas = [primary_dsa] if primary_dsa is not None else []
    for dsa in entries:
        if dsa is primary_dsa:
            continue
        s = dsa.get("Sku") or {}
        if not ((s.get("Properties") or {}).get("IsTrial")) and str(s.get("SkuType") or "").lower() != "trial":
            target_dsas.append(dsa)

    for dsa in target_dsas:
        s = dsa.get("Sku") or {}
        sp = s.get("Properties") or {}
        for pkg in sp.get("Packages") or []:
            sz = _safe_int(pkg.get("MaxDownloadSizeInBytes"))
            if sz is not None and sz > 0:
                sizes.append(sz)
            for lang in pkg.get("Languages") or []:
                if lang:
                    languages.add(str(lang))
            for dep in pkg.get("PlatformDependencies") or []:
                pname = dep.get("PlatformName")
                if pname:
                    platforms.add(str(pname))
        for bsku in sp.get("BundledSkus") or []:
            bid = str(bsku.get("BigId") or "").strip().upper()
            if bid and bid not in bundled_product_ids:
                bundled_product_ids.append(bid)

    regular_candidates: list[dict[str, Any]] = []
    member_discount_candidates: list[dict[str, Any]] = []
    sub_pass_ids: set[str] = set()
    sub_brands: set[str] = set(sigl_brands or set())

    # Scan availabilities on primary SKU (plus fallback across other non-trial SKUs for subscription passes)
    primary_avails = (primary_dsa or {}).get("Availabilities") or []
    for av in primary_avails:
        actions = av.get("Actions") or []
        av_plats = _availability_platforms(av)
        for p in av_plats:
            platforms.add(p)
        if "Purchase" not in actions:
            continue
        if not _is_relevant_gaming_platform(av_plats):
            continue
        cond = av.get("Conditions") or {}
        if not _is_window_active(cond.get("StartDate"), cond.get("EndDate"), now):
            continue

        price = ((av.get("OrderManagementData") or {}).get("Price") or {})
        msrp_cents = _price_to_cents(price.get("MSRP"))
        list_cents = _price_to_cents(price.get("ListPrice"))
        currency = price.get("CurrencyCode")
        rem_required = bool(av.get("RemediationRequired"))
        rems = av.get("Remediations") or []
        rem_big_ids = [
            str(r.get("BigId")).strip().upper()
            for r in rems
            if isinstance(r, dict) and r.get("BigId")
        ]

        if not rem_required:
            regular_candidates.append(
                {
                    "availability_id": av.get("AvailabilityId"),
                    "currency_code": currency,
                    "msrp_cents": msrp_cents,
                    "list_cents": list_cents,
                    "start_raw": cond.get("StartDate"),
                    "end_raw": cond.get("EndDate"),
                    "is_xbox": "Windows.Xbox" in av_plats,
                }
            )
        else:
            if list_cents == 0 and rem_big_ids:
                for bid in rem_big_ids:
                    sub_pass_ids.add(bid)
                    sub_brands.add(_map_pass_brand(bid))
            elif list_cents is not None and list_cents > 0 and rem_big_ids:
                member_discount_candidates.append(
                    {
                        "list_cents": list_cents,
                        "msrp_cents": msrp_cents,
                        "brands": [_map_pass_brand(bid) for bid in rem_big_ids],
                    }
                )

    # Also catch any subscription passes attached to non-primary non-trial SKUs
    for dsa in target_dsas[1:]:
        for av in dsa.get("Availabilities") or []:
            if "Purchase" not in (av.get("Actions") or []) or not av.get("RemediationRequired"):
                continue
            cond = av.get("Conditions") or {}
            if not _is_window_active(cond.get("StartDate"), cond.get("EndDate"), now):
                continue
            price = ((av.get("OrderManagementData") or {}).get("Price") or {})
            if _price_to_cents(price.get("ListPrice")) == 0:
                for r in av.get("Remediations") or []:
                    if isinstance(r, dict) and r.get("BigId"):
                        bid = str(r["BigId"]).strip().upper()
                        sub_pass_ids.add(bid)
                        sub_brands.add(_map_pass_brand(bid))

    chosen_reg: dict[str, Any] | None = None
    if regular_candidates:
        # Prefer Xbox platform availability, then lowest non-null list_cents
        regular_candidates.sort(
            key=lambda c: (
                0 if c["is_xbox"] else 1,
                c["list_cents"] if c["list_cents"] is not None else 10**12,
            )
        )
        chosen_reg = regular_candidates[0]

    original_price_cents = chosen_reg["msrp_cents"] if chosen_reg else None
    final_price_cents = chosen_reg["list_cents"] if chosen_reg else None
    if original_price_cents is None and final_price_cents is not None:
        original_price_cents = final_price_cents
    if (
        original_price_cents is not None
        and final_price_cents is not None
        and original_price_cents < final_price_cents
    ):
        original_price_cents = final_price_cents

    is_free = original_price_cents == 0 and final_price_cents == 0
    discount_pct = _compute_discount_pct(original_price_cents, final_price_cents)

    promo_start_at: str | None = None
    promo_end_at: str | None = None
    if chosen_reg and discount_pct and discount_pct > 0:
        promo_start_at = format_bq_ts(parse_iso_ts(chosen_reg["start_raw"]))
        promo_end_at = format_bq_ts(parse_iso_ts(chosen_reg["end_raw"]))

    member_final_price_cents: int | None = None
    member_discount_pct: int | None = None
    member_discount_brands: list[str] = []

    if member_discount_candidates:
        member_discount_candidates.sort(key=lambda c: c["list_cents"])
        best_mem = member_discount_candidates[0]
        if final_price_cents is None or best_mem["list_cents"] < final_price_cents:
            base_for_mem = original_price_cents or best_mem["msrp_cents"] or final_price_cents
            member_final_price_cents = best_mem["list_cents"]
            member_discount_pct = _compute_discount_pct(base_for_mem, member_final_price_cents)
            member_discount_brands = sorted(
                {
                    b
                    for c in member_discount_candidates
                    if c["list_cents"] == best_mem["list_cents"]
                    for b in c["brands"]
                }
            )
    elif final_price_cents is not None:
        member_final_price_cents = final_price_cents
        member_discount_pct = discount_pct

    sorted_sub_brands = sorted(sub_brands)
    sorted_sub_pass_ids = sorted(sub_pass_ids)

    in_game_pass = any(b.startswith("GAME_PASS") for b in sorted_sub_brands)
    in_ea_play = "EA_PLAY" in sorted_sub_brands
    in_ubisoft_plus = "UBISOFT_PLUS" in sorted_sub_brands

    return {
        "primary_sku_id": primary_sku_id,
        "primary_availability_id": chosen_reg["availability_id"] if chosen_reg else None,
        "currency_code": chosen_reg["currency_code"] if chosen_reg else None,
        "is_free": is_free,
        "original_price_cents": original_price_cents,
        "final_price_cents": final_price_cents,
        "discount_pct": discount_pct,
        "member_final_price_cents": member_final_price_cents,
        "member_discount_pct": member_discount_pct,
        "member_discount_brands": member_discount_brands,
        "promo_start_at": promo_start_at,
        "promo_end_at": promo_end_at,
        "subscription_brands": sorted_sub_brands,
        "subscription_pass_ids": sorted_sub_pass_ids,
        "in_game_pass": in_game_pass,
        "in_ea_play": in_ea_play,
        "in_ubisoft_plus": in_ubisoft_plus,
        "is_bundle": bool(sku_props.get("IsBundle")) or bool(bundled_product_ids),
        "is_preorder": bool(sku_props.get("IsPreOrder")),
        "bundled_product_ids": bundled_product_ids,
        "download_size_bytes": max(sizes) if sizes else None,
        "supported_languages": sorted(languages),
        "supported_languages_count": len(languages),
        "platforms": platforms,
    }


def _extract_media(lp: dict[str, Any]) -> dict[str, Any]:
    images = lp.get("Images") or []

    def best_image(*purposes: str) -> str | None:
        for purpose in purposes:
            candidates = [
                img
                for img in images
                if img.get("ImagePurpose") == purpose and img.get("Uri")
            ]
            if candidates:
                candidates.sort(
                    key=lambda im: (int(im.get("Width") or 0) * int(im.get("Height") or 0)),
                    reverse=True,
                )
                return _normalize_url(candidates[0].get("Uri"))
        return None

    screenshots = list(
        dict.fromkeys(
            url
            for img in images
            if img.get("ImagePurpose") == "Screenshot"
            and (url := _normalize_url(img.get("Uri")))
        )
    )

    cms_videos = lp.get("CMSVideos") or []
    videos = lp.get("Videos") or []

    trailer_hls_urls = list(
        dict.fromkeys(
            url
            for v in cms_videos
            if (url := _normalize_url(v.get("HLS")))
        )
    )
    trailer_dash_urls = list(
        dict.fromkeys(
            url
            for v in cms_videos
            if (url := _normalize_url(v.get("DASH")))
        )
    )
    trailer_urls = list(
        dict.fromkeys(
            url
            for v in videos
            if (url := _normalize_url(v.get("Uri")))
        )
    )

    return {
        "box_art_url": best_image("BoxArt"),
        "poster_url": best_image("Poster"),
        "branded_key_art_url": best_image("BrandedKeyArt"),
        "super_hero_art_url": best_image("SuperHeroArt", "Hero"),
        "titled_hero_art_url": best_image("TitledHeroArt"),
        "promo_square_art_url": best_image("FeaturePromotionalSquareArt"),
        "logo_url": best_image("Logo"),
        "screenshot_urls": screenshots,
        "trailer_hls_urls": trailer_hls_urls,
        "trailer_dash_urls": trailer_dash_urls,
        "trailer_urls": trailer_urls,
    }


def _extract_ratings(usage_data: list[dict[str, Any]] | None) -> dict[str, Any]:
    by_span: dict[str, dict[str, Any]] = {}
    for entry in usage_data or []:
        span = entry.get("AggregateTimeSpan")
        if span:
            by_span[str(span)] = entry

    def span_values(span: str) -> tuple[float | None, int | None]:
        row = by_span.get(span) or {}
        total = _safe_int(row.get("RatingCount"))
        score = _safe_float(row.get("AverageRating"))
        if total is None or total == 0:
            score = None
        return score, total

    all_score, all_total = span_values("AllTime")
    d30_score, d30_total = span_values("30Days")
    d7_score, d7_total = span_values("7Days")

    return {
        "star_rating_score": all_score,
        "star_rating_total": all_total,
        "rating_30d_score": d30_score,
        "rating_30d_total": d30_total,
        "rating_7d_score": d7_score,
        "rating_7d_total": d7_total,
    }


def _extract_content_rating(content_ratings: list[dict[str, Any]] | None) -> tuple[str | None, list[str], list[str]]:
    ratings = content_ratings or []
    esrb = next((r for r in ratings if r.get("RatingSystem") == "ESRB"), None)
    chosen = esrb or (ratings[0] if ratings else None)
    if not chosen:
        return None, [], []

    raw_id = str(chosen.get("RatingId") or "").strip()
    normalized = ESRB_RATING_NORMALIZATION.get(raw_id.upper(), raw_id or None)
    descriptors = list(
        dict.fromkeys(str(d).strip() for d in (chosen.get("RatingDescriptors") or []) if d)
    )
    interactive = list(
        dict.fromkeys(str(el).strip() for el in (chosen.get("InteractiveElements") or []) if el)
    )
    return normalized, descriptors, interactive


def _extract_attributes(attributes: list[dict[str, Any]] | None) -> dict[str, Any]:
    attrs = attributes or []
    names: list[str] = []
    name_set: set[str] = set()
    max_offline: int | None = None
    max_online: int | None = None

    for attr in attrs:
        name = str(attr.get("Name") or "").strip()
        if not name:
            continue
        if name not in name_set:
            names.append(name)
            name_set.add(name)
        max_val = _safe_int(attr.get("Maximum"))
        if name in ("XblLocalMultiPlayer", "XblLocalCoop", "SharedSplitScreen") and max_val is not None:
            max_offline = max(max_offline or 0, max_val)
        elif name in ("XblOnlineMultiPlayer", "XblOnlineCoop") and max_val is not None:
            max_online = max(max_online or 0, max_val)

    if max_offline is None and "SinglePlayer" in name_set:
        max_offline = 1

    return {
        "capabilities": sorted(names),
        "single_player": "SinglePlayer" in name_set,
        "online_multiplayer": "XblOnlineMultiPlayer" in name_set or "XboxLiveCrossGenMP" in name_set,
        "local_multiplayer": "XblLocalMultiPlayer" in name_set or "SharedSplitScreen" in name_set,
        "online_coop": "XblOnlineCoop" in name_set,
        "local_coop": "XblLocalCoop" in name_set,
        "cross_platform_multiplayer": "XblCrossPlatformMultiPlayer" in name_set,
        "cross_platform_coop": "XblCrossPlatformCoop" in name_set,
        "max_offline_players": max_offline,
        "max_online_players": max_online,
        "xbox_play_anywhere": "XPA" in name_set,
        "series_xs_optimized": "ConsoleGen9Optimized" in name_set,
        "xbox_one_x_enhanced": "CapabilityXboxEnhanced" in name_set,
        "smart_delivery": "ConsoleCrossGen" in name_set,
        "supports_4k": "Capability4k" in name_set,
        "supports_hdr": "CapabilityHDR" in name_set,
        "supports_60fps": "60fps" in name_set,
        "supports_120fps": "120fps" in name_set,
        "supports_ray_tracing": "RayTracing" in name_set,
        "xbox_live_achievements": "XblAchievements" in name_set,
        "xbox_live_cloud_saves": "XblCloudSaves" in name_set,
        "vr_supported": "VREnabled" in name_set or "MixedRealitySeated" in name_set,
    }


def parse_missing_product(product_id: str, now: datetime) -> dict[str, dict[str, Any]]:
    pid = str(product_id).strip().upper()
    enriched_at = format_bq_ts(now)
    raw_json = json.dumps({"ProductId": pid, "missing": True}, separators=(",", ":"))
    err_hash = _compute_hash({"product_id": pid, "missing": True})

    return {
        "game": {
            "product_id": pid,
            "fetch_success": False,
            "name": None,
            "short_title": None,
            "developer_name": None,
            "publisher_name": None,
            "short_description": None,
            "long_description": None,
            "release_date": None,
            "is_coming_soon": False,
            "product_type": None,
            "product_kind": None,
            "product_family": None,
            "product_group_id": None,
            "product_group_name": None,
            "is_bundle": False,
            "is_demo": False,
            "is_preorder": False,
            "has_addons": False,
            "is_microsoft_product": False,
            "xbox_one": False,
            "xbox_series_xs": False,
            "pc": False,
            "xbox_play_anywhere": False,
            "series_xs_optimized": False,
            "xbox_one_x_enhanced": False,
            "smart_delivery": False,
            "supports_4k": False,
            "supports_hdr": False,
            "supports_60fps": False,
            "supports_120fps": False,
            "supports_ray_tracing": False,
            "vr_supported": False,
            "single_player": False,
            "online_multiplayer": False,
            "local_multiplayer": False,
            "online_coop": False,
            "local_coop": False,
            "cross_platform_multiplayer": False,
            "cross_platform_coop": False,
            "max_offline_players": None,
            "max_online_players": None,
            "xbox_live_achievements": False,
            "xbox_live_cloud_saves": False,
            "xbox_live_gold_required": False,
            "download_size_bytes": None,
            "supported_languages": [],
            "supported_languages_count": 0,
            "content_rating": None,
            "minimum_user_age": None,
            "content_descriptors": [],
            "interactive_elements": [],
            "primary_category": None,
            "categories": [],
            "subcategory": None,
            "franchises": [],
            "capabilities": [],
            "xbox_title_ids": [],
            "default_xbox_title_id": None,
            "legacy_xbox_product_id": None,
            "package_family_name": None,
            "bundled_product_ids": [],
            "bundle_product_ids": [],
            "addon_product_ids": [],
            "parent_product_ids": [],
            "revision_id": None,
            "last_modified_date": None,
            "raw_json": raw_json,
            "enriched_at": enriched_at,
        },
        "media": {
            "product_id": pid,
            "box_art_url": None,
            "poster_url": None,
            "branded_key_art_url": None,
            "super_hero_art_url": None,
            "titled_hero_art_url": None,
            "promo_square_art_url": None,
            "logo_url": None,
            "screenshot_urls": [],
            "trailer_hls_urls": [],
            "trailer_dash_urls": [],
            "trailer_urls": [],
            "updated_at": enriched_at,
        },
        "pricing": {
            "product_id": pid,
            "preferred_sku_id": None,
            "primary_sku_id": None,
            "primary_availability_id": None,
            "currency_code": None,
            "is_free": False,
            "original_price_cents": None,
            "final_price_cents": None,
            "discount_pct": None,
            "member_final_price_cents": None,
            "member_discount_pct": None,
            "member_discount_brands": [],
            "promo_start_at": None,
            "promo_end_at": None,
            "pricing_hash": err_hash,
            "updated_at": enriched_at,
        },
        "subscriptions": {
            "product_id": pid,
            "subscription_brands": [],
            "subscription_pass_ids": [],
            "in_game_pass": False,
            "in_ea_play": False,
            "in_ubisoft_plus": False,
            "subscriptions_hash": err_hash,
            "updated_at": enriched_at,
        },
        "ratings": {
            "product_id": pid,
            "star_rating_score": None,
            "star_rating_total": None,
            "rating_30d_score": None,
            "rating_30d_total": None,
            "rating_7d_score": None,
            "rating_7d_total": None,
            "ratings_hash": err_hash,
            "updated_at": enriched_at,
        },
    }


def parse_product(
    raw: dict[str, Any],
    now: datetime,
    *,
    sigl_brands: set[str] | None = None,
) -> dict[str, dict[str, Any]]:
    product_id = str(raw["ProductId"]).strip().upper()
    raw_json = json.dumps(raw, separators=(",", ":"), ensure_ascii=False)
    enriched_at = format_bq_ts(now)

    lp = (raw.get("LocalizedProperties") or [{}])[0] or {}
    mp = (raw.get("MarketProperties") or [{}])[0] or {}
    props = raw.get("Properties") or {}

    preferred_sku_id = raw.get("PreferredSkuId")
    pricing_sub = parse_pricing_and_subscriptions(
        raw.get("DisplaySkuAvailabilities"),
        preferred_sku_id,
        now,
        sigl_brands=sigl_brands,
    )
    attrs = _extract_attributes(props.get("Attributes"))
    media_urls = _extract_media(lp)
    ratings_core = _extract_ratings(mp.get("UsageData"))
    content_rating, content_descriptors, interactive_elements = _extract_content_rating(
        mp.get("ContentRatings")
    )

    raw_release = mp.get("OriginalReleaseDate")
    release_dt = parse_iso_ts(raw_release)
    is_coming_soon = (
        (release_dt is not None and release_dt > now)
        or (release_dt is None and _is_sentinel_future_date(raw_release))
        or pricing_sub["is_preorder"]
    )

    # Alternate IDs (XboxTitleId is the bridge to future Xbox Live social/achievement APIs)
    xbox_title_ids: list[str] = []
    legacy_xbox_product_id: str | None = None
    for alt in raw.get("AlternateIds") or []:
        id_type = alt.get("IdType")
        val = str(alt.get("Value") or "").strip()
        if not val:
            continue
        if id_type == "XboxTitleId" and val not in xbox_title_ids:
            xbox_title_ids.append(val)
        elif id_type == "LegacyXboxProductId" and not legacy_xbox_product_id:
            legacy_xbox_product_id = val

    # Related products (bundles, add-ons, parent)
    bundle_product_ids: list[str] = []
    addon_product_ids: list[str] = []
    parent_product_ids: list[str] = []
    for rel in mp.get("RelatedProducts") or []:
        rid = str(rel.get("RelatedProductId") or "").strip().upper()
        rtype = str(rel.get("RelationshipType") or "")
        if not rid:
            continue
        if rtype in ("Bundle", "SellableBy") and rid not in bundle_product_ids:
            bundle_product_ids.append(rid)
        elif rtype in ("AddOn", "Extends") and rid not in addon_product_ids:
            addon_product_ids.append(rid)
        elif rtype == "Parent" and rid not in parent_product_ids:
            parent_product_ids.append(rid)

    gen_compat = set(props.get("XboxConsoleGenCompatible") or [])
    gen_opt = set(props.get("XboxConsoleGenOptimized") or [])
    sku_platforms = pricing_sub["platforms"]

    xbox_one = ("ConsoleGen8" in gen_compat) or (not gen_compat and "Windows.Xbox" in sku_platforms)
    xbox_series_xs = ("ConsoleGen9" in gen_compat) or ("ConsoleGen9" in gen_opt) or attrs["series_xs_optimized"]
    xbox_play_anywhere = attrs["xbox_play_anywhere"] or bool(props.get("XboxXPA"))
    pc = ("Windows.Desktop" in sku_platforms) or xbox_play_anywhere

    categories = list(
        dict.fromkeys(
            str(c).strip()
            for c in ([props.get("Category")] + list(props.get("Categories") or []))
            if c and str(c).strip()
        )
    )
    franchises = list(
        dict.fromkeys(
            str(f).strip()
            for f in (lp.get("Franchises") or [])
            if f and str(f).strip()
        )
    )

    game = {
        "product_id": product_id,
        "fetch_success": True,
        "name": lp.get("ProductTitle"),
        "short_title": lp.get("ShortTitle") or None,
        "developer_name": lp.get("DeveloperName") or None,
        "publisher_name": lp.get("PublisherName") or None,
        "short_description": lp.get("ShortDescription") or None,
        "long_description": lp.get("ProductDescription") or None,
        "release_date": format_bq_ts(release_dt),
        "is_coming_soon": is_coming_soon,
        "product_type": raw.get("ProductType"),
        "product_kind": raw.get("ProductKind"),
        "product_family": raw.get("ProductFamily"),
        "product_group_id": props.get("ProductGroupId") or None,
        "product_group_name": props.get("ProductGroupName") or None,
        "is_bundle": pricing_sub["is_bundle"],
        "is_demo": bool(props.get("IsDemo")),
        "is_preorder": pricing_sub["is_preorder"],
        "has_addons": bool(props.get("HasAddOns")),
        "is_microsoft_product": bool(raw.get("IsMicrosoftProduct")),
        "xbox_one": xbox_one,
        "xbox_series_xs": xbox_series_xs,
        "pc": pc,
        "xbox_play_anywhere": xbox_play_anywhere,
        "series_xs_optimized": attrs["series_xs_optimized"] or ("ConsoleGen9" in gen_opt),
        "xbox_one_x_enhanced": attrs["xbox_one_x_enhanced"],
        "smart_delivery": attrs["smart_delivery"],
        "supports_4k": attrs["supports_4k"],
        "supports_hdr": attrs["supports_hdr"],
        "supports_60fps": attrs["supports_60fps"],
        "supports_120fps": attrs["supports_120fps"],
        "supports_ray_tracing": attrs["supports_ray_tracing"],
        "vr_supported": attrs["vr_supported"],
        "single_player": attrs["single_player"],
        "online_multiplayer": attrs["online_multiplayer"],
        "local_multiplayer": attrs["local_multiplayer"],
        "online_coop": attrs["online_coop"],
        "local_coop": attrs["local_coop"],
        "cross_platform_multiplayer": attrs["cross_platform_multiplayer"],
        "cross_platform_coop": attrs["cross_platform_coop"],
        "max_offline_players": attrs["max_offline_players"],
        "max_online_players": attrs["max_online_players"],
        "xbox_live_achievements": attrs["xbox_live_achievements"],
        "xbox_live_cloud_saves": attrs["xbox_live_cloud_saves"],
        "xbox_live_gold_required": bool(props.get("XboxLiveGoldRequired")),
        "download_size_bytes": pricing_sub["download_size_bytes"],
        "supported_languages": pricing_sub["supported_languages"],
        "supported_languages_count": pricing_sub["supported_languages_count"],
        "content_rating": content_rating,
        "minimum_user_age": _safe_int(mp.get("MinimumUserAge")),
        "content_descriptors": content_descriptors,
        "interactive_elements": interactive_elements,
        "primary_category": props.get("Category") or (categories[0] if categories else None),
        "categories": categories,
        "subcategory": props.get("Subcategory") or None,
        "franchises": franchises,
        "capabilities": attrs["capabilities"],
        "xbox_title_ids": xbox_title_ids,
        "default_xbox_title_id": xbox_title_ids[0] if xbox_title_ids else None,
        "legacy_xbox_product_id": legacy_xbox_product_id,
        "package_family_name": props.get("PackageFamilyName") or None,
        "bundled_product_ids": pricing_sub["bundled_product_ids"],
        "bundle_product_ids": bundle_product_ids,
        "addon_product_ids": addon_product_ids,
        "parent_product_ids": parent_product_ids,
        "revision_id": props.get("RevisionId") or None,
        "last_modified_date": format_bq_ts(parse_iso_ts(raw.get("LastModifiedDate"))),
        "raw_json": raw_json,
        "enriched_at": enriched_at,
    }

    media = {
        "product_id": product_id,
        **media_urls,
        "updated_at": enriched_at,
    }

    pricing_core = {
        "preferred_sku_id": preferred_sku_id,
        "primary_sku_id": pricing_sub["primary_sku_id"],
        "primary_availability_id": pricing_sub["primary_availability_id"],
        "currency_code": pricing_sub["currency_code"],
        "is_free": pricing_sub["is_free"],
        "original_price_cents": pricing_sub["original_price_cents"],
        "final_price_cents": pricing_sub["final_price_cents"],
        "discount_pct": pricing_sub["discount_pct"],
        "member_final_price_cents": pricing_sub["member_final_price_cents"],
        "member_discount_pct": pricing_sub["member_discount_pct"],
        "member_discount_brands": pricing_sub["member_discount_brands"],
        "promo_start_at": pricing_sub["promo_start_at"],
        "promo_end_at": pricing_sub["promo_end_at"],
    }
    pricing = {
        "product_id": product_id,
        **pricing_core,
        "pricing_hash": _compute_hash(pricing_core),
        "updated_at": enriched_at,
    }

    subscriptions_core = {
        "subscription_brands": pricing_sub["subscription_brands"],
        "subscription_pass_ids": pricing_sub["subscription_pass_ids"],
        "in_game_pass": pricing_sub["in_game_pass"],
        "in_ea_play": pricing_sub["in_ea_play"],
        "in_ubisoft_plus": pricing_sub["in_ubisoft_plus"],
    }
    subscriptions = {
        "product_id": product_id,
        **subscriptions_core,
        "subscriptions_hash": _compute_hash(subscriptions_core),
        "updated_at": enriched_at,
    }

    ratings = {
        "product_id": product_id,
        **ratings_core,
        "ratings_hash": _compute_hash(ratings_core),
        "updated_at": enriched_at,
    }

    return {
        "game": game,
        "media": media,
        "pricing": pricing,
        "subscriptions": subscriptions,
        "ratings": ratings,
    }
