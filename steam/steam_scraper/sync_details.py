"""Batched Steam app metadata, tags, categories, and change-history enrichment."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
from google.cloud import bigquery

from .bq import (
    bq_env,
    ensure_datasets,
    ensure_pipeline_runs,
    load_parquet,
    record_run,
    safe_record_failed_run,
)
from .http_client import SteamHttpClient, redact_secrets

logger = logging.getLogger(__name__)

GET_TAG_LIST_URL = "https://api.steampowered.com/IStoreService/GetTagList/v1/"
GET_CATEGORIES_URL = "https://api.steampowered.com/IStoreBrowseService/GetStoreCategories/v1/"
GET_ITEMS_URL = "https://api.steampowered.com/IStoreBrowseService/GetItems/v1/"
IMAGE_CDN = "https://shared.fastly.steamstatic.com/store_item_assets/"
VIDEO_CDN = "https://video.fastly.steamstatic.com/store_trailers/"

_TAGS_SCHEMA = pa.schema([
    pa.field("tag_id", pa.int64(), nullable=False),
    pa.field("name", pa.string(), nullable=False),
    pa.field("updated_at", pa.timestamp("us", tz="UTC"), nullable=False),
])

_CATEGORIES_SCHEMA = pa.schema([
    pa.field("category_id", pa.int64(), nullable=False),
    pa.field("category_type", pa.int64(), nullable=False),
    pa.field("internal_name", pa.string(), nullable=False),
    pa.field("display_name", pa.string(), nullable=False),
    pa.field("updated_at", pa.timestamp("us", tz="UTC"), nullable=False),
])

_DETAILS_SCHEMA = pa.schema([
    pa.field("appid", pa.int64(), nullable=False),
    pa.field("fetch_success_code", pa.int64(), nullable=False),
    pa.field("visible", pa.bool_(), nullable=False),
    pa.field("name", pa.string(), nullable=True),
    pa.field("item_type", pa.int64(), nullable=True),
    pa.field("app_type_code", pa.int64(), nullable=True),
    pa.field("store_url_path", pa.string(), nullable=True),
    pa.field("short_description", pa.string(), nullable=True),
    pa.field("full_description_bbcode", pa.string(), nullable=True),
    pa.field("is_free", pa.bool_(), nullable=False),
    pa.field("final_price_cents", pa.int64(), nullable=True),
    pa.field("original_price_cents", pa.int64(), nullable=True),
    pa.field("discount_pct", pa.int64(), nullable=True),
    pa.field("formatted_final_price", pa.string(), nullable=True),
    pa.field("release_date", pa.timestamp("us", tz="UTC"), nullable=True),
    pa.field("original_steam_release_date", pa.timestamp("us", tz="UTC"), nullable=True),
    pa.field("original_release_date", pa.timestamp("us", tz="UTC"), nullable=True),
    pa.field("is_coming_soon", pa.bool_(), nullable=False),
    pa.field("is_early_access", pa.bool_(), nullable=False),
    pa.field("custom_release_date_message", pa.string(), nullable=True),
    pa.field("review_count", pa.int64(), nullable=True),
    pa.field("review_pct", pa.int64(), nullable=True),
    pa.field("review_score", pa.int64(), nullable=True),
    pa.field("review_score_label", pa.string(), nullable=True),
    pa.field("english_review_count", pa.int64(), nullable=True),
    pa.field("english_review_pct", pa.int64(), nullable=True),
    pa.field("developers", pa.list_(pa.string())),
    pa.field("publishers", pa.list_(pa.string())),
    pa.field("franchises", pa.list_(pa.string())),
    pa.field("tag_ids", pa.list_(pa.int64())),
    pa.field("tag_weights_json", pa.string(), nullable=False),
    pa.field("player_category_ids", pa.list_(pa.int64())),
    pa.field("feature_category_ids", pa.list_(pa.int64())),
    pa.field("controller_category_ids", pa.list_(pa.int64())),
    pa.field("windows", pa.bool_(), nullable=False),
    pa.field("mac", pa.bool_(), nullable=False),
    pa.field("linux", pa.bool_(), nullable=False),
    pa.field("vr_supported", pa.bool_(), nullable=False),
    pa.field("steam_deck_compat", pa.int64(), nullable=True),
    pa.field("steam_os_compat", pa.int64(), nullable=True),
    pa.field("content_rating", pa.string(), nullable=True),
    pa.field("content_descriptors", pa.list_(pa.string())),
    pa.field("required_age", pa.int64(), nullable=True),
    pa.field("supported_languages_count", pa.int64(), nullable=False),
    pa.field("full_audio_languages_count", pa.int64(), nullable=False),
    pa.field("header_image_url", pa.string(), nullable=True),
    pa.field("cover_image_url", pa.string(), nullable=True),
    pa.field("cover_image_2x_url", pa.string(), nullable=True),
    pa.field("main_capsule_url", pa.string(), nullable=True),
    pa.field("library_hero_url", pa.string(), nullable=True),
    pa.field("assets_last_modified_unix", pa.int64(), nullable=True),
    pa.field("screenshot_urls", pa.list_(pa.string())),
    pa.field("screenshot_thumb_urls", pa.list_(pa.string())),
    pa.field("trailer_micro_urls", pa.list_(pa.string())),
    pa.field("trailer_hls_urls", pa.list_(pa.string())),
    pa.field("links_json", pa.string(), nullable=False),
    pa.field("content_hash", pa.string(), nullable=False),
    pa.field("raw_json", pa.string(), nullable=False),
    pa.field("enriched_at", pa.timestamp("us", tz="UTC"), nullable=False),
])

_PAYLOAD_COLS = [f.name for f in _DETAILS_SCHEMA if f.name not in {"appid", "enriched_at"}]


def _int_or_none(v) -> int | None:
    return int(v) if v not in (None, "") else None


def _pos_int(v) -> int | None:
    n = _int_or_none(v)
    return n if n is not None and n > 0 else None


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


def parse_store_item(item: dict) -> dict:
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
    fmt = _str_or_none(assets.get("asset_url_format"))

    tag_weights = [{"tagid": int(t["tagid"]), "weight": int(t.get("weight") or 0)} for t in (item.get("tags") or []) if t.get("tagid") is not None]
    tag_ids = [t["tagid"] for t in tag_weights] or [int(tid) for tid in (item.get("tagids") or [])]
    tag_weights_json = json.dumps(tag_weights, separators=(",", ":"))

    screenshots, thumbs = [], []
    seen_ss: set[str] = set()
    for bucket in ("all_ages_screenshots", "mature_content_screenshots"):
        for entry in (item.get("screenshots") or {}).get(bucket) or []:
            fn = _str_or_none(entry.get("filename"))
            if fn:
                url = IMAGE_CDN + fn.lstrip("/")
                if url not in seen_ss:
                    seen_ss.add(url)
                    screenshots.append(url)
                    thumbs.append(_thumb_url(url))

    micros_out, hls_out = [], []
    seen_m, seen_h = set(), set()
    for bucket in ("highlights", "other_trailers"):
        for tr in (item.get("trailers") or {}).get(bucket) or []:
            m_list = tr.get("microtrailer") or []
            chosen = next((m["filename"] for m in m_list if m.get("type") == "video/mp4" and m.get("filename")), None)
            if not chosen:
                chosen = next((m["filename"] for m in m_list if m.get("filename")), None)
            if chosen:
                u = VIDEO_CDN + str(chosen).lstrip("/")
                if u not in seen_m:
                    seen_m.add(u)
                    micros_out.append(u)
            for ad in tr.get("adaptive_trailers") or []:
                if ad.get("encoding") == "hls_h264" and ad.get("cdn_path"):
                    u = VIDEO_CDN + str(ad["cdn_path"]).lstrip("/")
                    if u not in seen_h:
                        seen_h.add(u)
                        hls_out.append(u)

    final_price = _int_or_none(best_opt.get("final_price_in_cents"))
    orig_price = _int_or_none(best_opt.get("original_price_in_cents"))
    if orig_price is None and final_price is not None:
        orig_price = final_price
    discount_pct = _int_or_none(best_opt.get("discount_pct"))

    fetch_success_code = int(item.get("success") or 0)
    visible = bool(item.get("visible", False))
    name = _str_or_none(item.get("name"))
    short_desc = _str_or_none(basic.get("short_description"))
    is_free = bool(item.get("is_free", False))
    release_unix = _pos_int(release.get("steam_release_date"))
    orig_steam_unix = _pos_int(release.get("original_steam_release_date"))
    orig_unix = _pos_int(release.get("original_release_date"))
    is_coming_soon = bool(release.get("is_coming_soon", False))
    is_early_access = bool(release.get("is_early_access", False))
    review_count = _int_or_none(summary_all.get("review_count"))
    review_pct = _int_or_none(summary_all.get("percent_positive"))
    review_score = _int_or_none(summary_all.get("review_score"))
    deck_compat = _int_or_none(platforms.get("steam_deck_compat_category"))
    assets_lm = _pos_int(assets.get("last_modified"))

    hash_payload = {
        "fetch_success_code": fetch_success_code, "visible": visible, "name": name,
        "is_free": is_free, "final_price_cents": final_price, "original_price_cents": orig_price,
        "discount_pct": discount_pct, "release_date_unix": release_unix,
        "is_coming_soon": is_coming_soon, "is_early_access": is_early_access,
        "review_count": review_count, "review_pct": review_pct, "review_score": review_score,
        "tag_ids": tag_ids, "tag_weights_json": tag_weights_json,
        "steam_deck_compat": deck_compat, "assets_last_modified_unix": assets_lm,
        "short_description": short_desc,
    }
    content_hash = hashlib.sha256(json.dumps(hash_payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    langs = item.get("supported_languages") or []
    return {
        "appid": appid,
        "fetch_success_code": fetch_success_code,
        "visible": visible,
        "name": name,
        "item_type": _int_or_none(item.get("item_type")),
        "app_type_code": _int_or_none(item.get("type")),
        "store_url_path": _str_or_none(item.get("store_url_path")),
        "short_description": short_desc,
        "full_description_bbcode": _str_or_none(item.get("full_description_bbcode")),
        "is_free": is_free,
        "final_price_cents": final_price,
        "original_price_cents": orig_price,
        "discount_pct": discount_pct,
        "formatted_final_price": _str_or_none(best_opt.get("formatted_final_price")),
        "release_date": datetime.fromtimestamp(release_unix, tz=timezone.utc) if release_unix else None,
        "original_steam_release_date": datetime.fromtimestamp(orig_steam_unix, tz=timezone.utc) if orig_steam_unix else None,
        "original_release_date": datetime.fromtimestamp(orig_unix, tz=timezone.utc) if orig_unix else None,
        "is_coming_soon": is_coming_soon,
        "is_early_access": is_early_access,
        "custom_release_date_message": _str_or_none(release.get("custom_release_date_message")),
        "review_count": review_count,
        "review_pct": review_pct,
        "review_score": review_score,
        "review_score_label": _str_or_none(summary_all.get("review_score_label")),
        "english_review_count": _int_or_none(summary_lang.get("review_count")),
        "english_review_pct": _int_or_none(summary_lang.get("percent_positive")),
        "developers": [str(d["name"]) for d in (basic.get("developers") or []) if d.get("name")],
        "publishers": [str(p["name"]) for p in (basic.get("publishers") or []) if p.get("name")],
        "franchises": [str(f["name"]) for f in (basic.get("franchises") or []) if f.get("name")],
        "tag_ids": tag_ids,
        "tag_weights_json": tag_weights_json,
        "player_category_ids": [int(c) for c in (cats.get("supported_player_categoryids") or [])],
        "feature_category_ids": [int(c) for c in (cats.get("feature_categoryids") or [])],
        "controller_category_ids": [int(c) for c in (cats.get("controller_categoryids") or [])],
        "windows": bool(platforms.get("windows", False)),
        "mac": bool(platforms.get("mac", False)),
        "linux": bool(platforms.get("linux", False)),
        "vr_supported": bool(vr and any(vr.values())),
        "steam_deck_compat": deck_compat,
        "steam_os_compat": _int_or_none(platforms.get("steam_os_compat_category")),
        "content_rating": _str_or_none(rating.get("rating")),
        "content_descriptors": [str(d) for d in (rating.get("descriptors") or []) if d],
        "required_age": _int_or_none(rating.get("required_age")),
        "supported_languages_count": sum(1 for l in langs if l.get("supported")),
        "full_audio_languages_count": sum(1 for l in langs if l.get("full_audio")),
        "header_image_url": _asset_url(fmt, _str_or_none(assets.get("header"))),
        "cover_image_url": _asset_url(fmt, _str_or_none(assets.get("library_capsule"))),
        "cover_image_2x_url": _asset_url(fmt, _str_or_none(assets.get("library_capsule_2x"))),
        "main_capsule_url": _asset_url(fmt, _str_or_none(assets.get("main_capsule"))),
        "library_hero_url": _asset_url(fmt, _str_or_none(assets.get("library_hero"))),
        "assets_last_modified_unix": assets_lm,
        "screenshot_urls": screenshots,
        "screenshot_thumb_urls": thumbs,
        "trailer_micro_urls": micros_out,
        "trailer_hls_urls": hls_out,
        "links_json": json.dumps(item.get("links") or [], separators=(",", ":")),
        "content_hash": content_hash,
        "raw_json": json.dumps(item, separators=(",", ":"), ensure_ascii=False),
    }


def fetch_details_batch(http: SteamHttpClient, appids: list[int], *, language: str = "english", country: str = "US") -> list[dict]:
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
    by_id = {rec["appid"]: rec for rec in (parse_store_item(i) for i in (resp.get("store_items") or []))}
    # Stub omitted appids so delisted/invalid IDs aren't retried forever.
    return [by_id.get(a) or parse_store_item({"id": a, "success": 0, "visible": False}) for a in unique_ids]


def details_to_arrow_table(rows: list[dict], enriched_at: datetime) -> pa.Table:
    cols = {f.name: [r[f.name] for r in rows] for f in _DETAILS_SCHEMA if f.name != "enriched_at"}
    cols["enriched_at"] = [enriched_at] * len(rows)
    return pa.table(cols, schema=_DETAILS_SCHEMA)


def _ensure_tables(bq: bigquery.Client, ds_id: str, location: str) -> None:
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{ds_id}.tags` (
        tag_id INT64 NOT NULL, name STRING NOT NULL, updated_at TIMESTAMP NOT NULL
    )
    """, location=location).result()
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{ds_id}.categories` (
        category_id INT64 NOT NULL, category_type INT64 NOT NULL,
        internal_name STRING NOT NULL, display_name STRING NOT NULL, updated_at TIMESTAMP NOT NULL
    )
    """, location=location).result()
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{ds_id}.app_details` (
        appid INT64 NOT NULL, fetch_success_code INT64 NOT NULL, visible BOOL NOT NULL,
        name STRING, item_type INT64, app_type_code INT64, store_url_path STRING,
        short_description STRING, full_description_bbcode STRING, is_free BOOL NOT NULL,
        final_price_cents INT64, original_price_cents INT64, discount_pct INT64, formatted_final_price STRING,
        release_date TIMESTAMP, original_steam_release_date TIMESTAMP, original_release_date TIMESTAMP,
        is_coming_soon BOOL NOT NULL, is_early_access BOOL NOT NULL, custom_release_date_message STRING,
        review_count INT64, review_pct INT64, review_score INT64, review_score_label STRING,
        english_review_count INT64, english_review_pct INT64,
        developers ARRAY<STRING>, publishers ARRAY<STRING>, franchises ARRAY<STRING>,
        tag_ids ARRAY<INT64>, tag_weights_json STRING NOT NULL,
        player_category_ids ARRAY<INT64>, feature_category_ids ARRAY<INT64>, controller_category_ids ARRAY<INT64>,
        windows BOOL NOT NULL, mac BOOL NOT NULL, linux BOOL NOT NULL, vr_supported BOOL NOT NULL,
        steam_deck_compat INT64, steam_os_compat INT64,
        content_rating STRING, content_descriptors ARRAY<STRING>, required_age INT64,
        supported_languages_count INT64 NOT NULL, full_audio_languages_count INT64 NOT NULL,
        header_image_url STRING, cover_image_url STRING, cover_image_2x_url STRING,
        main_capsule_url STRING, library_hero_url STRING, assets_last_modified_unix INT64,
        screenshot_urls ARRAY<STRING>, screenshot_thumb_urls ARRAY<STRING>,
        trailer_micro_urls ARRAY<STRING>, trailer_hls_urls ARRAY<STRING>,
        links_json STRING NOT NULL, content_hash STRING NOT NULL, raw_json STRING NOT NULL,
        first_enriched_at TIMESTAMP NOT NULL, updated_at TIMESTAMP NOT NULL
    ) CLUSTER BY appid
    """, location=location).result()
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{ds_id}.app_details_history` (
        appid INT64 NOT NULL, snapshot_at TIMESTAMP NOT NULL, content_hash STRING NOT NULL,
        fetch_success_code INT64 NOT NULL, visible BOOL NOT NULL, name STRING, is_free BOOL NOT NULL,
        final_price_cents INT64, original_price_cents INT64, discount_pct INT64, release_date TIMESTAMP,
        is_coming_soon BOOL NOT NULL, is_early_access BOOL NOT NULL,
        review_count INT64, review_pct INT64, review_score INT64,
        tag_ids ARRAY<INT64>, tag_weights_json STRING NOT NULL,
        steam_deck_compat INT64, assets_last_modified_unix INT64, short_description STRING
    ) PARTITION BY DATE(snapshot_at) CLUSTER BY appid
    """, location=location).result()


def run_details_sync(
    *,
    limit: int | None = None,
    refresh_stale_days: int | None = None,
    explicit_appids: list[int] | None = None,
    skip_reference: bool = False,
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
    apps_tbl = f"{ds_id}.apps"
    details_tbl = f"{ds_id}.app_details"
    history_tbl = f"{ds_id}.app_details_history"
    staging_tbl = f"{project}.{staging}.app_details_staging"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id, location)
    _ensure_tables(bq, ds_id, location)

    run_id = uuid.uuid4().hex
    started_at = datetime.now(timezone.utc)
    sync_mode = "STALE_REFRESH" if refresh_stale_days is not None else "INCREMENTAL"
    fetched = inserted = updated = history = cleared = 0

    def _flush(buf: list[dict]) -> None:
        nonlocal inserted, updated, history, cleared
        if not buf:
            return
        load_parquet(bq, staging_tbl, details_to_arrow_table(buf, datetime.now(timezone.utc)), location=location)

        h_job = bq.query(f"""
        INSERT INTO `{history_tbl}` (
            appid, snapshot_at, content_hash, fetch_success_code, visible, name, is_free,
            final_price_cents, original_price_cents, discount_pct, release_date,
            is_coming_soon, is_early_access, review_count, review_pct, review_score,
            tag_ids, tag_weights_json, steam_deck_compat, assets_last_modified_unix, short_description
        )
        SELECT S.appid, S.enriched_at, S.content_hash, S.fetch_success_code, S.visible, S.name, S.is_free,
            S.final_price_cents, S.original_price_cents, S.discount_pct, S.release_date,
            S.is_coming_soon, S.is_early_access, S.review_count, S.review_pct, S.review_score,
            S.tag_ids, S.tag_weights_json, S.steam_deck_compat, S.assets_last_modified_unix, S.short_description
        FROM `{staging_tbl}` S
        LEFT JOIN `{details_tbl}` T ON T.appid = S.appid
        WHERE T.appid IS NULL OR T.content_hash IS DISTINCT FROM S.content_hash
        """, location=location)
        h_job.result()
        history += int(h_job.dml_stats.inserted_row_count or 0)

        upd_sql = ", ".join([f"{c} = S.{c}" for c in _PAYLOAD_COLS] + ["updated_at = S.enriched_at"])
        ins_cols = ", ".join(["appid", *_PAYLOAD_COLS, "first_enriched_at", "updated_at"])
        ins_vals = ", ".join(["S.appid", *[f"S.{c}" for c in _PAYLOAD_COLS], "S.enriched_at", "S.enriched_at"])
        m_job = bq.query(f"""
        MERGE `{details_tbl}` T USING `{staging_tbl}` S ON T.appid = S.appid
        WHEN MATCHED THEN UPDATE SET {upd_sql}
        WHEN NOT MATCHED THEN INSERT ({ins_cols}) VALUES ({ins_vals})
        """, location=location)
        m_job.result()
        inserted += int(m_job.dml_stats.inserted_row_count or 0)
        updated += int(m_job.dml_stats.updated_row_count or 0)

        c_job = bq.query(
            f"UPDATE `{apps_tbl}` SET needs_detail_refresh = FALSE WHERE needs_detail_refresh = TRUE AND appid IN (SELECT appid FROM `{staging_tbl}`)",
            location=location,
        )
        c_job.result()
        cleared += int(c_job.dml_stats.updated_row_count or 0)
        buf.clear()

    try:
        with SteamHttpClient(api_key, min_interval_seconds=interval) as http:
            if not skip_reference:
                now_ts = datetime.now(timezone.utc)
                raw_tags = (http.get_json(GET_TAG_LIST_URL, params={"language": language}, include_key=True).get("response") or {}).get("tags") or []
                tags = sorted({int(t["tagid"]): str(t.get("name") or "") for t in raw_tags}.items())
                if tags:
                    load_parquet(bq, f"{ds_id}.tags", pa.table(
                        {"tag_id": [k for k, _ in tags], "name": [v for _, v in tags], "updated_at": [now_ts] * len(tags)},
                        schema=_TAGS_SCHEMA,
                    ), location=location)

                raw_cats = (http.get_json(GET_CATEGORIES_URL, params={"language": language}, include_key=False).get("response") or {}).get("categories") or []
                cats = sorted({
                    int(c["categoryid"]): (int(c.get("type") or 0), str(c.get("internal_name") or ""), str(c.get("display_name") or ""))
                    for c in raw_cats
                }.items())
                if cats:
                    load_parquet(bq, f"{ds_id}.categories", pa.table(
                        {
                            "category_id": [k for k, _ in cats],
                            "category_type": [v[0] for _, v in cats],
                            "internal_name": [v[1] for _, v in cats],
                            "display_name": [v[2] for _, v in cats],
                            "updated_at": [now_ts] * len(cats),
                        },
                        schema=_CATEGORIES_SCHEMA,
                    ), location=location)

            if explicit_appids is not None:
                targets = list(dict.fromkeys(explicit_appids))[:limit]
            else:
                q_params: list[bigquery.ScalarQueryParameter] = []
                if refresh_stale_days is not None:
                    sql = f"""
                    SELECT A.appid FROM `{apps_tbl}` A LEFT JOIN `{details_tbl}` D ON D.appid = A.appid
                    WHERE A.needs_detail_refresh = TRUE OR D.appid IS NULL
                       OR D.updated_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @stale_days DAY)
                    ORDER BY A.needs_detail_refresh DESC, A.appid ASC
                    """
                    q_params.append(bigquery.ScalarQueryParameter("stale_days", "INT64", int(refresh_stale_days)))
                else:
                    sql = f"SELECT appid FROM `{apps_tbl}` WHERE needs_detail_refresh = TRUE ORDER BY appid ASC"
                if limit is not None:
                    sql += "\nLIMIT @limit"
                    q_params.append(bigquery.ScalarQueryParameter("limit", "INT64", int(limit)))
                q_cfg = bigquery.QueryJobConfig(query_parameters=q_params) if q_params else None
                targets = [int(r["appid"]) for r in bq.query(sql, job_config=q_cfg, location=location).result()]

            logger.info("Starting app_details run_id=%s mode=%s targets=%d", run_id, sync_mode, len(targets))
            buf: list[dict] = []
            batches = [targets[i : i + batch_size] for i in range(0, len(targets), batch_size)]
            for idx, batch in enumerate(batches, 1):
                recs = fetch_details_batch(http, batch, language=language, country=country)
                fetched += len(recs)
                buf.extend(recs)
                if len(buf) >= flush_size or idx == len(batches):
                    _flush(buf)
                if idx % 10 == 0 or idx == len(batches):
                    logger.info("Details progress: batch %d/%d | fetched=%d/%d | ins=%d upd=%d hist=%d", idx, len(batches), fetched, len(targets), inserted, updated, history)

        record_run(
            bq, ds_id, run_id=run_id, pipeline_name="app_details", sync_mode=sync_mode,
            started_at=started_at, status="SUCCESS",
            fetched=fetched, inserted=inserted, updated=updated, location=location,
        )
        logger.info("app_details SUCCESS run_id=%s fetched=%d inserted=%d updated=%d history=%d cleared=%d", run_id, fetched, inserted, updated, history, cleared)
        return {"targeted": len(targets), "fetched": fetched, "inserted": inserted, "updated": updated, "history": history, "cleared": cleared}
    except Exception as exc:
        logger.error("app_details FAILED run_id=%s: %s", run_id, redact_secrets(str(exc), api_key))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="app_details", sync_mode=sync_mode,
            started_at=started_at, fetched=fetched, inserted=inserted, updated=updated,
            error_message=str(exc), secret=api_key, location=location,
        )
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Enrich pending Steam App IDs with store metadata into BigQuery.")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--refresh-stale-days", type=int, default=None)
    parser.add_argument("--appids", type=str, default=None)
    parser.add_argument("--skip-reference", action="store_true")
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    explicit = [int(x.strip()) for x in args.appids.split(",") if x.strip()] if args.appids else None
    run_details_sync(
        limit=args.limit,
        refresh_stale_days=args.refresh_stale_days,
        explicit_appids=explicit,
        skip_reference=args.skip_reference,
        env_file=args.env_file,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
