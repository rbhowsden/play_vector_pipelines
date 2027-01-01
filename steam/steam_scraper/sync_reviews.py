"""Two-track resumable Steam reviews sync (incremental + historical backfill) into BigQuery."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
from google.cloud import bigquery

from .bq import (
    bq_env,
    check_no_partition_expiration,
    ensure_datasets,
    ensure_pipeline_runs,
    load_parquet,
    record_run,
    safe_record_failed_run,
    sanitize_utf8,
)
from .http_client import SteamApiError, SteamHttpClient, redact_secrets

logger = logging.getLogger(__name__)

URL = "https://api.steampowered.com/IUserReviewsService/GetAppReviews/v1/"
FILTER_UPDATED = 2
PURCHASE_TYPE_ALL = 1
MIN_STEAM_TS = 1_063_324_800  # Sept 2003 (Steam launch); clamp corrupt/zero timestamps

_CORE_SCHEMA = pa.schema([
    pa.field("recommendationid", pa.string(), nullable=False),
    pa.field("appid", pa.int64(), nullable=False),
    pa.field("author_steamid", pa.string(), nullable=False),
    pa.field("language", pa.string(), nullable=False),
    pa.field("review", pa.string(), nullable=True),
    pa.field("voted_up", pa.bool_(), nullable=False),
    pa.field("timestamp_created", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("timestamp_updated", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("timestamp_updated_unix", pa.int64(), nullable=False),
    pa.field("playtime_at_review", pa.int64(), nullable=True),
    pa.field("steam_purchase", pa.bool_(), nullable=False),
    pa.field("received_for_free", pa.bool_(), nullable=False),
    pa.field("written_during_early_access", pa.bool_(), nullable=False),
    pa.field("refunded", pa.bool_(), nullable=False),
    pa.field("first_scraped_at", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("updated_at", pa.timestamp("us", tz="UTC"), nullable=False),
])

_METRICS_SCHEMA = pa.schema([
    pa.field("recommendationid", pa.string(), nullable=False),
    pa.field("appid", pa.int64(), nullable=False),
    pa.field("timestamp_created", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("scraped_at", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("votes_up", pa.int64(), nullable=False),
    pa.field("votes_funny", pa.int64(), nullable=False),
    pa.field("weighted_vote_score", pa.float64(), nullable=True),
    pa.field("comment_count", pa.int64(), nullable=False),
    pa.field("primarily_steam_deck", pa.bool_(), nullable=False),
    pa.field("author_num_reviews", pa.int64(), nullable=True),
    pa.field("author_playtime_forever", pa.int64(), nullable=True),
    pa.field("author_playtime_last_two_weeks", pa.int64(), nullable=True),
    pa.field("author_last_played", pa.timestamp("us", tz="UTC"), nullable=True),
])

_STATE_SCHEMA = pa.schema([
    pa.field("appid", pa.int64(), nullable=False),
    pa.field("tier", pa.string(), nullable=False),
    pa.field("catalog_review_count", pa.int64(), nullable=False),
    pa.field("last_synced_catalog_review_count", pa.int64(), nullable=True),
    pa.field("high_watermark_updated_unix", pa.int64(), nullable=True),
    pa.field("backfill_cursor", pa.string(), nullable=True),
    pa.field("backfill_floor_updated_unix", pa.int64(), nullable=True),
    pa.field("backfill_complete", pa.bool_(), nullable=False),
    pa.field("total_pages_fetched", pa.int64(), nullable=False),
    pa.field("total_reviews_fetched", pa.int64(), nullable=False),
    pa.field("last_incremental_at", pa.timestamp("us", tz="UTC"), nullable=True),
    pa.field("last_backfill_at", pa.timestamp("us", tz="UTC"), nullable=True),
    pa.field("updated_at", pa.timestamp("us", tz="UTC"), nullable=False),
])


def parse_review(appid: int, raw: dict) -> dict:
    rec_id = str(raw.get("recommendationid") or "").strip()
    if not rec_id:
        raise SteamApiError(f"Review missing recommendationid for appid={appid}")
    author = raw.get("author") or {}
    ts_created = int(raw.get("timestamp_created") or 0)
    ts_updated = int(raw.get("timestamp_updated") or ts_created)
    last_played = int(author["last_played"]) if author.get("last_played") else None
    if last_played is not None and last_played <= 0:
        last_played = None
    wvs = raw.get("weighted_vote_score")
    return {
        "recommendationid": rec_id,
        "appid": int(appid),
        "author_steamid": str(author.get("steamid") or "").strip(),
        "language": str(raw.get("language") or "unknown"),
        "review": sanitize_utf8(str(raw["review"])) if raw.get("review") is not None else None,
        "voted_up": bool(raw.get("voted_up", False)),
        "timestamp_created_unix": ts_created,
        "timestamp_updated_unix": ts_updated,
        "playtime_at_review": int(author["playtime_at_review"]) if author.get("playtime_at_review") not in (None, "") else None,
        "steam_purchase": bool(raw.get("steam_purchase", False)),
        "received_for_free": bool(raw.get("received_for_free", False)),
        "written_during_early_access": bool(raw.get("written_during_early_access", False)),
        "refunded": bool(raw.get("refunded", False)),
        "votes_up": int(raw.get("votes_up") or 0),
        "votes_funny": int(raw.get("votes_funny") or 0),
        "weighted_vote_score": float(wvs) if wvs not in (None, "") else None,
        "comment_count": int(raw.get("comment_count") or 0),
        "primarily_steam_deck": bool(raw.get("primarily_steam_deck", False)),
        "author_num_reviews": int(author["num_reviews"]) if author.get("num_reviews") not in (None, "") else None,
        "author_playtime_forever": int(author["playtime_forever"]) if author.get("playtime_forever") not in (None, "") else None,
        "author_playtime_last_two_weeks": int(author["playtime_last_two_weeks"]) if author.get("playtime_last_two_weeks") not in (None, "") else None,
        "author_last_played_unix": last_played,
    }


def fetch_review_page(http: SteamHttpClient, appid: int, cursor: str = "*") -> tuple[list[dict], str | None, int | None]:
    payload = {
        "appid": int(appid),
        "filter": FILTER_UPDATED,
        "purchase_type": PURCHASE_TYPE_ALL,
        "languages": ["all"],
        "num_per_page": 100,
        "cursor": cursor or "*",
    }
    resp = http.get_json(URL, params={"input_json": json.dumps(payload, separators=(",", ":"))}, include_key=False).get("response") or {}
    reviews = [parse_review(appid, item) for item in (resp.get("reviews") or [])]
    total = int(resp["total_matching"]) if resp.get("total_matching") not in (None, "") else None
    next_cursor = str(resp.get("cursor") or "").strip() or None
    if not reviews or next_cursor == cursor or (cursor == "*" and total and len(reviews) >= total):
        next_cursor = None
    return reviews, next_cursor, total


def dedupe_reviews(records: list[dict]) -> list[dict]:
    by_id: dict[str, dict] = {}
    for rec in records:
        prev = by_id.get(rec["recommendationid"])
        if prev is None or rec["timestamp_updated_unix"] >= prev["timestamp_updated_unix"]:
            by_id[rec["recommendationid"]] = rec
    return list(by_id.values())


def _safe_ts(unix_ts: int, fallback: datetime) -> datetime:
    return datetime.fromtimestamp(unix_ts, tz=timezone.utc) if unix_ts >= MIN_STEAM_TS else fallback


def reviews_to_core_table(records: list[dict], scraped_at: datetime) -> pa.Table:
    return pa.table(
        {
            "recommendationid": [r["recommendationid"] for r in records],
            "appid": [r["appid"] for r in records],
            "author_steamid": [r["author_steamid"] for r in records],
            "language": [r["language"] for r in records],
            "review": [r["review"] for r in records],
            "voted_up": [r["voted_up"] for r in records],
            "timestamp_created": [_safe_ts(r["timestamp_created_unix"], scraped_at) for r in records],
            "timestamp_updated": [_safe_ts(r["timestamp_updated_unix"], scraped_at) for r in records],
            "timestamp_updated_unix": [r["timestamp_updated_unix"] for r in records],
            "playtime_at_review": [r["playtime_at_review"] for r in records],
            "steam_purchase": [r["steam_purchase"] for r in records],
            "received_for_free": [r["received_for_free"] for r in records],
            "written_during_early_access": [r["written_during_early_access"] for r in records],
            "refunded": [r["refunded"] for r in records],
            "first_scraped_at": [scraped_at] * len(records),
            "updated_at": [scraped_at] * len(records),
        },
        schema=_CORE_SCHEMA,
    )


def reviews_to_metrics_table(records: list[dict], scraped_at: datetime) -> pa.Table:
    return pa.table(
        {
            "recommendationid": [r["recommendationid"] for r in records],
            "appid": [r["appid"] for r in records],
            "timestamp_created": [_safe_ts(r["timestamp_created_unix"], scraped_at) for r in records],
            "scraped_at": [scraped_at] * len(records),
            "votes_up": [r["votes_up"] for r in records],
            "votes_funny": [r["votes_funny"] for r in records],
            "weighted_vote_score": [r["weighted_vote_score"] for r in records],
            "comment_count": [r["comment_count"] for r in records],
            "primarily_steam_deck": [r["primarily_steam_deck"] for r in records],
            "author_num_reviews": [r["author_num_reviews"] for r in records],
            "author_playtime_forever": [r["author_playtime_forever"] for r in records],
            "author_playtime_last_two_weeks": [r["author_playtime_last_two_weeks"] for r in records],
            "author_last_played": [
                datetime.fromtimestamp(r["author_last_played_unix"], tz=timezone.utc)
                if r["author_last_played_unix"] and r["author_last_played_unix"] >= MIN_STEAM_TS
                else None
                for r in records
            ],
        },
        schema=_METRICS_SCHEMA,
    )


def states_to_table(states: list[dict], updated_at: datetime) -> pa.Table:
    deduped = list({s["appid"]: s for s in states}.values())
    return pa.table(
        {
            "appid": [s["appid"] for s in deduped],
            "tier": [s["tier"] for s in deduped],
            "catalog_review_count": [s["catalog_review_count"] for s in deduped],
            "last_synced_catalog_review_count": [s["last_synced_catalog_review_count"] for s in deduped],
            "high_watermark_updated_unix": [s["high_watermark_updated_unix"] for s in deduped],
            "backfill_cursor": [s["backfill_cursor"] for s in deduped],
            "backfill_floor_updated_unix": [s["backfill_floor_updated_unix"] for s in deduped],
            "backfill_complete": [s["backfill_complete"] for s in deduped],
            "total_pages_fetched": [s["total_pages_fetched"] for s in deduped],
            "total_reviews_fetched": [s["total_reviews_fetched"] for s in deduped],
            "last_incremental_at": [s["last_incremental_at"] for s in deduped],
            "last_backfill_at": [s["last_backfill_at"] for s in deduped],
            "updated_at": [updated_at] * len(deduped),
        },
        schema=_STATE_SCHEMA,
    )


def _ensure_tables(bq: bigquery.Client, ds_id: str, location: str, *, skip_metrics: bool) -> None:
    core_cols = """
        recommendationid STRING NOT NULL, appid INT64 NOT NULL, author_steamid STRING NOT NULL,
        language STRING NOT NULL, review STRING, voted_up BOOL NOT NULL,
        timestamp_created TIMESTAMP NOT NULL, timestamp_updated TIMESTAMP NOT NULL,
        timestamp_updated_unix INT64 NOT NULL, playtime_at_review INT64,
        steam_purchase BOOL NOT NULL, received_for_free BOOL NOT NULL,
        written_during_early_access BOOL NOT NULL, refunded BOOL NOT NULL,
        first_scraped_at TIMESTAMP NOT NULL, updated_at TIMESTAMP NOT NULL
    """
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{ds_id}.reviews` ({core_cols})
    PARTITION BY TIMESTAMP_TRUNC(timestamp_created, YEAR)
    CLUSTER BY appid, author_steamid, recommendationid
    """, location=location).result()
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{ds_id}.reviews_edits` ({core_cols})
    PARTITION BY TIMESTAMP_TRUNC(timestamp_updated, YEAR)
    CLUSTER BY appid, recommendationid, timestamp_updated
    """, location=location).result()
    if not skip_metrics:
        bq.query(f"""
        CREATE TABLE IF NOT EXISTS `{ds_id}.review_metrics` (
            recommendationid STRING NOT NULL, appid INT64 NOT NULL,
            timestamp_created TIMESTAMP NOT NULL, scraped_at TIMESTAMP NOT NULL,
            votes_up INT64 NOT NULL, votes_funny INT64 NOT NULL, weighted_vote_score FLOAT64,
            comment_count INT64 NOT NULL, primarily_steam_deck BOOL NOT NULL,
            author_num_reviews INT64, author_playtime_forever INT64,
            author_playtime_last_two_weeks INT64, author_last_played TIMESTAMP
        ) PARTITION BY TIMESTAMP_TRUNC(timestamp_created, YEAR) CLUSTER BY appid, recommendationid
        """, location=location).result()
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{ds_id}.review_sync_state` (
        appid INT64 NOT NULL, tier STRING NOT NULL, catalog_review_count INT64 NOT NULL,
        last_synced_catalog_review_count INT64, high_watermark_updated_unix INT64,
        backfill_cursor STRING, backfill_floor_updated_unix INT64, backfill_complete BOOL NOT NULL,
        total_pages_fetched INT64 NOT NULL, total_reviews_fetched INT64 NOT NULL,
        last_incremental_at TIMESTAMP, last_backfill_at TIMESTAMP, updated_at TIMESTAMP NOT NULL
    ) CLUSTER BY appid
    """, location=location).result()

    tables = [f"{ds_id}.reviews", f"{ds_id}.reviews_edits"]
    if not skip_metrics:
        tables.append(f"{ds_id}.review_metrics")
    check_no_partition_expiration(bq, tables)


def _row_to_state(r) -> dict:
    return {
        "appid": int(r["appid"]),
        "tier": str(r["tier"]),
        "catalog_review_count": int(r["catalog_review_count"]),
        "last_synced_catalog_review_count": int(r["last_synced_catalog_review_count"]) if r["last_synced_catalog_review_count"] is not None else None,
        "high_watermark_updated_unix": int(r["high_watermark_updated_unix"]) if r["high_watermark_updated_unix"] is not None else None,
        "backfill_cursor": str(r["backfill_cursor"]) if r["backfill_cursor"] else None,
        "backfill_floor_updated_unix": int(r["backfill_floor_updated_unix"]) if r["backfill_floor_updated_unix"] is not None else None,
        "backfill_complete": bool(r["backfill_complete"]),
        "total_pages_fetched": int(r["total_pages_fetched"] or 0),
        "total_reviews_fetched": int(r["total_reviews_fetched"] or 0),
        "last_incremental_at": r["last_incremental_at"],
        "last_backfill_at": r["last_backfill_at"],
    }


def _default_state(appid: int) -> dict:
    return {
        "appid": appid, "tier": "WARM", "catalog_review_count": 0,
        "last_synced_catalog_review_count": None, "high_watermark_updated_unix": None,
        "backfill_cursor": None, "backfill_floor_updated_unix": None, "backfill_complete": False,
        "total_pages_fetched": 0, "total_reviews_fetched": 0,
        "last_incremental_at": None, "last_backfill_at": None,
    }


def run_reviews_sync(
    *,
    mode: str = "backfill",
    max_calls: int | None = None,
    max_minutes: float | None = None,
    max_pages_per_app: int | None = None,
    target_pages_per_app: int | None = None,
    flush_size: int | None = None,
    app_limit: int = 5000,
    min_reviews: int = 1,
    max_reviews: int | None = None,
    order: str = "round_robin",
    explicit_appids: list[int] | None = None,
    skip_state_seed: bool = False,
    skip_metrics: bool = False,
    env_file: Path | str | None = None,
    clock_fn=time.monotonic,
) -> dict[str, int | bool]:
    project, dataset, staging, location = bq_env(env_file)
    interval = float(os.getenv("STEAM_REVIEWS_INTERVAL_SECONDS", "0.5"))
    effective_flush = flush_size if flush_size is not None else int(os.getenv("STEAM_REVIEWS_FLUSH_SIZE", "100000"))
    overlap_s = int(os.getenv("STEAM_REVIEWS_OVERLAP_SECONDS", "300"))
    max_seconds = max_minutes * 60.0 if max_minutes is not None else None

    ds_id = f"{project}.{dataset}"
    reviews_tbl = f"{ds_id}.reviews"
    edits_tbl = f"{ds_id}.reviews_edits"
    metrics_tbl = f"{ds_id}.review_metrics"
    state_tbl = f"{ds_id}.review_sync_state"
    state_stg = f"{project}.{staging}.review_sync_state_staging"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id, location)
    _ensure_tables(bq, ds_id, location, skip_metrics=skip_metrics)

    if not skip_state_seed and explicit_appids is None:
        bq.query(f"""
        MERGE `{state_tbl}` T
        USING (
            SELECT appid, IFNULL(review_count, 0) AS catalog_review_count,
                CASE
                    WHEN IFNULL(review_count, 0) >= 10000 OR (release_date IS NOT NULL AND release_date >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 90 DAY)) THEN 'HOT'
                    WHEN IFNULL(review_count, 0) >= 1000 THEN 'WARM'
                    ELSE 'COLD'
                END AS tier
            FROM `{ds_id}.app_details`
            WHERE IFNULL(review_count, 0) > 0 OR is_coming_soon = FALSE
        ) S ON T.appid = S.appid
        WHEN MATCHED AND (T.catalog_review_count IS DISTINCT FROM S.catalog_review_count OR T.tier IS DISTINCT FROM S.tier) THEN
            UPDATE SET catalog_review_count = S.catalog_review_count, tier = S.tier,
                backfill_complete = IF(T.catalog_review_count = 0 AND S.catalog_review_count > 0 AND T.high_watermark_updated_unix IS NULL, FALSE, T.backfill_complete),
                updated_at = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN
            INSERT (appid, tier, catalog_review_count, last_synced_catalog_review_count, high_watermark_updated_unix,
                    backfill_cursor, backfill_floor_updated_unix, backfill_complete, total_pages_fetched,
                    total_reviews_fetched, last_incremental_at, last_backfill_at, updated_at)
            VALUES (S.appid, S.tier, S.catalog_review_count, NULL, NULL, NULL, NULL, FALSE, 0, 0, NULL, NULL, CURRENT_TIMESTAMP())
        """, location=location).result()

    run_id = uuid.uuid4().hex
    started_at = datetime.now(timezone.utc)
    start_clock = clock_fn()
    last_progress = start_clock
    calls = apps_touched = apps_done = fetched = inserted = updated = metrics_ins = 0
    interrupted = False

    def _exhausted() -> bool:
        return (max_calls is not None and calls >= max_calls) or (max_seconds is not None and (clock_fn() - start_clock) >= max_seconds)

    def _maybe_progress(force: bool = False) -> None:
        nonlocal last_progress
        now_c = clock_fn()
        if not force and (now_c - last_progress) < 300.0:
            return
        last_progress = now_c
        elapsed = max(0.001, now_c - start_clock)
        logger.info("[PROGRESS] elapsed=%.1fm | calls=%d (%.2f/s) | apps=%d (done=%d) | fetched=%d | inserted=%d",
                    elapsed / 60.0, calls, calls / elapsed, apps_touched, apps_done, fetched, inserted)

    def _upsert_states(states: list[dict], now_ts: datetime) -> None:
        if not states:
            return
        load_parquet(bq, state_stg, states_to_table(states, now_ts), location=location)
        bq.query(f"""
        MERGE `{state_tbl}` T USING `{state_stg}` S ON T.appid = S.appid
        WHEN MATCHED THEN UPDATE SET
            tier = S.tier, catalog_review_count = S.catalog_review_count,
            last_synced_catalog_review_count = S.last_synced_catalog_review_count,
            high_watermark_updated_unix = S.high_watermark_updated_unix,
            backfill_cursor = S.backfill_cursor, backfill_floor_updated_unix = S.backfill_floor_updated_unix,
            backfill_complete = S.backfill_complete, total_pages_fetched = S.total_pages_fetched,
            total_reviews_fetched = S.total_reviews_fetched, last_incremental_at = S.last_incremental_at,
            last_backfill_at = S.last_backfill_at, updated_at = S.updated_at
        WHEN NOT MATCHED THEN INSERT (
            appid, tier, catalog_review_count, last_synced_catalog_review_count, high_watermark_updated_unix,
            backfill_cursor, backfill_floor_updated_unix, backfill_complete, total_pages_fetched,
            total_reviews_fetched, last_incremental_at, last_backfill_at, updated_at
        ) VALUES (
            S.appid, S.tier, S.catalog_review_count, S.last_synced_catalog_review_count, S.high_watermark_updated_unix,
            S.backfill_cursor, S.backfill_floor_updated_unix, S.backfill_complete, S.total_pages_fetched,
            S.total_reviews_fetched, S.last_incremental_at, S.last_backfill_at, S.updated_at
        )
        """, location=location).result()

    def _flush(new_revs: list[dict], edit_revs: list[dict], states: list[dict]) -> None:
        nonlocal inserted, updated, metrics_ins
        if not new_revs and not edit_revs and not states:
            return
        now_ts = datetime.now(timezone.utc)
        uniq_new = dedupe_reviews(new_revs)
        if uniq_new:
            before = int(bq.get_table(reviews_tbl).num_rows or 0)
            load_parquet(bq, reviews_tbl, reviews_to_core_table(uniq_new, now_ts), write_disposition="WRITE_APPEND", location=location)
            if not skip_metrics:
                load_parquet(bq, metrics_tbl, reviews_to_metrics_table(uniq_new, now_ts), write_disposition="WRITE_APPEND", location=location)
                metrics_ins += len(uniq_new)
            after = int(bq.get_table(reviews_tbl).num_rows or 0)
            if (after - before) != len(uniq_new):
                raise RuntimeError(f"reviews row delta mismatch: expected +{len(uniq_new)}, got +{after - before}")
            inserted += len(uniq_new)

        uniq_edits = dedupe_reviews(edit_revs)
        if uniq_edits:
            load_parquet(bq, edits_tbl, reviews_to_core_table(uniq_edits, now_ts), write_disposition="WRITE_APPEND", location=location)
            updated += len(uniq_edits)

        _upsert_states(states, now_ts)
        new_revs.clear()
        edit_revs.clear()
        states.clear()

    def _fetch_states_by_ids(appids: list[int]) -> list[dict]:
        uniq = list(dict.fromkeys(int(a) for a in appids))
        cfg = bigquery.QueryJobConfig(query_parameters=[bigquery.ArrayQueryParameter("appids", "INT64", uniq)])
        found = {int(r["appid"]): _row_to_state(r) for r in bq.query(f"SELECT * FROM `{state_tbl}` WHERE appid IN UNNEST(@appids)", job_config=cfg, location=location).result()}
        return [found.get(a) or _default_state(a) for a in uniq]

    try:
        with SteamHttpClient(None, min_interval_seconds=interval) as http:
            # Track A: Daily Incremental
            if mode in {"incremental", "both"} and not _exhausted():
                if explicit_appids is not None:
                    candidates = [s for s in _fetch_states_by_ids(explicit_appids) if s["high_watermark_updated_unix"] is not None]
                else:
                    cfg = bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter("limit", "INT64", app_limit)])
                    rows = bq.query(f"""
                    SELECT * FROM `{state_tbl}`
                    WHERE high_watermark_updated_unix IS NOT NULL AND (
                        (tier = 'HOT' AND (last_incremental_at IS NULL OR last_incremental_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 20 HOUR)))
                        OR (tier = 'WARM' AND (last_incremental_at IS NULL OR last_incremental_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 72 HOUR)))
                        OR (tier = 'COLD' AND catalog_review_count > IFNULL(last_synced_catalog_review_count, 0))
                    )
                    ORDER BY CASE tier WHEN 'HOT' THEN 1 WHEN 'WARM' THEN 2 ELSE 3 END, last_incremental_at ASC NULLS FIRST, catalog_review_count DESC
                    LIMIT @limit
                    """, job_config=cfg, location=location).result()
                    candidates = [_row_to_state(r) for r in rows]

                new_buf, edit_buf, dirty_states = [], [], []
                aborted = False
                try:
                    for st in candidates:
                        if _exhausted():
                            break
                        old_wm = st["high_watermark_updated_unix"]
                        cutoff = max(0, old_wm - overlap_s)
                        cursor, newest, pages, reached = "*", old_wm, 0, False
                        app_revs: list[dict] = []
                        while not _exhausted():
                            revs, next_cur, _ = fetch_review_page(http, st["appid"], cursor)
                            calls += 1
                            pages += 1
                            if not revs:
                                reached = True
                                break
                            if pages == 1:
                                newest = max(newest, max(r["timestamp_updated_unix"] for r in revs))
                            kept = [r for r in revs if r["timestamp_updated_unix"] >= cutoff]
                            app_revs.extend(kept)
                            fetched += len(kept)
                            _maybe_progress()
                            if min(r["timestamp_updated_unix"] for r in revs) < cutoff or next_cur is None:
                                reached = True
                                break
                            cursor = next_cur

                        if reached:
                            apps_touched += 1
                            for rec in app_revs:
                                (new_buf if rec["timestamp_created_unix"] > old_wm and rec["timestamp_updated_unix"] > old_wm else edit_buf).append(rec)
                            st["high_watermark_updated_unix"] = newest
                            st["last_synced_catalog_review_count"] = st["catalog_review_count"]
                            st["last_incremental_at"] = datetime.now(timezone.utc)
                            dirty_states.append(st)

                        if len(new_buf) + len(edit_buf) >= effective_flush or len(dirty_states) >= 1000:
                            _flush(new_buf, edit_buf, dirty_states)
                except KeyboardInterrupt:
                    interrupted = True
                    logger.warning("Interrupted during Track A; flushing buffered reviews...")
                except BaseException:
                    aborted = True
                    raise
                finally:
                    if not aborted:
                        _flush(new_buf, edit_buf, dirty_states)
                    _maybe_progress(force=True)

            # Track B: Resumable Historical Backfill
            if mode in {"backfill", "both"} and not interrupted and not _exhausted():
                bf_buf, bf_states = [], []
                aborted = False
                first_wave = True
                try:
                    while not _exhausted():
                        if explicit_appids is not None:
                            if not first_wave:
                                break
                            candidates = [
                                s for s in _fetch_states_by_ids(explicit_appids)
                                if not s["backfill_complete"] and (target_pages_per_app is None or s["total_pages_fetched"] < target_pages_per_app)
                            ]
                        else:
                            clauses = ["backfill_complete = FALSE", "catalog_review_count >= @min_reviews"]
                            params = [
                                bigquery.ScalarQueryParameter("min_reviews", "INT64", min_reviews),
                                bigquery.ScalarQueryParameter("limit", "INT64", app_limit),
                            ]
                            if max_reviews is not None:
                                clauses.append("catalog_review_count <= @max_reviews")
                                params.append(bigquery.ScalarQueryParameter("max_reviews", "INT64", max_reviews))
                            if target_pages_per_app is not None:
                                clauses.append("total_pages_fetched < @max_total_pages")
                                params.append(bigquery.ScalarQueryParameter("max_total_pages", "INT64", target_pages_per_app))
                            order_sql = {"smallest": "catalog_review_count ASC, appid ASC", "largest": "catalog_review_count DESC, appid ASC"}.get(
                                order, "total_pages_fetched ASC, catalog_review_count DESC, appid ASC"
                            )
                            rows = bq.query(
                                f"SELECT * FROM `{state_tbl}` WHERE {' AND '.join(clauses)} ORDER BY {order_sql} LIMIT @limit",
                                job_config=bigquery.QueryJobConfig(query_parameters=params),
                                location=location,
                            ).result()
                            candidates = [_row_to_state(r) for r in rows]
                        first_wave = False
                        if not candidates:
                            break

                        progressed = False
                        for st in candidates:
                            if _exhausted():
                                break
                            if target_pages_per_app is not None and st["total_pages_fetched"] >= target_pages_per_app:
                                continue
                            cursor = st["backfill_cursor"] or "*"
                            is_first = st["high_watermark_updated_unix"] is None and st["backfill_cursor"] is None
                            pages_run = app_revs_run = 0
                            touched = False

                            while not _exhausted():
                                if max_pages_per_app is not None and pages_run >= max_pages_per_app:
                                    break
                                if target_pages_per_app is not None and st["total_pages_fetched"] >= target_pages_per_app:
                                    break
                                revs, next_cur, total = fetch_review_page(http, st["appid"], cursor)
                                calls += 1
                                pages_run += 1
                                if not touched:
                                    touched = True
                                    apps_touched += 1
                                    bf_states.append(st)
                                progressed = True
                                now_ts = datetime.now(timezone.utc)
                                if revs:
                                    if is_first and pages_run == 1:
                                        st["high_watermark_updated_unix"] = max(r["timestamp_updated_unix"] for r in revs)
                                        st["last_incremental_at"] = now_ts
                                        st["last_synced_catalog_review_count"] = st["catalog_review_count"]
                                    st["backfill_floor_updated_unix"] = min(r["timestamp_updated_unix"] for r in revs)
                                    st["total_pages_fetched"] += 1
                                    st["total_reviews_fetched"] += len(revs)
                                    app_revs_run += len(revs)
                                    st["last_backfill_at"] = now_ts
                                    bf_buf.extend(revs)
                                    fetched += len(revs)
                                _maybe_progress()

                                reached_total = is_first and total and app_revs_run >= total
                                if not revs or next_cur is None or reached_total:
                                    st["backfill_complete"] = True
                                    st["backfill_cursor"] = None
                                    st["last_backfill_at"] = now_ts
                                    apps_done += 1
                                    break
                                st["backfill_cursor"] = next_cur
                                cursor = next_cur

                            if len(bf_buf) >= effective_flush or len(bf_states) >= 1000:
                                _flush(bf_buf, [], bf_states)

                        _flush(bf_buf, [], bf_states)
                        if not progressed or len(candidates) < app_limit:
                            break
                except KeyboardInterrupt:
                    interrupted = True
                    logger.warning("Interrupted during Track B; flushing buffered reviews...")
                except BaseException:
                    aborted = True
                    raise
                finally:
                    if not aborted:
                        _flush(bf_buf, [], bf_states)
                    _maybe_progress(force=True)

        record_run(
            bq, ds_id, run_id=run_id, pipeline_name="app_reviews", sync_mode=mode.upper(),
            started_at=started_at, status="INTERRUPTED" if interrupted else "SUCCESS",
            fetched=fetched, inserted=inserted, updated=updated,
            error_message="Interrupted by user (buffers flushed cleanly)" if interrupted else None,
            location=location,
        )
        logger.info("app_reviews %s run_id=%s calls=%d apps=%d done=%d fetched=%d inserted=%d edits=%d metrics=%d",
                    "INTERRUPTED" if interrupted else "SUCCESS", run_id, calls, apps_touched, apps_done, fetched, inserted, updated, metrics_ins)
        return {"calls": calls, "apps": apps_touched, "done": apps_done, "fetched": fetched, "inserted": inserted, "updated": updated, "interrupted": interrupted}
    except Exception as exc:
        logger.error("app_reviews FAILED run_id=%s: %s", run_id, redact_secrets(str(exc)))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="app_reviews", sync_mode=mode.upper(),
            started_at=started_at, fetched=fetched, inserted=inserted, updated=updated,
            error_message=str(exc), location=location,
        )
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Two-track Steam reviews sync into BigQuery.")
    parser.add_argument("--mode", choices=("backfill", "incremental", "both"), default="backfill")
    parser.add_argument("--max-calls", type=int, default=None)
    parser.add_argument("--max-minutes", type=float, default=None)
    parser.add_argument("--max-pages-per-app", type=int, default=None)
    parser.add_argument("--target-pages-per-app", type=int, default=None)
    parser.add_argument("--flush-size", type=int, default=None)
    parser.add_argument("--app-limit", type=int, default=5000)
    parser.add_argument("--min-reviews", type=int, default=1)
    parser.add_argument("--max-reviews", type=int, default=None)
    parser.add_argument("--order", choices=("round_robin", "largest", "smallest"), default="round_robin")
    parser.add_argument("--appids", type=str, default=None)
    parser.add_argument("--skip-state-seed", action="store_true")
    parser.add_argument("--skip-metrics", action="store_true")
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    explicit = [int(x.strip()) for x in args.appids.split(",") if x.strip()] if args.appids else None
    run_reviews_sync(
        mode=args.mode, max_calls=args.max_calls, max_minutes=args.max_minutes,
        max_pages_per_app=args.max_pages_per_app, target_pages_per_app=args.target_pages_per_app,
        flush_size=args.flush_size, app_limit=args.app_limit, min_reviews=args.min_reviews,
        max_reviews=args.max_reviews, order=args.order, explicit_appids=explicit,
        skip_state_seed=args.skip_state_seed, skip_metrics=args.skip_metrics, env_file=args.env_file,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
