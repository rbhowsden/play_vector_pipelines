"""Two-track resumable Steam reviews sync (incremental + historical backfill) into BigQuery."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
import uuid
from datetime import date, datetime, timezone
from pathlib import Path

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
    sanitize_utf8,
)
from .http_client import SteamApiError, SteamHttpClient, redact_secrets

logger = logging.getLogger(__name__)

URL = "https://api.steampowered.com/IUserReviewsService/GetAppReviews/v1/"
FILTER_UPDATED = 2
PURCHASE_TYPE_ALL = 1
MIN_STEAM_TS = 1_063_324_800  # Sept 2003 (Steam launch); clamp corrupt/zero timestamps

REVIEWS_CORE_BQ_SCHEMA = [
    bigquery.SchemaField("month", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("recommendationid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("author_steamid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("language", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("review", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("voted_up", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("timestamp_created", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("timestamp_updated", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("playtime_at_review", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("steam_purchase", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("received_for_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("written_during_early_access", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("refunded", "BOOL", mode="REQUIRED"),
]

REVIEW_METRICS_BQ_SCHEMA = [
    bigquery.SchemaField("recommendationid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("timestamp_created", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("scraped_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("votes_up", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("votes_funny", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("weighted_vote_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("comment_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("primarily_steam_deck", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("author_num_reviews", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("author_playtime_forever", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("author_playtime_last_two_weeks", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("author_last_played", "TIMESTAMP", mode="NULLABLE"),
]

REVIEW_STATE_BQ_SCHEMA = [
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("tier", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("catalog_review_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("last_synced_catalog_review_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("high_watermark_updated_unix", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("backfill_cursor", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("backfill_floor_updated_unix", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("backfill_complete", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("total_pages_fetched", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("total_reviews_fetched", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("last_incremental_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("last_backfill_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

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


def stamp_review_rows(records: list[dict], scraped_at: datetime) -> list[dict]:
    """Attach UTC timestamps and explicit month partition key for core and metrics schemas."""
    rows = []
    for r in records:
        ts_updated = _safe_ts(r["timestamp_updated_unix"], scraped_at)
        rows.append(
            {
                **r,
                "month": date(ts_updated.year, ts_updated.month, 1),
                "timestamp_created": _safe_ts(r["timestamp_created_unix"], scraped_at),
                "timestamp_updated": ts_updated,
                "author_last_played": (
                    datetime.fromtimestamp(r["author_last_played_unix"], tz=timezone.utc)
                    if r["author_last_played_unix"] and r["author_last_played_unix"] >= MIN_STEAM_TS
                    else None
                ),
                "scraped_at": scraped_at,
            }
        )
    return rows


def _ensure_tables(
    bq: bigquery.Client,
    ds_id: str,
    staging_id: str,
    *,
    skip_metrics: bool,
    staging_backfill: bool,
) -> None:
    partitioned_tables: list[str] = []
    if staging_backfill:
        # TEMPORARY: unpartitioned WRITE_APPEND landing table for DLC backfill before MONTH rebuild.
        ensure_table(bq, f"{staging_id}.reviews_backfill_staging", REVIEWS_CORE_BQ_SCHEMA)
    else:
        ensure_table(
            bq,
            f"{ds_id}.reviews",
            REVIEWS_CORE_BQ_SCHEMA,
            time_partitioning=bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.MONTH, field="month"),
            clustering_fields=["appid", "language"],
        )
        partitioned_tables.append(f"{ds_id}.reviews")
    if not skip_metrics:
        ensure_table(
            bq,
            f"{ds_id}.review_metrics",
            REVIEW_METRICS_BQ_SCHEMA,
            time_partitioning=bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.YEAR, field="timestamp_created"),
            clustering_fields=["appid", "recommendationid"],
        )
        partitioned_tables.append(f"{ds_id}.review_metrics")
    ensure_table(bq, f"{ds_id}.review_sync_state", REVIEW_STATE_BQ_SCHEMA, clustering_fields=["appid"])

    if partitioned_tables:
        check_no_partition_expiration(bq, partitioned_tables)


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
    staging_backfill: bool = False,  # TEMPORARY: remove after DLC backfill + reviews rebuild
    env_file: Path | str | None = None,
    clock_fn=time.monotonic,
) -> dict[str, int | bool]:
    project, dataset, staging, location = bq_env(env_file)
    interval = float(os.getenv("STEAM_REVIEWS_INTERVAL_SECONDS", "0.5"))
    effective_flush = flush_size if flush_size is not None else int(os.getenv("STEAM_REVIEWS_FLUSH_SIZE", "100000"))
    overlap_s = int(os.getenv("STEAM_REVIEWS_OVERLAP_SECONDS", "300"))
    max_seconds = max_minutes * 60.0 if max_minutes is not None else None

    ds_id = f"{project}.{dataset}"
    staging_id = f"{project}.{staging}"
    reviews_tbl = f"{ds_id}.reviews"
    target_tbl = f"{staging_id}.reviews_backfill_staging" if staging_backfill else reviews_tbl
    metrics_tbl = f"{ds_id}.review_metrics"
    state_tbl = f"{ds_id}.review_sync_state"
    state_stg = f"{staging_id}.review_sync_state_staging"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id)
    _ensure_tables(bq, ds_id, staging_id, skip_metrics=skip_metrics, staging_backfill=staging_backfill)

    if not skip_state_seed and explicit_appids is None:
        bq.query(
            load_sql(
                "reviews_seed_state.sql",
                state_tbl=state_tbl,
                reviews_tbl=reviews_tbl,
                details_tbl=f"{ds_id}.app_details",
                ratings_tbl=f"{ds_id}.app_ratings",
            ),
            location=location,
        ).result()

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
        deduped = [{**s, "updated_at": now_ts} for s in {s["appid"]: s for s in states}.values()]
        load_rows_parquet(bq, state_stg, deduped, REVIEW_STATE_BQ_SCHEMA, location=location)
        bq.query(
            load_sql("reviews_state_merge.sql", state_tbl=state_tbl, staging_tbl=state_stg),
            location=location,
        ).result()

    def _flush(new_revs: list[dict], edit_revs: list[dict], states: list[dict]) -> None:
        nonlocal inserted, updated, metrics_ins
        if not new_revs and not edit_revs and not states:
            return
        now_ts = datetime.now(timezone.utc)
        uniq_new = dedupe_reviews(new_revs)
        uniq_edits = dedupe_reviews(edit_revs)
        uniq_all = dedupe_reviews([*uniq_new, *uniq_edits])
        if uniq_all:
            stamped = stamp_review_rows(uniq_all, now_ts)
            before = int(bq.get_table(target_tbl).num_rows or 0)
            load_rows_parquet(bq, target_tbl, stamped, REVIEWS_CORE_BQ_SCHEMA, write_disposition="WRITE_APPEND", location=location)
            after = int(bq.get_table(target_tbl).num_rows or 0)
            if (after - before) != len(uniq_all):
                raise RuntimeError(f"{target_tbl} row delta mismatch: expected +{len(uniq_all)}, got +{after - before}")
            if not skip_metrics and uniq_new:
                stamped_new = stamped if not uniq_edits else stamp_review_rows(uniq_new, now_ts)
                load_rows_parquet(bq, metrics_tbl, stamped_new, REVIEW_METRICS_BQ_SCHEMA, write_disposition="WRITE_APPEND", location=location)
                metrics_ins += len(uniq_new)
            inserted += len(uniq_new)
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
                    rows = bq.query(
                        load_sql("reviews_incremental_candidates.sql", state_tbl=state_tbl),
                        job_config=cfg,
                        location=location,
                    ).result()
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
                                load_sql(
                                    "reviews_backfill_candidates.sql",
                                    state_tbl=state_tbl,
                                    where_clause=" AND ".join(clauses),
                                    order_sql=order_sql,
                                ),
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
    # TEMPORARY: remove after DLC backfill + reviews rebuild
    parser.add_argument("--staging-backfill", action="store_true", help="TEMPORARY: WRITE_APPEND all reviews to steam_staging.reviews_backfill_staging.")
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
        skip_state_seed=args.skip_state_seed, skip_metrics=args.skip_metrics,
        staging_backfill=args.staging_backfill, env_file=args.env_file,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
