"""Resumable Steam player summaries sync + player_sync_state seeding into BigQuery."""

from __future__ import annotations

import argparse
import hashlib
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
    NUM_STEAMID_BUCKETS,
    bq_env,
    bucket_filter,
    compute_steamid_bucket,
    ensure_datasets,
    ensure_pipeline_runs,
    ensure_player_sync_state,
    load_parquet,
    record_run,
    safe_record_failed_run,
    sanitize_utf8,
    unix_to_utc,
)
from .http_client import SteamHttpClient, redact_secrets

logger = logging.getLogger(__name__)

URL = "https://api.steampowered.com/ISteamUser/GetPlayerSummaries/v2/"
BATCH_SIZE = 100
VISIBILITY_PUBLIC = 3

_PLAYERS_SCHEMA = pa.schema([
    pa.field("steamid", pa.string(), nullable=False),
    pa.field("steamid_bucket", pa.int64(), nullable=False),
    pa.field("found_in_api", pa.bool_(), nullable=False),
    pa.field("community_visibility_state", pa.int64(), nullable=True),
    pa.field("is_profile_public", pa.bool_(), nullable=False),
    pa.field("profile_state", pa.int64(), nullable=True),
    pa.field("persona_name", pa.string(), nullable=True),
    pa.field("profile_url", pa.string(), nullable=True),
    pa.field("avatar_hash", pa.string(), nullable=True),
    pa.field("persona_state", pa.int64(), nullable=True),
    pa.field("comment_permission", pa.int64(), nullable=True),
    pa.field("real_name", pa.string(), nullable=True),
    pa.field("primary_clan_id", pa.string(), nullable=True),
    pa.field("time_created", pa.timestamp("us", tz="UTC"), nullable=True),
    pa.field("last_logoff", pa.timestamp("us", tz="UTC"), nullable=True),
    pa.field("loc_country_code", pa.string(), nullable=True),
    pa.field("loc_state_code", pa.string(), nullable=True),
    pa.field("loc_city_id", pa.int64(), nullable=True),
    pa.field("profile_hash", pa.string(), nullable=False),
    pa.field("synced_at", pa.timestamp("us", tz="UTC"), nullable=False),
])

_NON_PK_COLS = [f.name for f in _PLAYERS_SCHEMA if f.name not in {"steamid", "steamid_bucket", "synced_at"}]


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


def compute_profile_hash(row: dict) -> str:
    """Hash stable visibility & profile fields (excluding noisy online/logoff status)."""
    payload = {
        "found_in_api": row["found_in_api"],
        "community_visibility_state": row["community_visibility_state"],
        "is_profile_public": row["is_profile_public"],
        "persona_name": sanitize_utf8(row["persona_name"]),
        "comment_permission": row["comment_permission"],
        "primary_clan_id": sanitize_utf8(row["primary_clan_id"]),
        "loc_country_code": sanitize_utf8(row["loc_country_code"]),
        "loc_state_code": sanitize_utf8(row["loc_state_code"]),
        "loc_city_id": row["loc_city_id"],
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def parse_player_summary(raw: dict) -> dict:
    sid = str(raw["steamid"]).strip()
    vis = _int_or_none(raw.get("communityvisibilitystate")) or 0
    row = {
        "steamid": sid,
        "steamid_bucket": compute_steamid_bucket(sid),
        "found_in_api": True,
        "community_visibility_state": vis,
        "is_profile_public": (vis == VISIBILITY_PUBLIC),
        "profile_state": _int_or_none(raw.get("profilestate")),
        "persona_name": _str_or_none(raw.get("personaname")),
        "profile_url": _str_or_none(raw.get("profileurl")),
        "avatar_hash": _str_or_none(raw.get("avatarhash")),
        "persona_state": _int_or_none(raw.get("personastate")),
        "comment_permission": _int_or_none(raw.get("commentpermission")),
        "real_name": _str_or_none(raw.get("realname")),
        "primary_clan_id": _str_or_none(raw.get("primaryclanid")),
        "time_created_unix": _pos_int(raw.get("timecreated")),
        "last_logoff_unix": _pos_int(raw.get("lastlogoff")),
        "loc_country_code": _str_or_none(raw.get("loccountrycode")),
        "loc_state_code": _str_or_none(raw.get("locstatecode")),
        "loc_city_id": _int_or_none(raw.get("loccityid")),
    }
    row["profile_hash"] = compute_profile_hash(row)
    return row


def missing_player_row(steamid: str) -> dict:
    sid = str(steamid).strip()
    row = {
        "steamid": sid, "steamid_bucket": compute_steamid_bucket(sid), "found_in_api": False,
        "community_visibility_state": None, "is_profile_public": False, "profile_state": None,
        "persona_name": None, "profile_url": None, "avatar_hash": None, "persona_state": None,
        "comment_permission": None, "real_name": None, "primary_clan_id": None,
        "time_created_unix": None, "last_logoff_unix": None,
        "loc_country_code": None, "loc_state_code": None, "loc_city_id": None,
    }
    row["profile_hash"] = compute_profile_hash(row)
    return row


def players_to_arrow_table(rows: list[dict], synced_at: datetime) -> pa.Table:
    deduped = list({r["steamid"]: r for r in rows}.values())
    return pa.table(
        {
            "steamid": [r["steamid"] for r in deduped],
            "steamid_bucket": [r["steamid_bucket"] for r in deduped],
            "found_in_api": [r["found_in_api"] for r in deduped],
            "community_visibility_state": [r["community_visibility_state"] for r in deduped],
            "is_profile_public": [r["is_profile_public"] for r in deduped],
            "profile_state": [r["profile_state"] for r in deduped],
            "persona_name": [sanitize_utf8(r["persona_name"]) for r in deduped],
            "profile_url": [sanitize_utf8(r["profile_url"]) for r in deduped],
            "avatar_hash": [sanitize_utf8(r["avatar_hash"]) for r in deduped],
            "persona_state": [r["persona_state"] for r in deduped],
            "comment_permission": [r["comment_permission"] for r in deduped],
            "real_name": [sanitize_utf8(r["real_name"]) for r in deduped],
            "primary_clan_id": [sanitize_utf8(r["primary_clan_id"]) for r in deduped],
            "time_created": [unix_to_utc(r["time_created_unix"]) for r in deduped],
            "last_logoff": [unix_to_utc(r["last_logoff_unix"]) for r in deduped],
            "loc_country_code": [sanitize_utf8(r["loc_country_code"]) for r in deduped],
            "loc_state_code": [sanitize_utf8(r["loc_state_code"]) for r in deduped],
            "loc_city_id": [r["loc_city_id"] for r in deduped],
            "profile_hash": [r["profile_hash"] for r in deduped],
            "synced_at": [synced_at] * len(deduped),
        },
        schema=_PLAYERS_SCHEMA,
    )


def _ensure_tables(bq: bigquery.Client, ds_id: str, location: str) -> None:
    ensure_player_sync_state(bq, ds_id, location)
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{ds_id}.players` (
        steamid STRING NOT NULL, steamid_bucket INT64 NOT NULL, found_in_api BOOL NOT NULL,
        community_visibility_state INT64, is_profile_public BOOL NOT NULL, profile_state INT64,
        persona_name STRING, profile_url STRING, avatar_hash STRING, persona_state INT64,
        comment_permission INT64, real_name STRING, primary_clan_id STRING,
        time_created TIMESTAMP, last_logoff TIMESTAMP,
        loc_country_code STRING, loc_state_code STRING, loc_city_id INT64,
        profile_hash STRING NOT NULL, first_seen_at TIMESTAMP NOT NULL,
        last_synced_at TIMESTAMP NOT NULL, updated_at TIMESTAMP NOT NULL
    )
    PARTITION BY RANGE_BUCKET(steamid_bucket, GENERATE_ARRAY(0, {NUM_STEAMID_BUCKETS}, 1))
    CLUSTER BY steamid
    """, location=location).result()
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{ds_id}.players_history` (
        steamid STRING NOT NULL, snapshot_at TIMESTAMP NOT NULL, change_type STRING NOT NULL,
        found_in_api BOOL NOT NULL, prev_visibility_state INT64, community_visibility_state INT64,
        prev_is_profile_public BOOL, is_profile_public BOOL NOT NULL,
        persona_name STRING, loc_country_code STRING, profile_hash STRING NOT NULL
    ) PARTITION BY DATE(snapshot_at) CLUSTER BY steamid
    """, location=location).result()


def run_players_sync(
    *,
    seed_from_reviews: bool = False,
    seed_from_friends: bool = False,
    seed_only: bool = False,
    limit: int = 100_000,
    min_reviews: int = 0,
    active_days: int | None = None,
    source: str | None = None,
    bucket: int | None = None,
    group_by_bucket: bool = False,
    refresh_stale_days: int | None = None,
    flush_size: int = 10_000,
    interval: float = 0.5,
    max_calls: int | None = None,
    max_minutes: float | None = None,
    candidate_ids: list[str] | None = None,
    env_file: Path | str | None = None,
    clock_fn=time.monotonic,
) -> dict[str, int | bool]:
    project, dataset, staging, location = bq_env(env_file)
    api_key = os.getenv("STEAM_API_KEY", "").strip()
    ds_id = f"{project}.{dataset}"
    state_tbl = f"{ds_id}.player_sync_state"
    players_tbl = f"{ds_id}.players"
    history_tbl = f"{ds_id}.players_history"
    staging_tbl = f"{project}.{staging}.players_staging"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id, location)
    _ensure_tables(bq, ds_id, location)

    run_id = uuid.uuid4().hex[:12]
    started_at = datetime.now(timezone.utc)
    start_clock = clock_fn()
    max_seconds = max_minutes * 60.0 if max_minutes is not None else None
    sync_mode = "seed_only" if seed_only else ("refresh_stale" if refresh_stale_days is not None else "unsynced_players")

    seeded = 0
    if seed_from_reviews:
        job = bq.query(f"""
        MERGE `{state_tbl}` T
        USING (
            SELECT author_steamid AS steamid,
                COALESCE(MOD(ABS(SAFE_CAST(author_steamid AS INT64)), {NUM_STEAMID_BUCKETS}), 0) AS steamid_bucket,
                COUNT(*) AS review_count, MAX(timestamp_created) AS last_review_at
            FROM `{ds_id}.reviews` WHERE author_steamid IS NOT NULL AND author_steamid != '' GROUP BY author_steamid
        ) S ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid
        WHEN MATCHED AND (T.review_count != S.review_count OR T.last_review_at IS DISTINCT FROM S.last_review_at OR NOT ('review' IN UNNEST(T.sources))) THEN
            UPDATE SET review_count = S.review_count, last_review_at = S.last_review_at,
                sources = IF('review' IN UNNEST(T.sources), T.sources, ARRAY_CONCAT(T.sources, ['review'])), updated_at = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN
            INSERT (steamid, steamid_bucket, first_source, sources, review_count, last_review_at, first_seen_at, updated_at)
            VALUES (S.steamid, S.steamid_bucket, 'review', ['review'], S.review_count, S.last_review_at, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP())
        """, location=location)
        job.result()
        seeded += int(job.num_dml_affected_rows or 0)
    if seed_from_friends:
        job = bq.query(f"""
        MERGE `{state_tbl}` T
        USING (
            SELECT DISTINCT friend_steamid AS steamid,
                COALESCE(MOD(ABS(SAFE_CAST(friend_steamid AS INT64)), {NUM_STEAMID_BUCKETS}), 0) AS steamid_bucket
            FROM `{ds_id}.player_friends` WHERE friend_steamid IS NOT NULL AND friend_steamid != ''
        ) S ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid
        WHEN MATCHED AND NOT ('friend' IN UNNEST(T.sources)) THEN
            UPDATE SET sources = ARRAY_CONCAT(T.sources, ['friend']), updated_at = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN
            INSERT (steamid, steamid_bucket, first_source, sources, review_count, first_seen_at, updated_at)
            VALUES (S.steamid, S.steamid_bucket, 'friend', ['friend'], 0, CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP())
        """, location=location)
        job.result()
        seeded += int(job.num_dml_affected_rows or 0)
    if seed_from_reviews or seed_from_friends:
        bq.query(f"""
        MERGE `{state_tbl}` T USING `{players_tbl}` S ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid
        WHEN MATCHED AND (T.summary_synced_at IS NULL OR T.summary_synced_at < S.last_synced_at) THEN
            UPDATE SET found_in_api = S.found_in_api, is_profile_public = S.is_profile_public,
                summary_synced_at = S.last_synced_at, updated_at = CURRENT_TIMESTAMP()
        """, location=location).result()

    if seed_only:
        record_run(bq, ds_id, run_id=run_id, pipeline_name="player_summaries", sync_mode=sync_mode,
                   started_at=started_at, status="SUCCESS", fetched=seeded, inserted=seeded, location=location)
        return {"seeded": seeded, "processed": 0, "merged": 0, "history": 0, "interrupted": False}

    effective_limit = min(limit, max_calls * BATCH_SIZE) if max_calls is not None else limit
    wave_size = max(flush_size, 100_000)
    calls = processed = public = private = missing = merged = history = 0
    interrupted = flush_failed = False
    buf: list[dict] = []

    def _exhausted() -> bool:
        return (
            processed >= effective_limit
            or (max_calls is not None and calls >= max_calls)
            or (max_seconds is not None and (clock_fn() - start_clock) >= max_seconds)
        )

    def _flush() -> None:
        nonlocal merged, history, flush_failed
        if not buf:
            return
        try:
            synced_at = datetime.now(timezone.utc)
            buckets = sorted({r["steamid_bucket"] for r in buf})
            bf = bucket_filter("T", buckets)
            load_parquet(bq, staging_tbl, players_to_arrow_table(buf, synced_at), location=location)

            h_job = bq.query(f"""
            INSERT INTO `{history_tbl}` (
                steamid, snapshot_at, change_type, found_in_api, prev_visibility_state,
                community_visibility_state, prev_is_profile_public, is_profile_public,
                persona_name, loc_country_code, profile_hash
            )
            SELECT S.steamid, S.synced_at,
                CASE
                    WHEN T.steamid IS NULL THEN 'initial'
                    WHEN T.is_profile_public = TRUE AND S.is_profile_public = FALSE THEN 'public_to_private'
                    WHEN T.is_profile_public = FALSE AND S.is_profile_public = TRUE THEN 'private_to_public'
                    ELSE 'profile_changed'
                END,
                S.found_in_api, T.community_visibility_state, S.community_visibility_state,
                T.is_profile_public, S.is_profile_public, S.persona_name, S.loc_country_code, S.profile_hash
            FROM `{staging_tbl}` S
            LEFT JOIN `{players_tbl}` T ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid{bf}
            WHERE T.steamid IS NULL OR T.profile_hash IS DISTINCT FROM S.profile_hash
            """, location=location)
            h_job.result()
            history += int(h_job.num_dml_affected_rows or 0)

            upd = ", ".join([f"{c} = S.{c}" for c in _NON_PK_COLS] + ["last_synced_at = S.synced_at", "updated_at = S.synced_at"])
            ins_c = ", ".join(["steamid", "steamid_bucket", *_NON_PK_COLS, "first_seen_at", "last_synced_at", "updated_at"])
            ins_v = ", ".join(["S.steamid", "S.steamid_bucket", *[f"S.{c}" for c in _NON_PK_COLS], "S.synced_at", "S.synced_at", "S.synced_at"])
            m_job = bq.query(f"""
            MERGE `{players_tbl}` T USING `{staging_tbl}` S
            ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid{bf}
            WHEN MATCHED THEN UPDATE SET {upd}
            WHEN NOT MATCHED THEN INSERT ({ins_c}) VALUES ({ins_v})
            """, location=location)
            m_job.result()
            merged += int(m_job.num_dml_affected_rows or 0)

            bq.query(f"""
            MERGE `{state_tbl}` T USING `{staging_tbl}` S
            ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid{bf}
            WHEN MATCHED THEN UPDATE SET found_in_api = S.found_in_api, is_profile_public = S.is_profile_public,
                summary_synced_at = S.synced_at, updated_at = S.synced_at
            WHEN NOT MATCHED THEN INSERT (steamid, steamid_bucket, first_source, sources, review_count, found_in_api, is_profile_public, summary_synced_at, first_seen_at, updated_at)
                VALUES (S.steamid, S.steamid_bucket, 'direct', ['direct'], 0, S.found_in_api, S.is_profile_public, S.synced_at, S.synced_at, S.synced_at)
            """, location=location).result()
            logger.info("Flushed %d players across %d bucket(s) (total=%d pub=%d priv=%d miss=%d)", len(buf), len(buckets), processed, public, private, missing)
            buf.clear()
        except BaseException:
            flush_failed = True
            raise

    try:
        with SteamHttpClient(api_key, min_interval_seconds=interval, max_retries=7, base_backoff_seconds=3.0) as http:
            while not _exhausted():
                rem = effective_limit - processed
                if max_calls is not None:
                    rem = min(rem, (max_calls - calls) * BATCH_SIZE)
                w_limit = min(wave_size, rem)
                if w_limit <= 0:
                    break

                if candidate_ids is not None:
                    steamids = list(dict.fromkeys(str(s).strip() for s in candidate_ids if str(s).strip()))[:effective_limit]
                else:
                    params = [bigquery.ScalarQueryParameter("limit", "INT64", w_limit)]
                    if refresh_stale_days is not None:
                        clauses = ["summary_synced_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @stale_days DAY)"]
                        params.append(bigquery.ScalarQueryParameter("stale_days", "INT64", refresh_stale_days))
                        order_sql = "steamid_bucket ASC, summary_synced_at ASC"
                    else:
                        clauses = ["summary_synced_at IS NULL"]
                        if min_reviews > 0:
                            clauses.append("review_count >= @min_reviews")
                            params.append(bigquery.ScalarQueryParameter("min_reviews", "INT64", min_reviews))
                        if active_days is not None:
                            clauses.append("last_review_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @active_days DAY)")
                            params.append(bigquery.ScalarQueryParameter("active_days", "INT64", active_days))
                        if source:
                            clauses.append("@source IN UNNEST(sources)")
                            params.append(bigquery.ScalarQueryParameter("source", "STRING", source))
                        order_sql = "steamid_bucket ASC, last_review_at DESC NULLS LAST, steamid ASC" if group_by_bucket else "last_review_at DESC NULLS LAST, review_count DESC, steamid ASC"
                    if bucket is not None:
                        clauses.append("steamid_bucket = @bucket")
                        params.append(bigquery.ScalarQueryParameter("bucket", "INT64", bucket))
                    rows = bq.query(
                        f"SELECT steamid FROM `{state_tbl}` WHERE {' AND '.join(clauses)} ORDER BY {order_sql} LIMIT @limit",
                        job_config=bigquery.QueryJobConfig(query_parameters=params),
                        location=location,
                    ).result()
                    steamids = [str(r["steamid"]) for r in rows]

                if not steamids:
                    break

                for start in range(0, len(steamids), BATCH_SIZE):
                    if _exhausted():
                        break
                    chunk = steamids[start : start + BATCH_SIZE]
                    resp = http.get_json(URL, params={"steamids": ",".join(chunk)}, include_key=True).get("response") or {}
                    calls += 1
                    returned = {r["steamid"]: r for r in (parse_player_summary(p) for p in (resp.get("players") or []))}
                    for sid in chunk:
                        row = returned.get(sid)
                        if row is None:
                            buf.append(missing_player_row(sid))
                            missing += 1
                        else:
                            buf.append(row)
                            public += int(row["is_profile_public"])
                            private += int(not row["is_profile_public"])
                        processed += 1
                    if len(buf) >= flush_size:
                        _flush()

                _flush()
                if candidate_ids is not None or len(steamids) < w_limit:
                    break
    except KeyboardInterrupt:
        interrupted = True
        logger.warning("Interrupted (Ctrl+C); flushing %d buffered players...", len(buf))
    except Exception as exc:
        if buf and not flush_failed:
            try:
                _flush()
            except Exception as f_exc:
                logger.error("Failed to flush players after error: %s", redact_secrets(str(f_exc), api_key))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="player_summaries", sync_mode=sync_mode,
            started_at=started_at, fetched=processed, inserted=history, updated=merged,
            error_message=str(exc), secret=api_key, location=location,
        )
        raise
    finally:
        if buf and not flush_failed:
            _flush()

    record_run(
        bq, ds_id, run_id=run_id, pipeline_name="player_summaries", sync_mode=sync_mode,
        started_at=started_at, status="INTERRUPTED" if interrupted else "SUCCESS",
        fetched=processed, inserted=history, updated=merged, location=location,
    )
    logger.info("player_summaries %s: calls=%d processed=%d (pub=%d priv=%d miss=%d) merged=%d history=%d",
                "INTERRUPTED" if interrupted else "SUCCESS", calls, processed, public, private, missing, merged, history)
    return {"seeded": seeded, "calls": calls, "processed": processed, "merged": merged, "history": history, "interrupted": interrupted}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Seed player_sync_state and sync Steam player summaries.")
    parser.add_argument("--seed-from-reviews", action="store_true")
    parser.add_argument("--seed-from-friends", action="store_true")
    parser.add_argument("--seed-only", action="store_true")
    parser.add_argument("--limit", type=int, default=100_000)
    parser.add_argument("--min-reviews", type=int, default=0)
    parser.add_argument("--active-days", type=int, default=None)
    parser.add_argument("--source", type=str, default=None)
    parser.add_argument("--bucket", type=int, default=None)
    parser.add_argument("--group-by-bucket", action="store_true")
    parser.add_argument("--refresh-stale-days", type=int, default=None)
    parser.add_argument("--max-calls", type=int, default=None)
    parser.add_argument("--max-minutes", type=float, default=None)
    parser.add_argument("--flush-size", type=int, default=10_000)
    parser.add_argument("--interval", type=float, default=0.5)
    parser.add_argument("--steamids", type=str, default=None)
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    ids = [s.strip() for s in args.steamids.split(",") if s.strip()] if args.steamids else None
    res = run_players_sync(
        seed_from_reviews=args.seed_from_reviews, seed_from_friends=args.seed_from_friends,
        seed_only=args.seed_only, limit=args.limit, min_reviews=args.min_reviews,
        active_days=args.active_days, source=args.source, bucket=args.bucket,
        group_by_bucket=args.group_by_bucket, refresh_stale_days=args.refresh_stale_days,
        flush_size=args.flush_size, interval=args.interval, max_calls=args.max_calls,
        max_minutes=args.max_minutes, candidate_ids=ids, env_file=args.env_file,
    )
    return 130 if res["interrupted"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
