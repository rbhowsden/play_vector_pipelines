"""Resumable Steam player friends-list sync with 429 scope probe & cooldown recovery."""

from __future__ import annotations

import argparse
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
    unix_to_utc,
)
from .http_client import SteamApiError, SteamHttpClient, redact_secrets

logger = logging.getLogger(__name__)

FRIENDS_URL = "https://api.steampowered.com/ISteamUser/GetFriendList/v1/"
SUMMARIES_URL = "https://api.steampowered.com/ISteamUser/GetPlayerSummaries/v2/"
OWNED_GAMES_URL = "https://api.steampowered.com/IPlayerService/GetOwnedGames/v1/"

_EDGES_SCHEMA = pa.schema([
    pa.field("steamid", pa.string(), nullable=False),
    pa.field("steamid_bucket", pa.int64(), nullable=False),
    pa.field("friend_steamid", pa.string(), nullable=False),
    pa.field("relationship", pa.string(), nullable=False),
    pa.field("friend_since", pa.timestamp("us", tz="UTC"), nullable=True),
    pa.field("synced_at", pa.timestamp("us", tz="UTC"), nullable=False),
])

_STATE_SCHEMA = pa.schema([
    pa.field("steamid", pa.string(), nullable=False),
    pa.field("steamid_bucket", pa.int64(), nullable=False),
    pa.field("friends_public", pa.bool_(), nullable=False),
    pa.field("synced_at", pa.timestamp("us", tz="UTC"), nullable=False),
])


def fetch_friend_list(http: SteamHttpClient, steamid: str) -> tuple[bool, list[dict]]:
    """Fetch a user's friend list. Steam returns HTTP 401 when the friends list is private."""
    sid = str(steamid).strip()
    try:
        payload = http.get_json(FRIENDS_URL, params={"steamid": sid, "relationship": "friend"}, include_key=True)
    except SteamApiError as exc:
        if exc.status_code == 401:
            return False, []
        raise
    friendslist = payload.get("friendslist")
    if not isinstance(friendslist, dict):
        return False, []
    edges = [
        {
            "steamid": sid,
            "friend_steamid": str(f["steamid"]).strip(),
            "relationship": str(f.get("relationship") or "friend").strip(),
            "friend_since_unix": int(f["friend_since"]) if f.get("friend_since") and int(f["friend_since"]) > 0 else None,
        }
        for f in (friendslist.get("friends") or [])
    ]
    return True, edges


def friends_to_arrow_table(edges: list[dict], synced_at: datetime) -> pa.Table:
    deduped = list({(e["steamid"], e["friend_steamid"]): e for e in edges}.values())
    return pa.table(
        {
            "steamid": [e["steamid"] for e in deduped],
            "steamid_bucket": [compute_steamid_bucket(e["steamid"]) for e in deduped],
            "friend_steamid": [e["friend_steamid"] for e in deduped],
            "relationship": [e["relationship"] for e in deduped],
            "friend_since": [unix_to_utc(e["friend_since_unix"]) for e in deduped],
            "synced_at": [synced_at] * len(deduped),
        },
        schema=_EDGES_SCHEMA,
    )


def friend_states_to_arrow_table(results: list[tuple[str, bool]], synced_at: datetime) -> pa.Table:
    deduped = list({sid: pub for sid, pub in results}.items())
    return pa.table(
        {
            "steamid": [sid for sid, _ in deduped],
            "steamid_bucket": [compute_steamid_bucket(sid) for sid, _ in deduped],
            "friends_public": [pub for _, pub in deduped],
            "synced_at": [synced_at] * len(deduped),
        },
        schema=_STATE_SCHEMA,
    )


def run_friends_sync(
    *,
    limit: int = 50_000,
    bucket: int | None = None,
    bucket_min: int | None = None,
    bucket_max: int | None = None,
    active_days: int | None = None,
    only_public_profiles: bool = True,
    flush_players: int = 500,
    flush_edges: int = 100_000,
    max_calls: int | None = None,
    max_minutes: float | None = None,
    interval: float = 1.0,
    adaptive_pacing: bool = False,
    max_retries: int = 2,
    cooldown_seconds: float = 300.0,
    max_cooldown_probes: int = 12,
    probe_owned_games: bool = False,
    candidate_ids: list[str] | None = None,
    env_file: Path | str | None = None,
    clock_fn=time.monotonic,
    sleep_fn=time.sleep,
) -> dict[str, int | bool | None]:
    project, dataset, staging, location = bq_env(env_file)
    api_key = os.environ["STEAM_API_KEY"].strip()
    ds_id = f"{project}.{dataset}"
    state_tbl = f"{ds_id}.player_sync_state"
    friends_tbl = f"{ds_id}.player_friends"
    edges_stg = f"{project}.{staging}.player_friends_staging"
    state_stg = f"{project}.{staging}.player_friends_state_staging"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id, location)
    ensure_player_sync_state(bq, ds_id, location)
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{friends_tbl}` (
        steamid STRING NOT NULL, steamid_bucket INT64 NOT NULL,
        friend_steamid STRING NOT NULL, relationship STRING NOT NULL,
        friend_since TIMESTAMP, first_seen_at TIMESTAMP NOT NULL, last_synced_at TIMESTAMP NOT NULL
    )
    PARTITION BY RANGE_BUCKET(steamid_bucket, GENERATE_ARRAY(0, {NUM_STEAMID_BUCKETS}, 1))
    CLUSTER BY steamid, friend_steamid
    """, location=location).result()

    run_id = uuid.uuid4().hex[:12]
    started_at = datetime.now(timezone.utc)
    start_clock = clock_fn()
    max_seconds = max_minutes * 60.0 if max_minutes is not None else None
    sync_mode = f"bucket_{bucket}" if bucket is not None else "unsynced_friends"
    effective_limit = min(limit, max_calls) if max_calls is not None else limit
    wave_size = max(flush_players, 5_000)

    calls = processed = public = private = edges_merged = state_updated = rate_hits = 0
    summaries_probe: int | None = None
    interrupted = flush_failed = stop_after_probe = False
    buf_states: list[tuple[str, bool]] = []
    buf_edges: list[dict] = []

    def _exhausted() -> bool:
        return (
            processed >= effective_limit
            or (max_calls is not None and calls >= max_calls)
            or (max_seconds is not None and (clock_fn() - start_clock) >= max_seconds)
        )

    def _flush() -> None:
        nonlocal edges_merged, state_updated, flush_failed
        if not buf_states:
            return
        try:
            now_ts = datetime.now(timezone.utc)
            if buf_edges:
                edge_buckets = sorted({compute_steamid_bucket(e["steamid"]) for e in buf_edges})
                load_parquet(bq, edges_stg, friends_to_arrow_table(buf_edges, now_ts), location=location)
                e_job = bq.query(f"""
                MERGE `{friends_tbl}` T USING `{edges_stg}` S
                ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid
                   AND T.friend_steamid = S.friend_steamid{bucket_filter("T", edge_buckets)}
                WHEN MATCHED THEN UPDATE SET relationship = S.relationship,
                    friend_since = COALESCE(S.friend_since, T.friend_since), last_synced_at = S.synced_at
                WHEN NOT MATCHED THEN INSERT (steamid, steamid_bucket, friend_steamid, relationship, friend_since, first_seen_at, last_synced_at)
                    VALUES (S.steamid, S.steamid_bucket, S.friend_steamid, S.relationship, S.friend_since, S.synced_at, S.synced_at)
                """, location=location)
                e_job.result()
                edges_merged += int(e_job.num_dml_affected_rows or 0)

            st_buckets = sorted({compute_steamid_bucket(sid) for sid, _ in buf_states})
            load_parquet(bq, state_stg, friend_states_to_arrow_table(buf_states, now_ts), location=location)
            s_job = bq.query(f"""
            MERGE `{state_tbl}` T USING `{state_stg}` S
            ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid{bucket_filter("T", st_buckets)}
            WHEN MATCHED THEN UPDATE SET friends_public = S.friends_public,
                friends_synced_at = S.synced_at, updated_at = S.synced_at
            """, location=location)
            s_job.result()
            state_updated += int(s_job.num_dml_affected_rows or 0)
            logger.info("Flushed %d players (%d edges) across %d bucket(s)", len(buf_states), len(buf_edges), len(st_buckets))
            buf_states.clear()
            buf_edges.clear()
        except BaseException:
            flush_failed = True
            raise

    try:
        with SteamHttpClient(api_key, min_interval_seconds=interval, adaptive_pacing=adaptive_pacing, max_retries=max_retries, base_backoff_seconds=3.0) as http:
            while not _exhausted() and not stop_after_probe:
                w_limit = min(wave_size, effective_limit - processed)
                if w_limit <= 0:
                    break
                if candidate_ids is not None:
                    steamids = list(dict.fromkeys(str(s).strip() for s in candidate_ids if str(s).strip()))[:effective_limit]
                else:
                    clauses = ["friends_synced_at IS NULL"]
                    params = [bigquery.ScalarQueryParameter("limit", "INT64", w_limit)]
                    if only_public_profiles:
                        clauses.append("is_profile_public = TRUE")
                    if bucket is not None:
                        clauses.append("steamid_bucket = @bucket")
                        params.append(bigquery.ScalarQueryParameter("bucket", "INT64", bucket))
                    else:
                        if bucket_min is not None:
                            clauses.append("steamid_bucket >= @bucket_min")
                            params.append(bigquery.ScalarQueryParameter("bucket_min", "INT64", bucket_min))
                        if bucket_max is not None:
                            clauses.append("steamid_bucket <= @bucket_max")
                            params.append(bigquery.ScalarQueryParameter("bucket_max", "INT64", bucket_max))
                    if active_days is not None:
                        clauses.append("last_review_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @active_days DAY)")
                        params.append(bigquery.ScalarQueryParameter("active_days", "INT64", active_days))
                    rows = bq.query(
                        f"SELECT steamid FROM `{state_tbl}` WHERE {' AND '.join(clauses)} ORDER BY steamid_bucket ASC, last_review_at DESC NULLS LAST, steamid ASC LIMIT @limit",
                        job_config=bigquery.QueryJobConfig(query_parameters=params),
                        location=location,
                    ).result()
                    steamids = [str(r["steamid"]) for r in rows]

                if not steamids:
                    break

                for sid in steamids:
                    if _exhausted() or stop_after_probe:
                        break
                    lockout_start = None
                    probes = 0
                    fetched_res = None
                    while True:
                        try:
                            fetched_res = fetch_friend_list(http, sid)
                            break
                        except SteamApiError as exc:
                            if exc.status_code != 429:
                                raise
                            rate_hits += 1
                            if lockout_start is None:
                                lockout_start = clock_fn()
                                # Probe GetPlayerSummaries BEFORE flushing to check shared vs separate bucket.
                                try:
                                    http.get_json(SUMMARIES_URL, params={"steamids": sid}, include_key=True)
                                    summaries_probe = 200
                                except SteamApiError as p_exc:
                                    summaries_probe = p_exc.status_code
                                if probe_owned_games:
                                    try:
                                        http.get_json(OWNED_GAMES_URL, params={"steamid": sid, "format": "json"}, include_key=True)
                                    except SteamApiError:
                                        pass
                                logger.warning("[RATE_LIMIT] GetFriendList 429 at calls=%d (summaries_probe=%s); flushing %d players.", calls, summaries_probe, len(buf_states))
                                _flush()
                            if cooldown_seconds <= 0 or max_cooldown_probes <= 0:
                                stop_after_probe = True
                                break
                            probes += 1
                            if probes > max_cooldown_probes or _exhausted():
                                raise
                            sleep_fn(cooldown_seconds)

                    if fetched_res is None:
                        break
                    is_pub, edges = fetched_res
                    calls += 1
                    processed += 1
                    public += int(is_pub)
                    private += int(not is_pub)
                    buf_states.append((sid, is_pub))
                    if is_pub:
                        buf_edges.extend(edges)
                    if len(buf_states) >= flush_players or len(buf_edges) >= flush_edges:
                        _flush()

                _flush()
                if candidate_ids is not None or len(steamids) < w_limit:
                    break
    except KeyboardInterrupt:
        interrupted = True
        logger.warning("Interrupted (Ctrl+C); flushing %d buffered players...", len(buf_states))
    except Exception as exc:
        if buf_states and not flush_failed:
            try:
                _flush()
            except Exception as f_exc:
                logger.error("Failed to flush friends after error: %s", redact_secrets(str(f_exc), api_key))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="player_friends", sync_mode=sync_mode,
            started_at=started_at, fetched=processed, inserted=edges_merged, updated=state_updated,
            error_message=str(exc), secret=api_key, location=location,
        )
        raise
    finally:
        if buf_states and not flush_failed:
            _flush()

    record_run(
        bq, ds_id, run_id=run_id, pipeline_name="player_friends", sync_mode=sync_mode,
        started_at=started_at, status="INTERRUPTED" if interrupted else "SUCCESS",
        fetched=processed, inserted=edges_merged, updated=state_updated, location=location,
    )
    logger.info("player_friends %s: calls=%d processed=%d (pub=%d priv=%d) edges=%d state=%d 429s=%d",
                "INTERRUPTED" if interrupted else "SUCCESS", calls, processed, public, private, edges_merged, state_updated, rate_hits)
    return {
        "calls": calls, "processed": processed, "edges": edges_merged, "state_updated": state_updated,
        "rate_limit_hits": rate_hits, "summaries_probe": summaries_probe, "interrupted": interrupted,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sync Steam player friend lists into BigQuery.")
    parser.add_argument("--limit", "--max-players", dest="limit", type=int, default=50_000)
    parser.add_argument("--bucket", type=int, default=None)
    parser.add_argument("--bucket-min", type=int, default=None)
    parser.add_argument("--bucket-max", type=int, default=None)
    parser.add_argument("--active-days", type=int, default=None)
    parser.add_argument("--include-private-profiles", action="store_true")
    parser.add_argument("--flush-players", type=int, default=500)
    parser.add_argument("--flush-edges", type=int, default=100_000)
    parser.add_argument("--max-calls", type=int, default=None)
    parser.add_argument("--max-minutes", type=float, default=None)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--adaptive-pacing", action="store_true")
    parser.add_argument("--max-retries", type=int, default=2)
    parser.add_argument("--cooldown-seconds", type=float, default=300.0)
    parser.add_argument("--max-cooldown-probes", type=int, default=12)
    parser.add_argument("--probe-owned-games", action="store_true")
    parser.add_argument("--steamids", type=str, default=None)
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    ids = [s.strip() for s in args.steamids.split(",") if s.strip()] if args.steamids else None
    run_friends_sync(
        limit=args.limit, bucket=args.bucket, bucket_min=args.bucket_min, bucket_max=args.bucket_max,
        active_days=args.active_days, only_public_profiles=not args.include_private_profiles,
        flush_players=args.flush_players, flush_edges=args.flush_edges, max_calls=args.max_calls,
        max_minutes=args.max_minutes, interval=args.interval, adaptive_pacing=args.adaptive_pacing,
        max_retries=args.max_retries, cooldown_seconds=args.cooldown_seconds,
        max_cooldown_probes=args.max_cooldown_probes, probe_owned_games=args.probe_owned_games,
        candidate_ids=ids, env_file=args.env_file,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
