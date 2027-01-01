"""Resumable Steam player owned-games sync (panel + sweep snapshots) into BigQuery."""

from __future__ import annotations

import argparse
import io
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
    MAX_VALID_UNIX_TS,
    MIN_VALID_UNIX_TS,
    bq_env,
    bucket_filter,
    check_no_partition_expiration,
    compute_steamid_bucket,
    ensure_datasets,
    ensure_pipeline_runs,
    ensure_player_sync_state,
    load_parquet,
    record_run,
    safe_record_failed_run,
    table_to_parquet_buffer,
    unix_to_utc,
)
from .http_client import SteamApiError, SteamHttpClient, redact_secrets

logger = logging.getLogger(__name__)

OWNED_GAMES_URL = "https://api.steampowered.com/IPlayerService/GetOwnedGames/v1/"
SUMMARIES_URL = "https://api.steampowered.com/ISteamUser/GetPlayerSummaries/v2/"

_SNAPSHOTS_SCHEMA = pa.schema([
    pa.field("dt", pa.date32(), nullable=False),
    pa.field("snapshot_at", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("steamid", pa.string(), nullable=False),
    pa.field("steamid_bucket", pa.int64(), nullable=False),
    pa.field("appid", pa.int64(), nullable=False),
    pa.field("playtime_forever", pa.int64(), nullable=False),
    pa.field("playtime_2weeks", pa.int64(), nullable=True),
    pa.field("playtime_windows_forever", pa.int64(), nullable=False),
    pa.field("playtime_mac_forever", pa.int64(), nullable=False),
    pa.field("playtime_linux_forever", pa.int64(), nullable=False),
    pa.field("playtime_deck_forever", pa.int64(), nullable=False),
    pa.field("rtime_last_played", pa.timestamp("us", tz="UTC"), nullable=True),
    pa.field("playtime_disconnected", pa.int64(), nullable=False),
])

_SYNC_LOG_SCHEMA = pa.schema([
    pa.field("dt", pa.date32(), nullable=False),
    pa.field("snapshot_at", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("steamid", pa.string(), nullable=False),
    pa.field("steamid_bucket", pa.int64(), nullable=False),
    pa.field("is_public", pa.bool_(), nullable=False),
    pa.field("game_count", pa.int64(), nullable=False),
    pa.field("last_played_at", pa.timestamp("us", tz="UTC"), nullable=True),
])


def fetch_owned_games(http: SteamHttpClient, steamid: str) -> dict:
    """Fetch a player's owned/played games; empty `{}` response means private Game Details."""
    sid = str(steamid).strip()
    resp = http.get_json(
        OWNED_GAMES_URL,
        params={"steamid": sid, "include_played_free_games": 1, "include_appinfo": 0, "format": "json"},
        include_key=True,
    ).get("response") or {}
    if "game_count" not in resp and "games" not in resp:
        return {"steamid": sid, "is_public": False, "game_count": 0, "games": []}

    games = []
    for g in resp.get("games") or []:
        rlp = int(g["rtime_last_played"]) if g.get("rtime_last_played") and int(g["rtime_last_played"]) > 0 else None
        games.append({
            "steamid": sid,
            "appid": int(g["appid"]),
            "playtime_forever": int(g.get("playtime_forever") or 0),
            "playtime_2weeks": int(g["playtime_2weeks"]) if g.get("playtime_2weeks") not in (None, "") else None,
            "playtime_windows_forever": int(g.get("playtime_windows_forever") or 0),
            "playtime_mac_forever": int(g.get("playtime_mac_forever") or 0),
            "playtime_linux_forever": int(g.get("playtime_linux_forever") or 0),
            "playtime_deck_forever": int(g.get("playtime_deck_forever") or 0),
            "rtime_last_played_unix": rlp,
            "playtime_disconnected": int(g.get("playtime_disconnected") or 0),
        })
    gc = int(resp["game_count"]) if resp.get("game_count") not in (None, "") else len(games)
    return {"steamid": sid, "is_public": True, "game_count": gc, "games": games}


def observations_to_tables(observations: list[tuple[dict, datetime]]) -> tuple[pa.Table, pa.Table]:
    """Build `(snapshots_table, sync_log_table)` deduping latest observation per steamid."""
    deduped = list({obs[0]["steamid"]: obs for obs in observations}.values())

    snap_rows: list[tuple[datetime, int, dict]] = []
    for res, snap_at in deduped:
        if not res["is_public"] or not res["games"]:
            continue
        bkt = compute_steamid_bucket(res["steamid"])
        by_app = {g["appid"]: g for g in res["games"]}
        for g in by_app.values():
            snap_rows.append((snap_at, bkt, g))

    snap_tbl = pa.table(
        {
            "dt": [s.date() for s, _, _ in snap_rows],
            "snapshot_at": [s for s, _, _ in snap_rows],
            "steamid": [g["steamid"] for _, _, g in snap_rows],
            "steamid_bucket": [b for _, b, _ in snap_rows],
            "appid": [g["appid"] for _, _, g in snap_rows],
            "playtime_forever": [g["playtime_forever"] for _, _, g in snap_rows],
            "playtime_2weeks": [g["playtime_2weeks"] for _, _, g in snap_rows],
            "playtime_windows_forever": [g["playtime_windows_forever"] for _, _, g in snap_rows],
            "playtime_mac_forever": [g["playtime_mac_forever"] for _, _, g in snap_rows],
            "playtime_linux_forever": [g["playtime_linux_forever"] for _, _, g in snap_rows],
            "playtime_deck_forever": [g["playtime_deck_forever"] for _, _, g in snap_rows],
            "rtime_last_played": [unix_to_utc(g["rtime_last_played_unix"]) for _, _, g in snap_rows],
            "playtime_disconnected": [g["playtime_disconnected"] for _, _, g in snap_rows],
        },
        schema=_SNAPSHOTS_SCHEMA,
    )

    def _max_played(games: list[dict]) -> datetime | None:
        valid = [g["rtime_last_played_unix"] for g in games if g["rtime_last_played_unix"] and MIN_VALID_UNIX_TS <= g["rtime_last_played_unix"] <= MAX_VALID_UNIX_TS]
        return datetime.fromtimestamp(max(valid), tz=timezone.utc) if valid else None

    log_tbl = pa.table(
        {
            "dt": [snap.date() for _, snap in deduped],
            "snapshot_at": [snap for _, snap in deduped],
            "steamid": [res["steamid"] for res, _ in deduped],
            "steamid_bucket": [compute_steamid_bucket(res["steamid"]) for res, _ in deduped],
            "is_public": [res["is_public"] for res, _ in deduped],
            "game_count": [res["game_count"] for res, _ in deduped],
            "last_played_at": [_max_played(res["games"]) if res["is_public"] else None for res, _ in deduped],
        },
        schema=_SYNC_LOG_SCHEMA,
    )
    return snap_tbl, log_tbl


def _ensure_tables(bq: bigquery.Client, ds_id: str, location: str) -> None:
    ensure_player_sync_state(bq, ds_id, location)
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{ds_id}.player_games_snapshots` (
        dt DATE NOT NULL, snapshot_at TIMESTAMP NOT NULL, steamid STRING NOT NULL,
        steamid_bucket INT64 NOT NULL, appid INT64 NOT NULL, playtime_forever INT64 NOT NULL,
        playtime_2weeks INT64, playtime_windows_forever INT64 NOT NULL,
        playtime_mac_forever INT64 NOT NULL, playtime_linux_forever INT64 NOT NULL,
        playtime_deck_forever INT64 NOT NULL, rtime_last_played TIMESTAMP,
        playtime_disconnected INT64 NOT NULL
    ) PARTITION BY dt CLUSTER BY steamid, appid
    """, location=location).result()
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{ds_id}.player_games_sync_log` (
        dt DATE NOT NULL, snapshot_at TIMESTAMP NOT NULL, steamid STRING NOT NULL,
        steamid_bucket INT64 NOT NULL, is_public BOOL NOT NULL, game_count INT64 NOT NULL,
        last_played_at TIMESTAMP
    ) PARTITION BY dt CLUSTER BY steamid
    """, location=location).result()
    check_no_partition_expiration(bq, [f"{ds_id}.player_games_snapshots", f"{ds_id}.player_games_sync_log"])


def run_owned_games_sync(
    *,
    mode: str = "panel",
    bucket_min: int = 0,
    bucket_max: int = 49,
    active_days: int | None = 90,
    refresh_stale_days: int = 14,
    limit: int = 100_000,
    flush_players: int = 500,
    flush_rows: int = 150_000,
    max_calls: int | None = None,
    max_minutes: float | None = None,
    interval: float = 1.0,
    cooldown_seconds: float = 300.0,
    max_cooldown_probes: int = 24,
    candidate_ids: list[str] | None = None,
    env_file: Path | str | None = None,
    clock_fn=time.monotonic,
    sleep_fn=time.sleep,
) -> dict[str, int | bool]:
    project, dataset, staging, location = bq_env(env_file)
    api_key = os.environ["STEAM_API_KEY"].strip()
    ds_id = f"{project}.{dataset}"
    state_tbl = f"{ds_id}.player_sync_state"
    snaps_tbl = f"{ds_id}.player_games_snapshots"
    log_tbl = f"{ds_id}.player_games_sync_log"
    state_stg = f"{project}.{staging}.player_games_state_staging"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id, location)
    _ensure_tables(bq, ds_id, location)

    run_id = uuid.uuid4().hex[:12]
    started_at = datetime.now(timezone.utc)
    start_clock = clock_fn()
    max_seconds = max_minutes * 60.0 if max_minutes is not None else None
    effective_limit = min(limit, max_calls) if max_calls is not None else limit
    wave_size = max(flush_players, 10_000)

    calls = processed = public = private = games_appended = state_updated = 0
    interrupted = flush_failed = False
    buf: list[tuple[dict, datetime]] = []
    buf_games = 0

    def _exhausted() -> bool:
        return (
            processed >= effective_limit
            or (max_calls is not None and calls >= max_calls)
            or (max_seconds is not None and (clock_fn() - start_clock) >= max_seconds)
        )

    def _flush() -> None:
        nonlocal games_appended, state_updated, buf_games, flush_failed
        if not buf:
            return
        try:
            buckets = sorted({compute_steamid_bucket(res["steamid"]) for res, _ in buf})
            snap_tbl, log_arrow = observations_to_tables(buf)
            if snap_tbl.num_rows > 0:
                load_parquet(bq, snaps_tbl, snap_tbl, write_disposition="WRITE_APPEND", location=location)
                games_appended += snap_tbl.num_rows

            log_bytes = table_to_parquet_buffer(log_arrow).getvalue()
            for target_tbl, disp in ((log_tbl, "WRITE_APPEND"), (state_stg, "WRITE_TRUNCATE")):
                bq.load_table_from_file(
                    io.BytesIO(log_bytes), target_tbl,
                    job_config=bigquery.LoadJobConfig(source_format="PARQUET", write_disposition=disp),
                    location=location,
                ).result()

            m_job = bq.query(f"""
            MERGE `{state_tbl}` T USING `{state_stg}` S
            ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid{bucket_filter("T", buckets)}
            WHEN MATCHED THEN UPDATE SET
                owned_games_public = S.is_public, owned_games_synced_at = S.snapshot_at,
                last_played_at = COALESCE(S.last_played_at, T.last_played_at), updated_at = S.snapshot_at
            WHEN NOT MATCHED THEN INSERT (
                steamid, steamid_bucket, first_source, sources, review_count, found_in_api,
                is_profile_public, owned_games_public, last_played_at, owned_games_synced_at, first_seen_at, updated_at
            ) VALUES (
                S.steamid, S.steamid_bucket, 'direct', ['direct'], 0, TRUE,
                S.is_public, S.is_public, S.last_played_at, S.snapshot_at, S.snapshot_at, S.snapshot_at
            )
            """, location=location)
            m_job.result()
            state_updated += int(m_job.num_dml_affected_rows or 0)
            logger.info("Flushed %d players (+%d games) across %d bucket(s)", len(buf), snap_tbl.num_rows, len(buckets))
            buf.clear()
            buf_games = 0
        except BaseException:
            flush_failed = True
            raise

    phases = ["panel"] if candidate_ids is not None else (["panel", "sweep"] if mode == "both" else [mode])
    short_retries = 2 if cooldown_seconds > 0 else 7
    try:
        with SteamHttpClient(api_key, min_interval_seconds=interval, max_retries=short_retries, base_backoff_seconds=3.0) as http:
            for phase in phases:
                while not _exhausted():
                    w_limit = min(wave_size, effective_limit - processed)
                    if w_limit <= 0:
                        break
                    if candidate_ids is not None:
                        steamids = list(dict.fromkeys(str(s).strip() for s in candidate_ids if str(s).strip()))[:effective_limit]
                    elif phase == "panel":
                        params = [
                            bigquery.ScalarQueryParameter("bucket_min", "INT64", bucket_min),
                            bigquery.ScalarQueryParameter("bucket_max", "INT64", bucket_max),
                            bigquery.ScalarQueryParameter("stale_days", "INT64", refresh_stale_days),
                            bigquery.ScalarQueryParameter("limit", "INT64", w_limit),
                        ]
                        if active_days and active_days > 0:
                            enroll = "(owned_games_synced_at IS NULL AND last_review_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @active_days DAY))"
                            params.append(bigquery.ScalarQueryParameter("active_days", "INT64", active_days))
                        else:
                            enroll = "owned_games_synced_at IS NULL"
                        rows = bq.query(f"""
                        SELECT steamid FROM `{state_tbl}`
                        WHERE steamid_bucket BETWEEN @bucket_min AND @bucket_max
                          AND is_profile_public = TRUE AND (owned_games_public IS NULL OR owned_games_public = TRUE)
                          AND ({enroll} OR (owned_games_public = TRUE AND owned_games_synced_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @stale_days DAY)))
                        ORDER BY steamid_bucket ASC, owned_games_synced_at ASC NULLS FIRST, last_review_at DESC NULLS LAST, steamid ASC
                        LIMIT @limit
                        """, job_config=bigquery.QueryJobConfig(query_parameters=params), location=location).result()
                        steamids = [str(r["steamid"]) for r in rows]
                    else:
                        clauses = ["is_profile_public = TRUE", "(owned_games_public IS NULL OR owned_games_public = TRUE)", "owned_games_synced_at IS NULL",
                                   "NOT (steamid_bucket BETWEEN @ex_min AND @ex_max)"]
                        params = [
                            bigquery.ScalarQueryParameter("ex_min", "INT64", bucket_min),
                            bigquery.ScalarQueryParameter("ex_max", "INT64", bucket_max),
                            bigquery.ScalarQueryParameter("limit", "INT64", w_limit),
                        ]
                        if active_days and active_days > 0:
                            clauses.append("last_review_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @active_days DAY)")
                            params.append(bigquery.ScalarQueryParameter("active_days", "INT64", active_days))
                        rows = bq.query(
                            f"SELECT steamid FROM `{state_tbl}` WHERE {' AND '.join(clauses)} ORDER BY steamid_bucket ASC, last_review_at DESC NULLS LAST, steamid ASC LIMIT @limit",
                            job_config=bigquery.QueryJobConfig(query_parameters=params), location=location,
                        ).result()
                        steamids = [str(r["steamid"]) for r in rows]

                    if not steamids:
                        break

                    for sid in steamids:
                        if _exhausted():
                            break
                        lockout_start = None
                        probes = 0
                        while True:
                            try:
                                res = fetch_owned_games(http, sid)
                                break
                            except SteamApiError as exc:
                                if exc.status_code != 429 or cooldown_seconds <= 0:
                                    raise
                                if lockout_start is None:
                                    lockout_start = clock_fn()
                                    logger.warning("[RATE_LIMIT] Hard 429 wall at calls=%d; flushing %d players and probing scope.", calls, len(buf))
                                    _flush()
                                    try:
                                        http.get_json(SUMMARIES_URL, params={"steamids": sid}, include_key=True)
                                    except SteamApiError:
                                        pass
                                probes += 1
                                if probes > max_cooldown_probes or _exhausted():
                                    raise
                                sleep_fn(cooldown_seconds)

                        calls += 1
                        processed += 1
                        public += int(res["is_public"])
                        private += int(not res["is_public"])
                        buf.append((res, datetime.now(timezone.utc)))
                        buf_games += len(res["games"])
                        if len(buf) >= flush_players or buf_games >= flush_rows:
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
                logger.error("Failed to flush owned games after error: %s", redact_secrets(str(f_exc), api_key))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="player_owned_games", sync_mode=mode,
            started_at=started_at, fetched=processed, inserted=games_appended, updated=state_updated,
            error_message=str(exc), secret=api_key, location=location,
        )
        raise
    finally:
        if buf and not flush_failed:
            _flush()

    record_run(
        bq, ds_id, run_id=run_id, pipeline_name="player_owned_games", sync_mode=mode,
        started_at=started_at, status="INTERRUPTED" if interrupted else "SUCCESS",
        fetched=processed, inserted=games_appended, updated=state_updated, location=location,
    )
    logger.info("player_owned_games %s: calls=%d processed=%d (pub=%d priv=%d) games=%d state=%d",
                "INTERRUPTED" if interrupted else "SUCCESS", calls, processed, public, private, games_appended, state_updated)
    return {"calls": calls, "processed": processed, "games": games_appended, "state_updated": state_updated, "interrupted": interrupted}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sync Steam player owned-games snapshots into BigQuery.")
    parser.add_argument("--mode", choices=["panel", "sweep", "both"], default="panel")
    parser.add_argument("--bucket-min", type=int, default=0)
    parser.add_argument("--bucket-max", type=int, default=49)
    parser.add_argument("--active-days", type=int, default=90)
    parser.add_argument("--refresh-stale-days", type=int, default=14)
    parser.add_argument("--limit", "--max-players", dest="limit", type=int, default=100_000)
    parser.add_argument("--flush-players", type=int, default=500)
    parser.add_argument("--flush-rows", type=int, default=150_000)
    parser.add_argument("--max-calls", type=int, default=None)
    parser.add_argument("--max-minutes", type=float, default=None)
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--cooldown-seconds", type=float, default=300.0)
    parser.add_argument("--max-cooldown-probes", type=int, default=24)
    parser.add_argument("--steamids", type=str, default=None)
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    ids = [s.strip() for s in args.steamids.split(",") if s.strip()] if args.steamids else None
    res = run_owned_games_sync(
        mode=args.mode, bucket_min=args.bucket_min, bucket_max=args.bucket_max,
        active_days=args.active_days if args.active_days > 0 else None,
        refresh_stale_days=args.refresh_stale_days, limit=args.limit,
        flush_players=args.flush_players, flush_rows=args.flush_rows,
        max_calls=args.max_calls, max_minutes=args.max_minutes, interval=args.interval,
        cooldown_seconds=args.cooldown_seconds, max_cooldown_probes=args.max_cooldown_probes,
        candidate_ids=ids, env_file=args.env_file,
    )
    return 130 if res["interrupted"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
