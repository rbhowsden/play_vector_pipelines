"""Resumable keyless Steam player wishlist sync with staircase rate-limit pacer."""

from __future__ import annotations

import argparse
import io
import json
import logging
import sys
import time
import uuid
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
from google.cloud import bigquery

from .bq import (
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

WISHLIST_URL = "https://api.steampowered.com/IWishlistService/GetWishlist/v1/"
SCOPE_PROBE_URL = "https://api.steampowered.com/ISteamChartsService/GetMostPlayedGames/v1/"

ERESULT_OK = 1
ERESULT_ACCESS_DENIED = 15
ERESULT_RATE_LIMIT = 84

DEFAULT_STAIRCASE = (3.0, 2.5, 2.0, 1.75, 1.5, 1.25, 1.0, 0.75, 0.5, 0.35, 0.25)
DEFAULT_COOLDOWN = (300.0, 600.0, 1200.0, 2400.0, 3600.0)

_SNAPSHOTS_SCHEMA = pa.schema([
    pa.field("dt", pa.date32(), nullable=False),
    pa.field("snapshot_at", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("steamid", pa.string(), nullable=False),
    pa.field("steamid_bucket", pa.int64(), nullable=False),
    pa.field("appid", pa.int64(), nullable=False),
    pa.field("priority", pa.int64(), nullable=False),
    pa.field("date_added", pa.timestamp("us", tz="UTC"), nullable=True),
])

_SYNC_LOG_SCHEMA = pa.schema([
    pa.field("dt", pa.date32(), nullable=False),
    pa.field("snapshot_at", pa.timestamp("us", tz="UTC"), nullable=False),
    pa.field("steamid", pa.string(), nullable=False),
    pa.field("steamid_bucket", pa.int64(), nullable=False),
    pa.field("is_public", pa.bool_(), nullable=False),
    pa.field("eresult", pa.int64(), nullable=False),
    pa.field("item_count", pa.int64(), nullable=False),
])


class StaircasePacer:
    """Speeds up rung-by-rung while clean; locks into safe cruise interval on first 429/403."""

    def __init__(self, intervals: Sequence[float], step_seconds: float, *, max_interval: float = 30.0, enabled: bool = True, start_clock: float = 0.0) -> None:
        self._intervals = [round(float(x), 3) for x in intervals if float(x) >= 0]
        self._step_s = max(1.0, float(step_seconds))
        self._max = max(float(max_interval), max(self._intervals))
        self.step_index = 0
        self.current_interval = self._intervals[0]
        self.last_clean_interval: float | None = None
        self.phase = "ramp" if (enabled and len(self._intervals) > 1) else "cruise"
        self._step_started = start_clock

    def record_success(self, now_clock: float) -> tuple[bool, float, float]:
        if self.phase != "ramp" or (now_clock - self._step_started) < self._step_s:
            return False, self.current_interval, self.current_interval
        old = self.current_interval
        self.last_clean_interval = old
        if self.step_index + 1 >= len(self._intervals):
            self.phase = "cruise"
            return False, old, self.current_interval
        self.step_index += 1
        self.current_interval = self._intervals[self.step_index]
        self._step_started = now_clock
        return True, old, self.current_interval

    def on_rate_limit(self, now_clock: float) -> tuple[str, float, float]:
        old = self.current_interval
        if self.phase == "ramp":
            bumped = round(max(old * 1.25, old + 0.25), 3)
            nxt = max(self.last_clean_interval, bumped) if self.last_clean_interval is not None else bumped
            self.phase = "cruise"
        else:
            nxt = round(max(old * 1.35, old + 0.5), 3)
        self.current_interval = min(self._max, nxt)
        self._step_started = now_clock
        return self.phase, old, self.current_interval


def fetch_wishlist(http: SteamHttpClient, steamid: str) -> dict:
    """Fetch keyless wishlist using X-eresult to separate public-empty (1) from private (15)."""
    sid = str(steamid).strip()
    payload, headers = http.get_json_with_headers(WISHLIST_URL, params={"steamid": sid}, include_key=False)
    resp = payload.get("response") or {}

    eresult = next((int(v) for k, v in headers.items() if k.lower() == "x-eresult" and str(v).isdigit()), None)
    if eresult == ERESULT_RATE_LIMIT:
        raise SteamApiError(f"GetWishlist rate limited (X-eresult=84) for {sid}", status_code=429)
    if eresult == ERESULT_ACCESS_DENIED:
        return {"steamid": sid, "is_public": False, "eresult": ERESULT_ACCESS_DENIED, "item_count": 0, "items": []}

    raw_items = resp.get("items")
    if eresult == ERESULT_OK or (eresult is None and isinstance(raw_items, list) and len(raw_items) > 0):
        items = [
            {
                "steamid": sid,
                "appid": int(it["appid"]),
                "priority": int(it.get("priority") or 0),
                "date_added_unix": int(it["date_added"]) if it.get("date_added") and int(it["date_added"]) > 0 else None,
            }
            for it in (raw_items or [])
        ]
        return {"steamid": sid, "is_public": True, "eresult": ERESULT_OK, "item_count": len(items), "items": items}

    raise SteamApiError(f"Ambiguous GetWishlist response for {sid}: X-eresult={eresult!r}")


def observations_to_tables(observations: list[tuple[dict, datetime]]) -> tuple[pa.Table, pa.Table]:
    deduped = list({obs[0]["steamid"]: obs for obs in observations}.values())

    snap_rows: list[tuple[datetime, int, dict]] = []
    for res, snap_at in deduped:
        if not res["is_public"] or not res["items"]:
            continue
        bkt = compute_steamid_bucket(res["steamid"])
        for it in {x["appid"]: x for x in res["items"]}.values():
            snap_rows.append((snap_at, bkt, it))

    snap_tbl = pa.table(
        {
            "dt": [s.date() for s, _, _ in snap_rows],
            "snapshot_at": [s for s, _, _ in snap_rows],
            "steamid": [it["steamid"] for _, _, it in snap_rows],
            "steamid_bucket": [b for _, b, _ in snap_rows],
            "appid": [it["appid"] for _, _, it in snap_rows],
            "priority": [it["priority"] for _, _, it in snap_rows],
            "date_added": [unix_to_utc(it["date_added_unix"]) for _, _, it in snap_rows],
        },
        schema=_SNAPSHOTS_SCHEMA,
    )
    log_tbl = pa.table(
        {
            "dt": [snap.date() for _, snap in deduped],
            "snapshot_at": [snap for _, snap in deduped],
            "steamid": [res["steamid"] for res, _ in deduped],
            "steamid_bucket": [compute_steamid_bucket(res["steamid"]) for res, _ in deduped],
            "is_public": [res["is_public"] for res, _ in deduped],
            "eresult": [res["eresult"] for res, _ in deduped],
            "item_count": [res["item_count"] for res, _ in deduped],
        },
        schema=_SYNC_LOG_SCHEMA,
    )
    return snap_tbl, log_tbl


def _profile_clauses(profile_filter: str) -> list[str]:
    if profile_filter == "confirmed_games_public":
        return ["is_profile_public = TRUE", "owned_games_public = TRUE"]
    if profile_filter == "public_profiles":
        return ["is_profile_public = TRUE", "(owned_games_public IS NULL OR owned_games_public = TRUE)"]
    if profile_filter == "unchecked_all":
        return ["(found_in_api IS NULL OR found_in_api = TRUE)", "(is_profile_public IS NULL OR is_profile_public = TRUE)", "(owned_games_public IS NULL OR owned_games_public = TRUE)"]
    return []


def _ensure_tables(bq: bigquery.Client, ds_id: str, location: str) -> None:
    ensure_player_sync_state(bq, ds_id, location)
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{ds_id}.player_wishlists_snapshots` (
        dt DATE NOT NULL, snapshot_at TIMESTAMP NOT NULL, steamid STRING NOT NULL,
        steamid_bucket INT64 NOT NULL, appid INT64 NOT NULL, priority INT64 NOT NULL, date_added TIMESTAMP
    ) PARTITION BY dt CLUSTER BY steamid, appid
    """, location=location).result()
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{ds_id}.player_wishlists_sync_log` (
        dt DATE NOT NULL, snapshot_at TIMESTAMP NOT NULL, steamid STRING NOT NULL,
        steamid_bucket INT64 NOT NULL, is_public BOOL NOT NULL, eresult INT64 NOT NULL, item_count INT64 NOT NULL
    ) PARTITION BY dt CLUSTER BY steamid
    """, location=location).result()
    check_no_partition_expiration(bq, [f"{ds_id}.player_wishlists_snapshots", f"{ds_id}.player_wishlists_sync_log"])


def run_wishlist_sync(
    *,
    mode: str = "panel",
    profile_filter: str = "public_profiles",
    bucket_min: int = 0,
    bucket_max: int = 49,
    active_days: int | None = 90,
    refresh_stale_days: int = 14,
    limit: int = 100_000,
    flush_players: int = 500,
    flush_rows: int = 150_000,
    max_calls: int | None = None,
    max_minutes: float | None = None,
    staircase_enabled: bool = True,
    staircase_intervals: Sequence[float] = DEFAULT_STAIRCASE,
    step_minutes: float = 20.0,
    jitter: float = 0.15,
    max_interval: float = 30.0,
    cooldown_schedule: Sequence[float] = DEFAULT_COOLDOWN,
    max_cooldown_probes: int = 24,
    telemetry_jsonl: Path | None = None,
    candidate_ids: list[str] | None = None,
    env_file: Path | str | None = None,
    clock_fn=time.monotonic,
    sleep_fn=time.sleep,
) -> dict:
    project, dataset, staging, location = bq_env(env_file)
    ds_id = f"{project}.{dataset}"
    state_tbl = f"{ds_id}.player_sync_state"
    snaps_tbl = f"{ds_id}.player_wishlists_snapshots"
    log_tbl = f"{ds_id}.player_wishlists_sync_log"
    state_stg = f"{project}.{staging}.player_wishlists_state_staging"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id, location)
    _ensure_tables(bq, ds_id, location)

    run_id = uuid.uuid4().hex[:12]
    started_at = datetime.now(timezone.utc)
    start_clock = clock_fn()
    max_seconds = max_minutes * 60.0 if max_minutes is not None else None
    pacer = StaircasePacer(staircase_intervals, step_minutes * 60.0, max_interval=max_interval, enabled=staircase_enabled, start_clock=start_clock)
    effective_limit = min(limit, max_calls) if max_calls is not None else limit
    wave_size = max(flush_players, 10_000)

    calls = processed = public = public_empty = private = items_appended = state_updated = rate_hits = 0
    interrupted = flush_failed = False
    buf: list[tuple[dict, datetime]] = []
    buf_items = 0

    def _log_event(event: dict) -> None:
        if telemetry_jsonl is None:
            return
        telemetry_jsonl.parent.mkdir(parents=True, exist_ok=True)
        with telemetry_jsonl.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(event, separators=(",", ":")) + "\n")

    def _exhausted() -> bool:
        return (
            processed >= effective_limit
            or (max_calls is not None and calls >= max_calls)
            or (max_seconds is not None and (clock_fn() - start_clock) >= max_seconds)
        )

    def _flush() -> None:
        nonlocal items_appended, state_updated, buf_items, flush_failed
        if not buf:
            return
        try:
            buckets = sorted({compute_steamid_bucket(res["steamid"]) for res, _ in buf})
            snap_tbl, log_arrow = observations_to_tables(buf)
            if snap_tbl.num_rows > 0:
                load_parquet(bq, snaps_tbl, snap_tbl, write_disposition="WRITE_APPEND", location=location)
                items_appended += snap_tbl.num_rows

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
                found_in_api = IF(S.is_public, TRUE, T.found_in_api),
                is_profile_public = IF(S.is_public, TRUE, T.is_profile_public),
                owned_games_public = S.is_public, wishlist_synced_at = S.snapshot_at, updated_at = S.snapshot_at
            WHEN NOT MATCHED THEN INSERT (
                steamid, steamid_bucket, first_source, sources, review_count, found_in_api,
                is_profile_public, owned_games_public, wishlist_synced_at, first_seen_at, updated_at
            ) VALUES (
                S.steamid, S.steamid_bucket, 'direct', ['direct'], 0,
                IF(S.is_public, TRUE, NULL), IF(S.is_public, TRUE, NULL),
                S.is_public, S.snapshot_at, S.snapshot_at, S.snapshot_at
            )
            """, location=location)
            m_job.result()
            state_updated += int(m_job.num_dml_affected_rows or 0)
            logger.info("Flushed %d players (+%d wishlist items) across %d bucket(s) | phase=%s interval=%.2fs",
                        len(buf), snap_tbl.num_rows, len(buckets), pacer.phase, pacer.current_interval)
            buf.clear()
            buf_items = 0
        except BaseException:
            flush_failed = True
            raise

    phases = ["panel"] if candidate_ids is not None else (["panel", "sweep"] if mode == "both" else [mode])
    try:
        with SteamHttpClient(
            None, min_interval_seconds=pacer.current_interval, adaptive_pacing=False,
            max_interval_seconds=max_interval, jitter_fraction=jitter, retry_on_429=False,
            max_retries=3, base_backoff_seconds=3.0, sleep_fn=sleep_fn, clock_fn=clock_fn,
        ) as http:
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
                            enroll = "(wishlist_synced_at IS NULL AND last_review_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @active_days DAY))"
                            params.append(bigquery.ScalarQueryParameter("active_days", "INT64", active_days))
                        else:
                            enroll = "wishlist_synced_at IS NULL"
                        clauses = [
                            "steamid_bucket BETWEEN @bucket_min AND @bucket_max",
                            *_profile_clauses(profile_filter),
                            f"({enroll} OR (owned_games_public = TRUE AND wishlist_synced_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @stale_days DAY)))",
                        ]
                        rows = bq.query(
                            f"SELECT steamid FROM `{state_tbl}` WHERE {' AND '.join(clauses)} ORDER BY steamid_bucket ASC, wishlist_synced_at ASC NULLS FIRST, last_review_at DESC NULLS LAST, steamid ASC LIMIT @limit",
                            job_config=bigquery.QueryJobConfig(query_parameters=params), location=location,
                        ).result()
                        steamids = [str(r["steamid"]) for r in rows]
                    else:
                        clauses = [*_profile_clauses(profile_filter), "wishlist_synced_at IS NULL", "NOT (steamid_bucket BETWEEN @ex_min AND @ex_max)"]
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
                                res = fetch_wishlist(http, sid)
                                now_c = clock_fn()
                                if lockout_start is not None:
                                    logger.info("[STAIRCASE] Recovered after %.1fm (%d probes); cruise=%.2fs", (now_c - lockout_start) / 60.0, probes, pacer.current_interval)
                                    _log_event({"event": "cooldown_recovered", "probes": probes, "interval_s": pacer.current_interval})
                                else:
                                    promoted, old_i, new_i = pacer.record_success(now_c)
                                    if promoted:
                                        http.set_interval(new_i)
                                        logger.info("[STAIRCASE] Speeding up %.2fs -> %.2fs", old_i, new_i)
                                        _log_event({"event": "step_promoted", "old_interval_s": old_i, "new_interval_s": new_i})
                                break
                            except SteamApiError as exc:
                                if exc.status_code not in {429, 403} or not cooldown_schedule or max_cooldown_probes <= 0:
                                    raise
                                if lockout_start is None:
                                    rate_hits += 1
                                    lockout_start = clock_fn()
                                    new_phase, old_i, new_i = pacer.on_rate_limit(lockout_start)
                                    http.set_interval(new_i)
                                    logger.warning("[STAIRCASE] HTTP %s wall; backing off %.2fs -> %.2fs (%s) and flushing %d players",
                                                   exc.status_code, old_i, new_i, new_phase, len(buf))
                                    _flush()
                                    try:
                                        http.get_json_with_headers(SCOPE_PROBE_URL, include_key=False)
                                        probe_status = 200
                                    except SteamApiError as p_exc:
                                        probe_status = p_exc.status_code or 0
                                    _log_event({"event": "rate_limit_wall", "status_code": exc.status_code, "old_interval_s": old_i, "new_interval_s": new_i, "scope_probe_http": probe_status})
                                probes += 1
                                if probes > max_cooldown_probes or _exhausted():
                                    raise
                                wait_s = float(cooldown_schedule[min(probes - 1, len(cooldown_schedule) - 1)])
                                sleep_fn(wait_s)

                        calls += 1
                        processed += 1
                        if res["is_public"]:
                            public += 1
                            public_empty += int(res["item_count"] == 0)
                        else:
                            private += 1
                        buf.append((res, datetime.now(timezone.utc)))
                        buf_items += len(res["items"])
                        if len(buf) >= flush_players or buf_items >= flush_rows:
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
                logger.error("Failed to flush wishlists after error: %s", redact_secrets(str(f_exc)))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="player_wishlists", sync_mode=f"{mode}:{profile_filter}",
            started_at=started_at, fetched=processed, inserted=items_appended, updated=state_updated,
            error_message=str(exc), location=location,
        )
        raise
    finally:
        if buf and not flush_failed:
            _flush()

    record_run(
        bq, ds_id, run_id=run_id, pipeline_name="player_wishlists", sync_mode=f"{mode}:{profile_filter}",
        started_at=started_at, status="INTERRUPTED" if interrupted else "SUCCESS",
        fetched=processed, inserted=items_appended, updated=state_updated, location=location,
    )
    logger.info("player_wishlists %s: calls=%d processed=%d (pub=%d empty=%d priv=%d) items=%d phase=%s interval=%.2fs",
                "INTERRUPTED" if interrupted else "SUCCESS", calls, processed, public, public_empty, private, items_appended, pacer.phase, pacer.current_interval)
    return {
        "calls": calls, "processed": processed, "items": items_appended, "rate_limit_hits": rate_hits,
        "final_phase": pacer.phase, "final_interval": pacer.current_interval, "interrupted": interrupted,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Keyless Steam player wishlist sync with staircase rate-limit pacer.")
    parser.add_argument("--mode", choices=["panel", "sweep", "both"], default="panel")
    parser.add_argument("--profile-filter", choices=["public_profiles", "confirmed_games_public", "unchecked_all", "all"], default="public_profiles")
    parser.add_argument("--bucket-min", type=int, default=0)
    parser.add_argument("--bucket-max", type=int, default=49)
    parser.add_argument("--active-days", type=int, default=90)
    parser.add_argument("--refresh-stale-days", type=int, default=14)
    parser.add_argument("--limit", "--max-players", dest="limit", type=int, default=100_000)
    parser.add_argument("--flush-players", type=int, default=500)
    parser.add_argument("--flush-rows", type=int, default=150_000)
    parser.add_argument("--max-calls", type=int, default=None)
    parser.add_argument("--max-minutes", type=float, default=None)
    parser.add_argument("--no-staircase", action="store_true")
    parser.add_argument("--interval", type=float, default=None)
    parser.add_argument("--staircase-intervals", type=str, default=",".join(str(x) for x in DEFAULT_STAIRCASE))
    parser.add_argument("--step-minutes", type=float, default=20.0)
    parser.add_argument("--jitter", type=float, default=0.15)
    parser.add_argument("--max-interval", type=float, default=30.0)
    parser.add_argument("--cooldown-schedule", type=str, default=",".join(str(int(x)) for x in DEFAULT_COOLDOWN))
    parser.add_argument("--max-cooldown-probes", type=int, default=24)
    parser.add_argument("--telemetry-jsonl", type=Path, default=None)
    parser.add_argument("--steamids", type=str, default=None)
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")

    if args.no_staircase:
        intervals = [args.interval if args.interval is not None else DEFAULT_STAIRCASE[0]]
    else:
        intervals = [float(x.strip()) for x in args.staircase_intervals.split(",") if x.strip()]
        if args.interval is not None:
            intervals = [args.interval] + [x for x in intervals if x < args.interval]
    cooldown = [float(x.strip()) for x in args.cooldown_schedule.split(",") if x.strip()]
    ids = [s.strip() for s in args.steamids.split(",") if s.strip()] if args.steamids else None

    res = run_wishlist_sync(
        mode=args.mode, profile_filter=args.profile_filter, bucket_min=args.bucket_min, bucket_max=args.bucket_max,
        active_days=args.active_days if args.active_days > 0 else None, refresh_stale_days=args.refresh_stale_days,
        limit=args.limit, flush_players=args.flush_players, flush_rows=args.flush_rows,
        max_calls=args.max_calls, max_minutes=args.max_minutes, staircase_enabled=not args.no_staircase,
        staircase_intervals=intervals, step_minutes=args.step_minutes, jitter=args.jitter,
        max_interval=args.max_interval, cooldown_schedule=cooldown, max_cooldown_probes=args.max_cooldown_probes,
        telemetry_jsonl=args.telemetry_jsonl, candidate_ids=ids, env_file=args.env_file,
    )
    return 130 if res["interrupted"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
