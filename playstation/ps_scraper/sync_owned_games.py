"""Resumable PlayStation player played/owned-games sync (panel + sweep snapshots) into BigQuery."""

from __future__ import annotations

import argparse
import io
import logging
import os
import re
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from google.cloud import bigquery
from psnawp_api.core.psnawp_exceptions import PSNAWPForbiddenError, PSNAWPNotFoundError

from .bq import (
    bq_env,
    bucket_filter,
    check_no_partition_expiration,
    compute_account_bucket,
    ensure_datasets,
    ensure_pipeline_runs,
    ensure_player_sync_state,
    ensure_table,
    load_rows_parquet,
    load_sql,
    record_run,
    rows_to_arrow_table,
    safe_record_failed_run,
    table_to_parquet_buffer,
)
from .http_client import PsnApiError, PsnHttpClient, load_npsso, redact_secrets
from .sync_details import int_or_none, parse_iso_ts

logger = logging.getLogger(__name__)

TITLES_URL = "https://m.np.playstation.com/api/gamelist/v2/users/{account_id}/titles"
_ISO_DURATION_RE = re.compile(r"^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?)?$")

OWNED_GAMES_SNAPSHOTS_BQ_SCHEMA = [
    bigquery.SchemaField("dt", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("account_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("account_id_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("title_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("concept_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("category", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("service", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("play_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("play_duration_seconds", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("first_played_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("last_played_at", "TIMESTAMP", mode="NULLABLE"),
]

OWNED_GAMES_SYNC_LOG_BQ_SCHEMA = [
    bigquery.SchemaField("dt", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("account_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("account_id_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("is_public", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("game_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("last_played_at", "TIMESTAMP", mode="NULLABLE"),
]


def parse_iso_duration_seconds(value: str | None) -> int:
    if not value:
        return 0
    match = _ISO_DURATION_RE.match(value.strip())
    if not match:
        raise ValueError(f"Unexpected PSN playDuration format: {value!r}")
    days, hours, minutes, seconds = match.groups()
    total = (
        int(days or 0) * 86_400
        + int(hours or 0) * 3_600
        + int(minutes or 0) * 60
        + int(float(seconds or 0))
    )
    return total


def fetch_owned_games(
    http: PsnHttpClient,
    account_id: str,
    *,
    page_size: int = 200,
    max_pages: int | None = 1,
) -> tuple[dict, int]:
    """Fetch a player's PS4/PS5 played titles (sorted by lastPlayedDateTime DESC). 403/404 = private."""
    aid = str(account_id).strip()
    games: list[dict] = []
    offset = 0
    calls = 0
    total_count: int | None = None

    while True:
        calls += 1
        try:
            payload = http.get_json(
                TITLES_URL.format(account_id=aid),
                params={"limit": min(200, page_size), "offset": offset},
            )
        except (PSNAWPForbiddenError, PSNAWPNotFoundError):
            return {"account_id": aid, "is_public": False, "game_count": 0, "games": []}, calls

        batch = payload.get("titles") or []
        if payload.get("totalItemCount") is not None:
            total_count = int(payload["totalItemCount"])

        for title in batch:
            concept = title.get("concept") or {}
            games.append({
                "account_id": aid,
                "title_id": str(title["titleId"]).strip(),
                "concept_id": int_or_none(concept.get("id")),
                "category": title.get("category"),
                "service": title.get("service"),
                "play_count": int(title.get("playCount") or 0),
                "play_duration_seconds": parse_iso_duration_seconds(title.get("playDuration")),
                "first_played_at": parse_iso_ts(title.get("firstPlayedDateTime")),
                "last_played_at": parse_iso_ts(title.get("lastPlayedDateTime")),
            })

        next_offset = payload.get("nextOffset")
        if max_pages is not None and calls >= max_pages:
            break
        if not batch or next_offset is None or int(next_offset) <= offset:
            break
        if total_count is not None and len(games) >= total_count:
            break
        offset = int(next_offset)

    gc = total_count if total_count is not None else len(games)
    return {"account_id": aid, "is_public": True, "game_count": gc, "games": games}, calls


def observations_to_rows(observations: list[tuple[dict, datetime]]) -> tuple[list[dict], list[dict]]:
    """Build `(snapshot_rows, sync_log_rows)` deduping latest observation per account_id."""
    deduped = list({obs[0]["account_id"]: obs for obs in observations}.values())
    snap_rows: list[dict] = []
    log_rows: list[dict] = []
    for res, snap_at in deduped:
        bkt = compute_account_bucket(res["account_id"])
        valid_played = [g["last_played_at"] for g in res["games"] if g["last_played_at"] is not None] if res["is_public"] else []
        log_rows.append({
            "dt": snap_at.date(),
            "snapshot_at": snap_at,
            "account_id": res["account_id"],
            "account_id_bucket": bkt,
            "is_public": res["is_public"],
            "game_count": res["game_count"],
            "last_played_at": max(valid_played) if valid_played else None,
        })
        if res["is_public"] and res["games"]:
            for g in {g["title_id"]: g for g in res["games"]}.values():
                snap_rows.append({**g, "dt": snap_at.date(), "snapshot_at": snap_at, "account_id_bucket": bkt})
    return snap_rows, log_rows


def _ensure_tables(bq: bigquery.Client, ds_id: str, location: str = "US") -> None:
    ensure_player_sync_state(bq, ds_id, location)
    ensure_table(
        bq,
        f"{ds_id}.player_games_snapshots",
        OWNED_GAMES_SNAPSHOTS_BQ_SCHEMA,
        time_partitioning=bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="dt"),
        clustering_fields=["account_id", "concept_id", "title_id"],
    )
    ensure_table(
        bq,
        f"{ds_id}.player_games_sync_log",
        OWNED_GAMES_SYNC_LOG_BQ_SCHEMA,
        time_partitioning=bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="dt"),
        clustering_fields=["account_id"],
    )
    check_no_partition_expiration(bq, [f"{ds_id}.player_games_snapshots", f"{ds_id}.player_games_sync_log"])


def run_owned_games_sync(
    *,
    mode: str = "panel",
    bucket_min: int = 0,
    bucket_max: int = 4,
    refresh_stale_days: int = 14,
    only_public_presence: bool = False,
    skip_locked_private: bool = True,
    limit: int = 100_000,
    max_pages: int | None = 1,
    flush_players: int = 250,
    flush_rows: int = 150_000,
    max_calls: int | None = None,
    max_minutes: float | None = None,
    interval: float = 3.0,
    cooldown_seconds: float = 300.0,
    max_cooldown_probes: int = 24,
    candidate_ids: list[str] | None = None,
    env_file: Path | str | None = None,
    clock_fn=time.monotonic,
    sleep_fn=time.sleep,
) -> dict[str, int | bool]:
    project, dataset, staging, location = bq_env(env_file)
    npsso = load_npsso()
    country = os.getenv("PSN_COUNTRY", "US").strip() or "US"
    language = os.getenv("PSN_LANGUAGE", "en-US").strip() or "en-US"

    ds_id = f"{project}.{dataset}"
    state_tbl = f"{ds_id}.player_sync_state"
    snaps_tbl = f"{ds_id}.player_games_snapshots"
    log_tbl = f"{ds_id}.player_games_sync_log"
    state_stg = f"{project}.{staging}.player_games_state_staging"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id)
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
            buckets = sorted({compute_account_bucket(res["account_id"]) for res, _ in buf})
            snap_rows, log_rows = observations_to_rows(buf)
            if snap_rows:
                load_rows_parquet(bq, snaps_tbl, snap_rows, OWNED_GAMES_SNAPSHOTS_BQ_SCHEMA, write_disposition="WRITE_APPEND", location=location)
                games_appended += len(snap_rows)

            parquet_opts = bigquery.ParquetOptions()
            parquet_opts.enable_list_inference = True
            log_bytes = table_to_parquet_buffer(rows_to_arrow_table(log_rows, OWNED_GAMES_SYNC_LOG_BQ_SCHEMA)).getvalue()
            for target_tbl, disp in ((log_tbl, "WRITE_APPEND"), (state_stg, "WRITE_TRUNCATE")):
                bq.load_table_from_file(
                    io.BytesIO(log_bytes),
                    target_tbl,
                    job_config=bigquery.LoadJobConfig(
                        source_format=bigquery.SourceFormat.PARQUET,
                        write_disposition=disp,
                        parquet_options=parquet_opts,
                    ),
                    location=location,
                ).result()

            m_job = bq.query(
                load_sql("owned_games_state_merge.sql", state_tbl=state_tbl, staging_tbl=state_stg, bucket_filter=bucket_filter("T", buckets)),
                location=location,
            )
            m_job.result()
            state_updated += int(m_job.num_dml_affected_rows or 0)
            logger.info("Flushed %d players (+%d games) across %d bucket(s)", len(buf), len(snap_rows), len(buckets))
            buf.clear()
            buf_games = 0
        except BaseException:
            flush_failed = True
            raise

    phases = ["panel"] if candidate_ids is not None else (["panel", "sweep"] if mode == "both" else [mode])
    short_retries = 2 if cooldown_seconds > 0 else 5
    try:
        with PsnHttpClient(npsso, country=country, language=language, min_interval_seconds=interval, max_retries=short_retries) as http:
            for phase in phases:
                while not _exhausted():
                    w_limit = min(wave_size, effective_limit - processed)
                    if w_limit <= 0:
                        break
                    if candidate_ids is not None:
                        account_ids = list(dict.fromkeys(str(a).strip() for a in candidate_ids if str(a).strip()))[:effective_limit]
                    elif phase == "panel":
                        params = [
                            bigquery.ScalarQueryParameter("bucket_min", "INT64", bucket_min),
                            bigquery.ScalarQueryParameter("bucket_max", "INT64", bucket_max),
                            bigquery.ScalarQueryParameter("stale_days", "INT64", refresh_stale_days),
                            bigquery.ScalarQueryParameter("limit", "INT64", w_limit),
                        ]
                        if only_public_presence:
                            presence_clause = "\n  AND presence_public = TRUE"
                        elif skip_locked_private:
                            presence_clause = "\n  AND NOT (presence_public = FALSE AND is_plus = TRUE)"
                        else:
                            presence_clause = ""
                        rows = bq.query(
                            load_sql("owned_games_panel_candidates.sql", state_tbl=state_tbl, presence_clause=presence_clause),
                            job_config=bigquery.QueryJobConfig(query_parameters=params),
                            location=location,
                        ).result()
                        account_ids = [str(r["account_id"]) for r in rows]
                    else:
                        clauses = [
                            "(owned_games_public IS NULL OR owned_games_public = TRUE)",
                            "owned_games_synced_at IS NULL",
                            "NOT (account_id_bucket BETWEEN @ex_min AND @ex_max)",
                        ]
                        if only_public_presence:
                            clauses.append("presence_public = TRUE")
                        elif skip_locked_private:
                            clauses.append("NOT (presence_public = FALSE AND is_plus = TRUE)")
                        params = [
                            bigquery.ScalarQueryParameter("ex_min", "INT64", bucket_min),
                            bigquery.ScalarQueryParameter("ex_max", "INT64", bucket_max),
                            bigquery.ScalarQueryParameter("limit", "INT64", w_limit),
                        ]
                        order_sql = (
                            "CASE WHEN presence_public = TRUE THEN 0 WHEN presence_public IS NULL THEN 1 ELSE 2 END ASC, "
                            "CASE WHEN primary_platform = 'PS5' THEN 0 WHEN primary_platform = 'PS4' THEN 1 ELSE 2 END ASC, "
                            "last_online_at DESC NULLS LAST, account_id_bucket ASC, account_id ASC"
                        )
                        rows = bq.query(
                            load_sql(
                                "account_candidates.sql",
                                state_tbl=state_tbl,
                                where_clause=" AND ".join(clauses),
                                order_sql=order_sql,
                            ),
                            job_config=bigquery.QueryJobConfig(query_parameters=params),
                            location=location,
                        ).result()
                        account_ids = [str(r["account_id"]) for r in rows]

                    if not account_ids:
                        break

                    for aid in account_ids:
                        if _exhausted():
                            break
                        lockout_start = None
                        probes = 0
                        while True:
                            try:
                                res, used_calls = fetch_owned_games(http, aid, max_pages=max_pages)
                                break
                            except PsnApiError as exc:
                                if exc.status_code != 429 or cooldown_seconds <= 0:
                                    raise
                                if lockout_start is None:
                                    lockout_start = clock_fn()
                                    logger.warning("[RATE_LIMIT] PSN /titles 429 at calls=%d; flushing %d players.", calls, len(buf))
                                    _flush()
                                probes += 1
                                if probes > max_cooldown_probes or _exhausted():
                                    raise
                                sleep_fn(cooldown_seconds)

                        calls += used_calls
                        processed += 1
                        public += int(res["is_public"])
                        private += int(not res["is_public"])
                        buf.append((res, datetime.now(timezone.utc)))
                        buf_games += len(res["games"])
                        if len(buf) >= flush_players or buf_games >= flush_rows:
                            _flush()

                    _flush()
                    if candidate_ids is not None or len(account_ids) < w_limit:
                        break
    except KeyboardInterrupt:
        interrupted = True
        logger.warning("Interrupted (Ctrl+C); flushing %d buffered players...", len(buf))
    except Exception as exc:
        if buf and not flush_failed:
            try:
                _flush()
            except Exception as f_exc:
                logger.error("Failed to flush owned games after error: %s", redact_secrets(str(f_exc), npsso))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="player_owned_games", sync_mode=mode.upper(),
            started_at=started_at, fetched=processed, inserted=games_appended, updated=state_updated,
            error_message=str(exc), secret=npsso, location=location,
        )
        raise
    finally:
        if buf and not flush_failed:
            _flush()

    record_run(
        bq, ds_id, run_id=run_id, pipeline_name="player_owned_games", sync_mode=mode.upper(),
        started_at=started_at, status="INTERRUPTED" if interrupted else "SUCCESS",
        fetched=processed, inserted=games_appended, updated=state_updated,
        secret=npsso, location=location,
    )
    logger.info(
        "player_owned_games %s: calls=%d processed=%d (pub=%d priv=%d) games=%d state=%d",
        "INTERRUPTED" if interrupted else "SUCCESS", calls, processed, public, private, games_appended, state_updated,
    )
    return {"calls": calls, "processed": processed, "games": games_appended, "state_updated": state_updated, "interrupted": interrupted}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sync PlayStation player played/owned-games snapshots into BigQuery.")
    parser.add_argument("--mode", choices=["panel", "sweep", "both"], default="panel")
    parser.add_argument("--bucket-min", type=int, default=0)
    parser.add_argument("--bucket-max", type=int, default=4)
    parser.add_argument("--refresh-stale-days", type=int, default=14)
    parser.add_argument("--only-public-presence", action="store_true", help="Only fetch accounts with presence_public = TRUE.")
    parser.add_argument("--include-locked-private", action="store_true", help="Include presence_public=FALSE & is_plus=TRUE accounts (~89%% 403).")
    parser.add_argument("--limit", "--max-players", dest="limit", type=int, default=100_000)
    parser.add_argument("--max-pages", type=int, default=1, help="Max 200-title pages per player (default: 1; 0 for unlimited).")
    parser.add_argument("--flush-players", type=int, default=250)
    parser.add_argument("--flush-rows", type=int, default=150_000)
    parser.add_argument("--max-calls", type=int, default=None)
    parser.add_argument("--max-minutes", type=float, default=None)
    parser.add_argument("--interval", type=float, default=3.0)
    parser.add_argument("--cooldown-seconds", type=float, default=300.0)
    parser.add_argument("--max-cooldown-probes", type=int, default=24)
    parser.add_argument("--account-ids", type=str, default=None, help="Comma-separated numeric PSN account IDs to sync explicitly.")
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    ids = [a.strip() for a in args.account_ids.split(",") if a.strip()] if args.account_ids else None
    res = run_owned_games_sync(
        mode=args.mode,
        bucket_min=args.bucket_min,
        bucket_max=args.bucket_max,
        refresh_stale_days=args.refresh_stale_days,
        only_public_presence=args.only_public_presence,
        skip_locked_private=not args.include_locked_private,
        limit=args.limit,
        max_pages=args.max_pages if args.max_pages > 0 else None,
        flush_players=args.flush_players,
        flush_rows=args.flush_rows,
        max_calls=args.max_calls,
        max_minutes=args.max_minutes,
        interval=args.interval,
        cooldown_seconds=args.cooldown_seconds,
        max_cooldown_probes=args.max_cooldown_probes,
        candidate_ids=ids,
        env_file=args.env_file,
    )
    return 130 if res["interrupted"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
