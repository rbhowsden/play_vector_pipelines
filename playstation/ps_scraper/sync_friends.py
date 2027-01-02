"""Resumable PlayStation player friends-list crawl + player_sync_state seeding into BigQuery."""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from google.cloud import bigquery
from psnawp_api.core.psnawp_exceptions import PSNAWPForbiddenError, PSNAWPNotFoundError
from psnawp_api.models.search import SearchDomain

from .bq import (
    NUM_ACCOUNT_BUCKETS,
    bq_env,
    bucket_filter,
    bucket_range_partitioning,
    compute_account_bucket,
    ensure_datasets,
    ensure_pipeline_runs,
    ensure_player_sync_state,
    ensure_table,
    load_rows_parquet,
    load_sql,
    record_run,
    safe_record_failed_run,
)
from .http_client import PsnApiError, PsnHttpClient, load_npsso, redact_secrets

logger = logging.getLogger(__name__)

FRIENDS_URL = "https://m.np.playstation.com/api/userProfile/v1/internal/users/{account_id}/friends"

PLAYER_FRIENDS_BQ_SCHEMA = [
    bigquery.SchemaField("account_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("account_id_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("friend_account_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("last_synced_at", "TIMESTAMP", mode="REQUIRED"),
]

PLAYER_FRIENDS_STAGING_BQ_SCHEMA = [
    *PLAYER_FRIENDS_BQ_SCHEMA[:-2],
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
]

PLAYER_FRIENDS_STATE_STAGING_BQ_SCHEMA = [
    bigquery.SchemaField("account_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("account_id_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("friends_public", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
]

PLAYER_SEED_STAGING_BQ_SCHEMA = [
    bigquery.SchemaField("account_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("account_id_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("online_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("source", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
]


def fetch_friend_list(
    http: PsnHttpClient,
    account_id: str,
    *,
    page_size: int = 1000,
) -> tuple[bool, list[dict], int]:
    """Fetch a PSN user's friends list. Returns `(is_public, edges, api_calls)`. 403/404 = private."""
    aid = str(account_id).strip()
    bkt = compute_account_bucket(aid)
    seen: set[str] = set()
    edges: list[dict] = []
    offset = 0
    calls = 0

    while True:
        calls += 1
        try:
            payload = http.get_json(
                FRIENDS_URL.format(account_id=aid),
                params={"limit": min(1000, page_size), "offset": offset},
            )
        except (PSNAWPForbiddenError, PSNAWPNotFoundError):
            return False, [], calls

        batch = payload.get("friends") or []
        for fid in batch:
            fsid = str(fid).strip()
            if fsid and fsid not in seen:
                seen.add(fsid)
                edges.append({"account_id": aid, "account_id_bucket": bkt, "friend_account_id": fsid})

        next_offset = payload.get("nextOffset")
        total = payload.get("totalItemCount")
        if not batch or next_offset is None or int(next_offset) <= offset:
            break
        if total is not None and len(seen) >= int(total):
            break
        offset = int(next_offset)

    return True, edges, calls


def _seed_accounts(
    bq: bigquery.Client,
    state_tbl: str,
    seed_stg: str,
    rows: list[dict],
    location: str,
) -> int:
    if not rows:
        return 0
    deduped = list({r["account_id"]: r for r in rows}.values())
    buckets = sorted({r["account_id_bucket"] for r in deduped})
    load_rows_parquet(bq, seed_stg, deduped, PLAYER_SEED_STAGING_BQ_SCHEMA, location=location)
    job = bq.query(
        load_sql("players_seed_merge.sql", state_tbl=state_tbl, staging_tbl=seed_stg, bucket_filter=bucket_filter("T", buckets)),
        location=location,
    )
    job.result()
    return int(job.num_dml_affected_rows or 0)


def run_friends_sync(
    *,
    seed_from_friends: bool = False,
    seed_search_queries: list[str] | None = None,
    seed_search_limit: int = 100,
    seed_online_ids: list[str] | None = None,
    seed_only: bool = False,
    limit: int = 50_000,
    bucket: int | None = None,
    bucket_min: int | None = None,
    bucket_max: int | None = None,
    flush_players: int = 250,
    flush_edges: int = 100_000,
    max_calls: int | None = None,
    max_minutes: float | None = None,
    interval: float = 3.0,
    max_retries: int = 2,
    cooldown_seconds: float = 300.0,
    max_cooldown_probes: int = 12,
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
    stg_id = f"{project}.{staging}"
    state_tbl = f"{ds_id}.player_sync_state"
    friends_tbl = f"{ds_id}.player_friends"
    edges_stg = f"{stg_id}.player_friends_staging"
    state_stg = f"{stg_id}.player_friends_state_staging"
    seed_stg = f"{stg_id}.player_seed_staging"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id)
    ensure_player_sync_state(bq, ds_id, location)
    ensure_table(
        bq,
        friends_tbl,
        PLAYER_FRIENDS_BQ_SCHEMA,
        range_partitioning=bucket_range_partitioning(),
        clustering_fields=["account_id", "friend_account_id"],
    )

    run_id = uuid.uuid4().hex[:12]
    started_at = datetime.now(timezone.utc)
    start_clock = clock_fn()
    max_seconds = max_minutes * 60.0 if max_minutes is not None else None
    sync_mode = "SEED_ONLY" if seed_only else (f"BUCKET_{bucket}" if bucket is not None else "UNSYNCED_FRIENDS")
    effective_limit = min(limit, max_calls) if max_calls is not None else limit
    wave_size = max(flush_players, 5_000)

    seeded = calls = processed = public = private = edges_merged = state_updated = rate_hits = 0
    interrupted = flush_failed = False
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
                edge_buckets = sorted({e["account_id_bucket"] for e in buf_edges})
                deduped_edges = [
                    {**e, "synced_at": now_ts}
                    for e in {(e["account_id"], e["friend_account_id"]): e for e in buf_edges}.values()
                ]
                load_rows_parquet(bq, edges_stg, deduped_edges, PLAYER_FRIENDS_STAGING_BQ_SCHEMA, location=location)
                e_job = bq.query(
                    load_sql("friends_merge.sql", friends_tbl=friends_tbl, staging_tbl=edges_stg, bucket_filter=bucket_filter("T", edge_buckets)),
                    location=location,
                )
                e_job.result()
                edges_merged += int(e_job.num_dml_affected_rows or 0)

            st_buckets = sorted({compute_account_bucket(aid) for aid, _ in buf_states})
            deduped_states = [
                {"account_id": aid, "account_id_bucket": compute_account_bucket(aid), "friends_public": pub, "synced_at": now_ts}
                for aid, pub in {aid: pub for aid, pub in buf_states}.items()
            ]
            load_rows_parquet(bq, state_stg, deduped_states, PLAYER_FRIENDS_STATE_STAGING_BQ_SCHEMA, location=location)
            s_job = bq.query(
                load_sql("friends_state_merge.sql", state_tbl=state_tbl, staging_tbl=state_stg, bucket_filter=bucket_filter("T", st_buckets)),
                location=location,
            )
            s_job.result()
            state_updated += int(s_job.num_dml_affected_rows or 0)
            logger.info("Flushed %d players (%d edges) across %d bucket(s)", len(buf_states), len(buf_edges), len(st_buckets))
            buf_states.clear()
            buf_edges.clear()
        except BaseException:
            flush_failed = True
            raise

    try:
        if seed_from_friends:
            job = bq.query(
                load_sql("players_seed_friends.sql", state_tbl=state_tbl, friends_tbl=friends_tbl, num_buckets=NUM_ACCOUNT_BUCKETS),
                location=location,
            )
            job.result()
            n = int(job.num_dml_affected_rows or 0)
            seeded += n
            logger.info("Seeded %d account(s) from player_friends", n)

        with PsnHttpClient(npsso, country=country, language=language, min_interval_seconds=interval, max_retries=max_retries) as http:
            if seed_search_queries:
                seed_rows: list[dict] = []
                now_ts = datetime.now(timezone.utc)
                for query in seed_search_queries:
                    for item in http.psnawp.search(query, SearchDomain.USERS, limit=seed_search_limit):
                        res = item.get("result") or {}
                        aid = res.get("accountId")
                        if not aid:
                            continue
                        aid_str = str(aid).strip()
                        seed_rows.append({
                            "account_id": aid_str,
                            "account_id_bucket": compute_account_bucket(aid_str),
                            "online_id": res.get("onlineId"),
                            "source": "search",
                            "synced_at": now_ts,
                        })
                n = _seed_accounts(bq, state_tbl, seed_stg, seed_rows, location)
                seeded += n
                logger.info("Seeded %d account(s) from %d search query(s)", n, len(seed_search_queries))

            if seed_online_ids:
                seed_rows = []
                now_ts = datetime.now(timezone.utc)
                for oid in seed_online_ids:
                    try:
                        user = http.psnawp.user(online_id=oid)
                        aid_str = str(user.account_id).strip()
                        seed_rows.append({
                            "account_id": aid_str,
                            "account_id_bucket": compute_account_bucket(aid_str),
                            "online_id": user.online_id,
                            "source": "online_id",
                            "synced_at": now_ts,
                        })
                    except PSNAWPNotFoundError:
                        logger.warning("Online ID %r not found; skipping seed", oid)
                n = _seed_accounts(bq, state_tbl, seed_stg, seed_rows, location)
                seeded += n
                logger.info("Seeded %d account(s) from online IDs", n)

            if seed_only:
                record_run(
                    bq, ds_id, run_id=run_id, pipeline_name="player_friends", sync_mode=sync_mode,
                    started_at=started_at, status="SUCCESS", fetched=seeded, inserted=seeded,
                    secret=npsso, location=location,
                )
                return {"seeded": seeded, "calls": 0, "processed": 0, "edges": 0, "state_updated": 0, "rate_limit_hits": 0, "interrupted": False}

            while not _exhausted():
                w_limit = min(wave_size, effective_limit - processed)
                if w_limit <= 0:
                    break

                if candidate_ids is not None:
                    account_ids = list(dict.fromkeys(str(a).strip() for a in candidate_ids if str(a).strip()))[:effective_limit]
                else:
                    clauses = ["friends_synced_at IS NULL"]
                    params = [bigquery.ScalarQueryParameter("limit", "INT64", w_limit)]
                    if bucket is not None:
                        clauses.append("account_id_bucket = @bucket")
                        params.append(bigquery.ScalarQueryParameter("bucket", "INT64", bucket))
                    else:
                        if bucket_min is not None:
                            clauses.append("account_id_bucket >= @bucket_min")
                            params.append(bigquery.ScalarQueryParameter("bucket_min", "INT64", bucket_min))
                        if bucket_max is not None:
                            clauses.append("account_id_bucket <= @bucket_max")
                            params.append(bigquery.ScalarQueryParameter("bucket_max", "INT64", bucket_max))
                    rows = bq.query(
                        load_sql(
                            "account_candidates.sql",
                            state_tbl=state_tbl,
                            where_clause=" AND ".join(clauses),
                            order_sql="account_id_bucket ASC, first_seen_at ASC, account_id ASC",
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
                            is_pub, edges, used_calls = fetch_friend_list(http, aid)
                            break
                        except PsnApiError as exc:
                            if exc.status_code != 429 or cooldown_seconds <= 0:
                                raise
                            rate_hits += 1
                            if lockout_start is None:
                                lockout_start = clock_fn()
                                logger.warning("[RATE_LIMIT] PSN /friends 429 at calls=%d; flushing %d players.", calls, len(buf_states))
                                _flush()
                            probes += 1
                            if probes > max_cooldown_probes or _exhausted():
                                raise
                            sleep_fn(cooldown_seconds)

                    calls += used_calls
                    processed += 1
                    public += int(is_pub)
                    private += int(not is_pub)
                    buf_states.append((aid, is_pub))
                    if is_pub:
                        buf_edges.extend(edges)
                    if len(buf_states) >= flush_players or len(buf_edges) >= flush_edges:
                        _flush()

                _flush()
                if candidate_ids is not None or len(account_ids) < w_limit:
                    break
    except KeyboardInterrupt:
        interrupted = True
        logger.warning("Interrupted (Ctrl+C); flushing %d buffered players...", len(buf_states))
    except Exception as exc:
        if buf_states and not flush_failed:
            try:
                _flush()
            except Exception as f_exc:
                logger.error("Failed to flush friends after error: %s", redact_secrets(str(f_exc), npsso))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="player_friends", sync_mode=sync_mode,
            started_at=started_at, fetched=processed, inserted=edges_merged, updated=state_updated,
            error_message=str(exc), secret=npsso, location=location,
        )
        raise
    finally:
        if buf_states and not flush_failed:
            _flush()

    record_run(
        bq, ds_id, run_id=run_id, pipeline_name="player_friends", sync_mode=sync_mode,
        started_at=started_at, status="INTERRUPTED" if interrupted else "SUCCESS",
        fetched=processed, inserted=edges_merged, updated=state_updated,
        secret=npsso, location=location,
    )
    logger.info(
        "player_friends %s: seeded=%d calls=%d processed=%d (pub=%d priv=%d) edges=%d state=%d 429s=%d",
        "INTERRUPTED" if interrupted else "SUCCESS", seeded, calls, processed, public, private, edges_merged, state_updated, rate_hits,
    )
    return {
        "seeded": seeded, "calls": calls, "processed": processed, "edges": edges_merged,
        "state_updated": state_updated, "rate_limit_hits": rate_hits, "interrupted": interrupted,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Seed player_sync_state and crawl PlayStation player friend lists.")
    parser.add_argument("--seed-from-friends", action="store_true", help="Snowball friend_account_ids from player_friends into player_sync_state.")
    parser.add_argument("--seed-search", type=str, default=None, help="Comma-separated PSN user search queries to seed player_sync_state.")
    parser.add_argument("--seed-search-limit", type=int, default=100)
    parser.add_argument("--seed-online-ids", type=str, default=None, help="Comma-separated PSN online IDs to resolve and seed.")
    parser.add_argument("--seed-only", action="store_true")
    parser.add_argument("--limit", "--max-players", dest="limit", type=int, default=50_000)
    parser.add_argument("--bucket", type=int, default=None)
    parser.add_argument("--bucket-min", type=int, default=None)
    parser.add_argument("--bucket-max", type=int, default=None)
    parser.add_argument("--flush-players", type=int, default=250)
    parser.add_argument("--flush-edges", type=int, default=100_000)
    parser.add_argument("--max-calls", type=int, default=None)
    parser.add_argument("--max-minutes", type=float, default=None)
    parser.add_argument("--interval", type=float, default=3.0)
    parser.add_argument("--max-retries", type=int, default=2)
    parser.add_argument("--cooldown-seconds", type=float, default=300.0)
    parser.add_argument("--max-cooldown-probes", type=int, default=12)
    parser.add_argument("--account-ids", type=str, default=None, help="Comma-separated numeric PSN account IDs to sync explicitly.")
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    queries = [q.strip() for q in args.seed_search.split(",") if q.strip()] if args.seed_search else None
    online_ids = [o.strip() for o in args.seed_online_ids.split(",") if o.strip()] if args.seed_online_ids else None
    ids = [a.strip() for a in args.account_ids.split(",") if a.strip()] if args.account_ids else None

    res = run_friends_sync(
        seed_from_friends=args.seed_from_friends,
        seed_search_queries=queries,
        seed_search_limit=args.seed_search_limit,
        seed_online_ids=online_ids,
        seed_only=args.seed_only,
        limit=args.limit,
        bucket=args.bucket,
        bucket_min=args.bucket_min,
        bucket_max=args.bucket_max,
        flush_players=args.flush_players,
        flush_edges=args.flush_edges,
        max_calls=args.max_calls,
        max_minutes=args.max_minutes,
        interval=args.interval,
        max_retries=args.max_retries,
        cooldown_seconds=args.cooldown_seconds,
        max_cooldown_probes=args.max_cooldown_probes,
        candidate_ids=ids,
        env_file=args.env_file,
    )
    return 130 if res["interrupted"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
