"""Resumable batched PlayStation player profiles + basicPresences sync (100 accounts/call)."""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from google.cloud import bigquery

from .bq import (
    bq_env,
    bucket_filter,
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
from .sync_details import parse_iso_ts

logger = logging.getLogger(__name__)

PROFILES_URL = "https://m.np.playstation.com/api/userProfile/v1/internal/users/profiles"
PRESENCES_URL = "https://m.np.playstation.com/api/userProfile/v1/internal/users/basicPresences"
BATCH_SIZE = 100

_PLAYERS_CORE_FIELDS = [
    bigquery.SchemaField("account_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("account_id_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("online_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("about_me", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("avatar_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("languages", "STRING", mode="REPEATED"),
    bigquery.SchemaField("is_plus", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_officially_verified", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("presence_public", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("availability", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("online_status", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("primary_platform", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("last_online_at", "TIMESTAMP", mode="NULLABLE"),
]

PLAYERS_BQ_SCHEMA = [
    *_PLAYERS_CORE_FIELDS,
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("last_synced_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

PLAYERS_STAGING_BQ_SCHEMA = [
    *_PLAYERS_CORE_FIELDS,
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
]


def _pick_avatar(avatars: list[dict[str, Any]] | None) -> str | None:
    if not avatars:
        return None
    by_size = {str(a.get("size") or "").lower(): a.get("url") for a in avatars if a.get("url")}
    return by_size.get("xl") or by_size.get("l") or next(iter(by_size.values()), None)


def parse_player_batch_item(account_id: str, profile: dict[str, Any], presence: dict[str, Any]) -> dict[str, Any]:
    """Merge one positional `(profile, basicPresence)` pair into a typed `players` row."""
    aid = str(account_id).strip()
    ppi = presence.get("primaryPlatformInfo") or {}
    # Sony returns lowercase "ps4" vs uppercase "PS5"; normalize to uppercase.
    raw_platform = (ppi.get("platform") or "").strip().upper() or None
    about_me = (profile.get("aboutMe") or "").strip() or None
    return {
        "account_id": aid,
        "account_id_bucket": compute_account_bucket(aid),
        "online_id": profile.get("onlineId") or None,
        "about_me": about_me,
        "avatar_url": _pick_avatar(profile.get("avatars")),
        "languages": [str(lang) for lang in (profile.get("languages") or []) if lang],
        "is_plus": bool(profile["isPlus"]) if "isPlus" in profile else None,
        "is_officially_verified": bool(profile["isOfficiallyVerified"]) if "isOfficiallyVerified" in profile else None,
        "presence_public": bool(presence),
        "availability": presence.get("availability") or None,
        "online_status": ppi.get("onlineStatus") or None,
        "primary_platform": raw_platform,
        "last_online_at": parse_iso_ts(ppi.get("lastOnlineDate") or presence.get("lastAvailableDate")),
    }


def fetch_players_batch(http: PsnHttpClient, account_ids: list[str]) -> list[dict[str, Any]]:
    """Fetch up to 100 profiles + basicPresences in 2 API calls; both responses align positionally."""
    unique_ids = list(dict.fromkeys(str(a).strip() for a in account_ids if str(a).strip()))
    if not unique_ids:
        return []
    ids_param = ",".join(unique_ids)
    profiles = (http.get_json(PROFILES_URL, params={"accountIds": ids_param}) or {}).get("profiles") or []
    presences = (http.get_json(PRESENCES_URL, params={"accountIds": ids_param, "type": "primary"}) or {}).get("basicPresences") or []
    if len(profiles) != len(unique_ids) or len(presences) != len(unique_ids):
        raise PsnApiError(
            f"Positional batch mismatch for {len(unique_ids)} accountIds: "
            f"profiles={len(profiles)}, basicPresences={len(presences)}"
        )
    return [parse_player_batch_item(aid, prof or {}, pres or {}) for aid, prof, pres in zip(unique_ids, profiles, presences)]


def run_players_sync(
    *,
    limit: int = 2_000_000,
    bucket: int | None = None,
    bucket_min: int | None = None,
    bucket_max: int | None = None,
    refresh_stale_days: int | None = None,
    flush_size: int = 10_000,
    max_calls: int | None = None,
    max_minutes: float | None = None,
    # userProfile/v1 enforces 300 req / 15 min (3.0s/call); 3.1s stays cleanly under the wall.
    interval: float = 3.1,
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
    state_tbl = f"{ds_id}.player_sync_state"
    players_tbl = f"{ds_id}.players"
    staging_tbl = f"{project}.{staging}.players_staging"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id)
    ensure_player_sync_state(bq, ds_id, location)
    ensure_table(bq, players_tbl, PLAYERS_BQ_SCHEMA, clustering_fields=["account_id_bucket", "account_id"])

    run_id = uuid.uuid4().hex[:12]
    started_at = datetime.now(timezone.utc)
    start_clock = clock_fn()
    max_seconds = max_minutes * 60.0 if max_minutes is not None else None
    sync_mode = "REFRESH_STALE" if refresh_stale_days is not None else "UNSYNCED_PLAYERS"
    effective_limit = min(limit, max(1, max_calls // 2) * BATCH_SIZE) if max_calls is not None else limit
    wave_size = max(flush_size, 100_000)

    calls = processed = pres_pub = ps5_cnt = ps4_cnt = plus_cnt = merged = 0
    interrupted = flush_failed = False
    buf: list[dict[str, Any]] = []

    def _exhausted() -> bool:
        return (
            processed >= effective_limit
            or (max_calls is not None and calls >= max_calls)
            or (max_seconds is not None and (clock_fn() - start_clock) >= max_seconds)
        )

    def _flush() -> None:
        nonlocal merged, flush_failed
        if not buf:
            return
        try:
            synced_at = datetime.now(timezone.utc)
            buckets = sorted({r["account_id_bucket"] for r in buf})
            bf = bucket_filter("T", buckets)
            deduped = [{**r, "synced_at": synced_at} for r in {r["account_id"]: r for r in buf}.values()]
            load_rows_parquet(bq, staging_tbl, deduped, PLAYERS_STAGING_BQ_SCHEMA, location=location)

            m_job = bq.query(
                load_sql("players_merge.sql", players_tbl=players_tbl, staging_tbl=staging_tbl, bucket_filter=bf),
                location=location,
            )
            m_job.result()
            merged += int(m_job.num_dml_affected_rows or 0)

            bq.query(
                load_sql("players_state_merge.sql", state_tbl=state_tbl, staging_tbl=staging_tbl, bucket_filter=bf),
                location=location,
            ).result()
            logger.info(
                "Flushed %d players across %d bucket(s) | total=%d pres_pub=%d (PS5=%d PS4=%d) plus=%d calls=%d",
                len(deduped), len(buckets), processed, pres_pub, ps5_cnt, ps4_cnt, plus_cnt, calls,
            )
            buf.clear()
        except BaseException:
            flush_failed = True
            raise

    short_retries = 2 if cooldown_seconds > 0 else 5
    try:
        with PsnHttpClient(npsso, country=country, language=language, min_interval_seconds=interval, max_retries=short_retries) as http:
            while not _exhausted():
                rem = effective_limit - processed
                if max_calls is not None:
                    rem = min(rem, max(0, (max_calls - calls) // 2) * BATCH_SIZE)
                w_limit = min(wave_size, rem)
                if w_limit <= 0:
                    break

                if candidate_ids is not None:
                    account_ids = list(dict.fromkeys(str(a).strip() for a in candidate_ids if str(a).strip()))[:effective_limit]
                else:
                    params = [bigquery.ScalarQueryParameter("limit", "INT64", w_limit)]
                    if refresh_stale_days is not None:
                        clauses = ["profile_synced_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @stale_days DAY)"]
                        params.append(bigquery.ScalarQueryParameter("stale_days", "INT64", refresh_stale_days))
                        order_sql = "account_id_bucket ASC, profile_synced_at ASC, account_id ASC"
                    else:
                        clauses = ["profile_synced_at IS NULL"]
                        order_sql = "account_id_bucket ASC, account_id ASC"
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
                        load_sql("account_candidates.sql", state_tbl=state_tbl, where_clause=" AND ".join(clauses), order_sql=order_sql),
                        job_config=bigquery.QueryJobConfig(query_parameters=params),
                        location=location,
                    ).result()
                    account_ids = [str(r["account_id"]) for r in rows]

                if not account_ids:
                    break

                for start in range(0, len(account_ids), BATCH_SIZE):
                    if _exhausted():
                        break
                    chunk = account_ids[start : start + BATCH_SIZE]
                    lockout_start = None
                    probes = 0
                    while True:
                        try:
                            batch_rows = fetch_players_batch(http, chunk)
                            break
                        except PsnApiError as exc:
                            if exc.status_code != 429 or cooldown_seconds <= 0:
                                raise
                            if lockout_start is None:
                                lockout_start = clock_fn()
                                logger.warning("[RATE_LIMIT] PSN profiles/presences 429 at calls=%d; flushing %d players.", calls, len(buf))
                                _flush()
                            probes += 1
                            if probes > max_cooldown_probes or _exhausted():
                                raise
                            sleep_fn(cooldown_seconds)

                    calls += 2
                    for row in batch_rows:
                        buf.append(row)
                        processed += 1
                        pres_pub += int(row["presence_public"])
                        ps5_cnt += int(row["primary_platform"] == "PS5")
                        ps4_cnt += int(row["primary_platform"] == "PS4")
                        plus_cnt += int(bool(row["is_plus"]))

                    if len(buf) >= flush_size:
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
                logger.error("Failed to flush players after error: %s", redact_secrets(str(f_exc), npsso))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="players", sync_mode=sync_mode,
            started_at=started_at, fetched=processed, updated=merged,
            error_message=str(exc), secret=npsso, location=location,
        )
        raise
    finally:
        if buf and not flush_failed:
            _flush()

    record_run(
        bq, ds_id, run_id=run_id, pipeline_name="players", sync_mode=sync_mode,
        started_at=started_at, status="INTERRUPTED" if interrupted else "SUCCESS",
        fetched=processed, updated=merged, secret=npsso, location=location,
    )
    logger.info(
        "players %s: calls=%d processed=%d pres_pub=%d (PS5=%d PS4=%d) plus=%d merged=%d",
        "INTERRUPTED" if interrupted else "SUCCESS", calls, processed, pres_pub, ps5_cnt, ps4_cnt, plus_cnt, merged,
    )
    return {"calls": calls, "processed": processed, "pres_pub": pres_pub, "ps5": ps5_cnt, "merged": merged, "interrupted": interrupted}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Batch-sync PlayStation player profiles and basicPresences (100/call).")
    parser.add_argument("--limit", "--max-players", dest="limit", type=int, default=2_000_000)
    parser.add_argument("--bucket", type=int, default=None)
    parser.add_argument("--bucket-min", type=int, default=None)
    parser.add_argument("--bucket-max", type=int, default=None)
    parser.add_argument("--refresh-stale-days", type=int, default=None)
    parser.add_argument("--flush-size", type=int, default=10_000)
    parser.add_argument("--max-calls", type=int, default=None)
    parser.add_argument("--max-minutes", type=float, default=None)
    parser.add_argument("--interval", type=float, default=3.1)
    parser.add_argument("--cooldown-seconds", type=float, default=300.0)
    parser.add_argument("--max-cooldown-probes", type=int, default=12)
    parser.add_argument("--account-ids", type=str, default=None)
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    ids = [a.strip() for a in args.account_ids.split(",") if a.strip()] if args.account_ids else None
    res = run_players_sync(
        limit=args.limit,
        bucket=args.bucket,
        bucket_min=args.bucket_min,
        bucket_max=args.bucket_max,
        refresh_stale_days=args.refresh_stale_days,
        flush_size=args.flush_size,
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
