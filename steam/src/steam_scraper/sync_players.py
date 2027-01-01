"""Resumable Steam player summaries sync orchestrator and CLI.

Supports daily BigQuery-native seeding (`--seed-from-reviews`, `--seed-from-friends`)
into `player_sync_state`, then batch-fetches unsynced players (100 Steam IDs per
`ISteamUser/GetPlayerSummaries/v2` call), updates `steam_players` + `player_sync_state`,
and logs visibility/profile transitions into `steam_players_history`.
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from .bq_players_store import (
    BigQueryPlayersStore,
    PlayerSnapshotRow,
    snapshot_for_missing_player,
    snapshot_from_summary,
)
from .bq_store import BigQueryAppStore, PipelineRunRecord
from .config import Settings
from .http_client import SteamHttpClient, redact_secrets
from .players import MAX_SUMMARIES_PER_CALL, PlayersClient

logger = logging.getLogger(__name__)

PIPELINE_NAME = "player_summaries"
DEFAULT_PLAYER_LIMIT = 100_000
DEFAULT_FLUSH_SIZE = 10_000
DEFAULT_WAVE_SIZE = 100_000
DEFAULT_INTERVAL_SECONDS = 0.5
DEFAULT_MAX_RETRIES = 7
DEFAULT_BASE_BACKOFF_SECONDS = 3.0


@dataclass(frozen=True)
class PlayersSyncResult:
    """Summary returned by a player summaries sync execution."""

    run_id: str
    seeded_from_reviews: int
    seeded_from_friends: int
    candidates_fetched: int
    api_calls: int
    players_processed: int
    public_players: int
    private_players: int
    missing_players: int
    players_merged: int
    history_rows_inserted: int
    interrupted: bool
    dry_run: bool


def sync_player_summaries(
    *,
    players_client: PlayersClient | None,
    players_store: BigQueryPlayersStore | None,
    app_store: BigQueryAppStore | None = None,
    candidate_ids: list[str] | None = None,
    seed_from_reviews: bool = False,
    seed_from_friends: bool = False,
    seed_only: bool = False,
    limit: int = DEFAULT_PLAYER_LIMIT,
    min_reviews: int = 0,
    active_days: int | None = None,
    source: str | None = None,
    bucket: int | None = None,
    group_by_bucket: bool = False,
    refresh_stale_days: int | None = None,
    batch_size: int = MAX_SUMMARIES_PER_CALL,
    flush_size: int = DEFAULT_FLUSH_SIZE,
    wave_size: int | None = None,
    max_calls: int | None = None,
    max_minutes: float | None = None,
    dry_run: bool = False,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    clock_fn: Callable[[], float] = time.monotonic,
) -> PlayersSyncResult:
    """Seed `player_sync_state` (optional) and batch-fetch player summaries (100/call)."""
    if not (1 <= batch_size <= MAX_SUMMARIES_PER_CALL):
        raise ValueError(f"batch_size must be between 1 and {MAX_SUMMARIES_PER_CALL}")
    if flush_size < 1:
        raise ValueError("flush_size must be >= 1")
    if not dry_run and players_store is None:
        raise ValueError("players_store is required unless dry_run=True")
    if not seed_only and players_client is None:
        raise ValueError("players_client is required unless seed_only=True")

    run_id = uuid.uuid4().hex[:12]
    started_at = now_fn()
    start_clock = clock_fn()
    max_seconds = max_minutes * 60.0 if max_minutes is not None else None

    if players_store is not None and not dry_run:
        players_store.ensure_tables()
    if app_store is not None and not dry_run:
        app_store.ensure_tables()

    seeded_reviews = 0
    seeded_friends = 0
    if players_store is not None and not dry_run:
        if seed_from_reviews:
            seeded_reviews = players_store.seed_from_reviews()
            logger.info("Seeded player_sync_state from steam_reviews (affected=%d)", seeded_reviews)
        if seed_from_friends:
            seeded_friends = players_store.seed_from_friends()
            logger.info(
                "Seeded player_sync_state from steam_player_friends (affected=%d)",
                seeded_friends,
            )

    if seed_only:
        finished_at = now_fn()
        if app_store is not None and not dry_run:
            app_store.record_run(
                PipelineRunRecord(
                    run_id=run_id,
                    pipeline_name=PIPELINE_NAME,
                    sync_mode="seed_only",
                    started_at=started_at,
                    finished_at=finished_at,
                    status="success",
                    if_modified_since_unix=None,
                    watermark_unix=None,
                    apps_fetched=seeded_reviews + seeded_friends,
                    apps_inserted=seeded_reviews + seeded_friends,
                    apps_updated=0,
                    error_message=None,
                )
            )
        return PlayersSyncResult(
            run_id=run_id,
            seeded_from_reviews=seeded_reviews,
            seeded_from_friends=seeded_friends,
            candidates_fetched=0,
            api_calls=0,
            players_processed=0,
            public_players=0,
            private_players=0,
            missing_players=0,
            players_merged=0,
            history_rows_inserted=0,
            interrupted=False,
            dry_run=dry_run,
        )

    effective_limit = limit
    if max_calls is not None:
        effective_limit = min(effective_limit, max_calls * batch_size)
    effective_wave_size = max(flush_size, wave_size or DEFAULT_WAVE_SIZE)

    candidates_fetched = 0
    api_calls = 0
    players_processed = 0
    public_players = 0
    private_players = 0
    missing_players = 0
    players_merged = 0
    history_rows_inserted = 0
    interrupted = False
    flush_failed = False
    buffer: list[PlayerSnapshotRow] = []

    budget_stop_logged = False

    def _budget_exhausted() -> bool:
        nonlocal budget_stop_logged
        if players_processed >= effective_limit:
            return True
        if max_calls is not None and api_calls >= max_calls:
            if not budget_stop_logged:
                logger.info("Reached --max-calls=%d; stopping cleanly.", max_calls)
                budget_stop_logged = True
            return True
        if max_seconds is not None and (clock_fn() - start_clock) >= max_seconds:
            if not budget_stop_logged:
                logger.info("Reached --max-minutes=%.1f; stopping cleanly.", max_minutes)
                budget_stop_logged = True
            return True
        return False

    def _flush() -> None:
        nonlocal players_merged, history_rows_inserted, flush_failed
        if not buffer:
            return
        if dry_run or players_store is None:
            logger.info("[DRY RUN] Would flush %d player summaries to BigQuery", len(buffer))
            buffer.clear()
            return
        try:
            stats = players_store.flush_players_batch(buffer, synced_at=now_fn())
        except BaseException:
            flush_failed = True
            raise
        players_merged += stats.players_merged
        history_rows_inserted += stats.history_rows_inserted
        elapsed_s = max(0.001, clock_fn() - start_clock)
        rate = api_calls / elapsed_s
        pacing = getattr(getattr(players_client, "_http", None), "current_interval_seconds", None)
        pacing_str = f" | pacing={pacing:.2f}s" if isinstance(pacing, (int, float)) else ""
        logger.info(
            "Flushed %d players across %d bucket(s) (merged=%d, history=%d, state=%d | elapsed=%.1fm | calls=%d (%.2f/s)%s | total=%d, public=%d, private=%d, missing=%d)",
            stats.staged_rows,
            stats.buckets_touched,
            stats.players_merged,
            stats.history_rows_inserted,
            stats.sync_state_updated,
            elapsed_s / 60.0,
            api_calls,
            rate,
            pacing_str,
            players_processed,
            public_players,
            private_players,
            missing_players,
        )
        buffer.clear()

    def _record_run(*, status: str, error_message: str | None = None) -> None:
        if app_store is None or dry_run:
            return
        app_store.record_run(
            PipelineRunRecord(
                run_id=run_id,
                pipeline_name=PIPELINE_NAME,
                sync_mode="refresh_stale" if refresh_stale_days is not None else "unsynced_players",
                started_at=started_at,
                finished_at=now_fn(),
                status=status,
                if_modified_since_unix=None,
                watermark_unix=None,
                apps_fetched=players_processed,
                apps_inserted=history_rows_inserted,
                apps_updated=players_merged,
                error_message=error_message,
            )
        )

    assert players_client is not None
    wave_num = 0
    try:
        while not _budget_exhausted():
            wave_num += 1
            remaining_players = effective_limit - players_processed
            if max_calls is not None:
                remaining_players = min(remaining_players, (max_calls - api_calls) * batch_size)
            wave_limit = min(effective_wave_size, remaining_players)
            if wave_limit <= 0:
                break

            if candidate_ids is not None:
                steamids = list(dict.fromkeys(str(s).strip() for s in candidate_ids if str(s).strip()))
                steamids = steamids[:effective_limit]
            else:
                assert players_store is not None
                if refresh_stale_days is not None:
                    steamids = players_store.fetch_stale_player_ids(
                        stale_days=refresh_stale_days,
                        limit=wave_limit,
                        bucket=bucket,
                    )
                    logger.info(
                        "Wave %d: loaded %d stale player IDs (>%d days old, bucket=%s) from player_sync_state",
                        wave_num,
                        len(steamids),
                        refresh_stale_days,
                        bucket if bucket is not None else "all",
                    )
                else:
                    steamids = players_store.fetch_unsynced_player_ids(
                        limit=wave_limit,
                        min_reviews=min_reviews,
                        active_days=active_days,
                        source=source,
                        bucket=bucket,
                        group_by_bucket=group_by_bucket,
                    )
                    logger.info(
                        "Wave %d: loaded %d unsynced player IDs by recency (active_days=%s, min_reviews=%d, source=%s, bucket=%s, group_by_bucket=%s)",
                        wave_num,
                        len(steamids),
                        active_days if active_days is not None else "all",
                        min_reviews,
                        source or "any",
                        bucket if bucket is not None else "all",
                        group_by_bucket,
                    )

            if not steamids:
                break
            candidates_fetched += len(steamids)

            for start in range(0, len(steamids), batch_size):
                if _budget_exhausted():
                    break

                chunk = steamids[start : start + batch_size]
                summaries = players_client.fetch_player_summaries(chunk, batch_size=batch_size)
                api_calls += 1

                returned_by_id = {rec.steamid: rec for rec in summaries}
                for sid in chunk:
                    rec = returned_by_id.get(sid)
                    if rec is None:
                        buffer.append(snapshot_for_missing_player(sid))
                        missing_players += 1
                    else:
                        buffer.append(snapshot_from_summary(rec))
                        if rec.is_profile_public:
                            public_players += 1
                        else:
                            private_players += 1
                    players_processed += 1

                if len(buffer) >= flush_size:
                    _flush()

            # Flush wave remainder before querying the next wave so synced IDs aren't re-fetched.
            if buffer:
                _flush()

            if candidate_ids is not None or dry_run or len(steamids) < wave_limit:
                break
    except KeyboardInterrupt:
        interrupted = True
        logger.warning(
            "Interrupted (Ctrl+C). Flushing %d buffered players before exiting...",
            len(buffer),
        )
    except Exception as exc:
        if buffer and not flush_failed:
            try:
                _flush()
            except Exception as flush_exc:
                logger.error("Failed to flush buffered players after error: %s", redact_secrets(str(flush_exc)))
        try:
            _record_run(status="failed", error_message=redact_secrets(str(exc))[:1000])
        except Exception as rec_exc:
            logger.error("Failed to record failed pipeline run: %s", redact_secrets(str(rec_exc)))
        raise
    finally:
        if buffer and not flush_failed:
            _flush()

    _record_run(status="interrupted" if interrupted else "success")

    return PlayersSyncResult(
        run_id=run_id,
        seeded_from_reviews=seeded_reviews,
        seeded_from_friends=seeded_friends,
        candidates_fetched=candidates_fetched,
        api_calls=api_calls,
        players_processed=players_processed,
        public_players=public_players,
        private_players=private_players,
        missing_players=missing_players,
        players_merged=players_merged,
        history_rows_inserted=history_rows_inserted,
        interrupted=interrupted,
        dry_run=dry_run,
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Seed player_sync_state and batch-sync Steam player summaries (100 IDs/call)."
    )
    parser.add_argument(
        "--seed-from-reviews",
        action="store_true",
        help="Run BigQuery MERGE to seed/update player_sync_state from steam_reviews.",
    )
    parser.add_argument(
        "--seed-from-friends",
        action="store_true",
        help="Run BigQuery MERGE to seed/update player_sync_state from steam_player_friends.",
    )
    parser.add_argument(
        "--seed-only",
        action="store_true",
        help="Exit after running requested --seed-from-* operations without calling Steam API.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=DEFAULT_PLAYER_LIMIT,
        help=f"Maximum number of players to sync in this run (default: {DEFAULT_PLAYER_LIMIT}).",
    )
    parser.add_argument(
        "--min-reviews",
        type=int,
        default=0,
        help="Minimum review_count in player_sync_state to include (default: 0 = all).",
    )
    parser.add_argument(
        "--active-days",
        type=int,
        default=None,
        help="Only include players whose last_review_at is within the last N days (e.g. 30 or 90).",
    )
    parser.add_argument(
        "--source",
        type=str,
        default=None,
        help="Optional discovery source filter in player_sync_state (e.g. 'review' or 'friend').",
    )
    parser.add_argument(
        "--bucket",
        type=int,
        default=None,
        help="Optional steamid_bucket partition (0..999) to restrict this run to.",
    )
    parser.add_argument(
        "--group-by-bucket",
        action="store_true",
        help="Order within steamid_bucket partitions (best paired with --active-days to maximize partition pruning).",
    )
    parser.add_argument(
        "--refresh-stale-days",
        type=int,
        default=None,
        help="Re-sync existing players older than N days (logs visibility changes to history).",
    )
    parser.add_argument(
        "--max-calls",
        type=int,
        default=None,
        help="Maximum GetPlayerSummaries API calls (100 players/call).",
    )
    parser.add_argument(
        "--max-minutes",
        type=float,
        default=None,
        help="Maximum wall-clock runtime in minutes before flushing and exiting.",
    )
    parser.add_argument(
        "--flush-size",
        type=int,
        default=DEFAULT_FLUSH_SIZE,
        help=f"Number of players buffered per BigQuery flush (default: {DEFAULT_FLUSH_SIZE}).",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=DEFAULT_INTERVAL_SECONDS,
        help=f"Minimum seconds between API requests (default: {DEFAULT_INTERVAL_SECONDS}).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch from Steam API without writing to BigQuery.",
    )
    parser.add_argument(
        "--steamids",
        type=str,
        default=None,
        help="Optional comma-separated Steam IDs to sync directly (useful for testing).",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="Optional path to .env file.",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        help="Logging verbosity (default: INFO).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )

    candidate_ids = (
        [s.strip() for s in args.steamids.split(",") if s.strip()]
        if args.steamids
        else None
    )
    need_bq = (not args.dry_run) or (candidate_ids is None)

    try:
        settings = Settings.from_env(env_file=args.env_file, require_bigquery=need_bq)
        players_store = (
            BigQueryPlayersStore(
                project_id=settings.gcp_project_id,
                dataset=settings.bq_dataset,
                staging_dataset=settings.bq_staging_dataset,
                location=settings.bq_location,
            )
            if need_bq and settings.gcp_project_id
            else None
        )
        app_store = (
            BigQueryAppStore(
                project_id=settings.gcp_project_id,
                dataset=settings.bq_dataset,
                staging_dataset=settings.bq_staging_dataset,
                location=settings.bq_location,
            )
            if (not args.dry_run) and settings.gcp_project_id
            else None
        )

        if args.seed_only:
            result = sync_player_summaries(
                players_client=None,
                players_store=players_store,
                app_store=app_store,
                seed_from_reviews=args.seed_from_reviews,
                seed_from_friends=args.seed_from_friends,
                seed_only=True,
                dry_run=args.dry_run,
            )
        else:
            with SteamHttpClient(
                settings.steam_api_key,
                min_interval_seconds=args.interval,
                max_retries=DEFAULT_MAX_RETRIES,
                base_backoff_seconds=DEFAULT_BASE_BACKOFF_SECONDS,
            ) as http_client:
                players_client = PlayersClient(http_client)
                result = sync_player_summaries(
                    players_client=players_client,
                    players_store=players_store,
                    app_store=app_store,
                    candidate_ids=candidate_ids,
                    seed_from_reviews=args.seed_from_reviews,
                    seed_from_friends=args.seed_from_friends,
                    seed_only=False,
                    limit=args.limit,
                    min_reviews=args.min_reviews,
                    active_days=args.active_days,
                    source=args.source,
                    bucket=args.bucket,
                    group_by_bucket=args.group_by_bucket,
                    refresh_stale_days=args.refresh_stale_days,
                    flush_size=args.flush_size,
                    max_calls=args.max_calls,
                    max_minutes=args.max_minutes,
                    dry_run=args.dry_run,
                )

        logger.info(
            "Done (run_id=%s): seeded(reviews=%d, friends=%d) | calls=%d | processed=%d (public=%d, private=%d, missing=%d) | merged=%d | history_rows=%d | interrupted=%s",
            result.run_id,
            result.seeded_from_reviews,
            result.seeded_from_friends,
            result.api_calls,
            result.players_processed,
            result.public_players,
            result.private_players,
            result.missing_players,
            result.players_merged,
            result.history_rows_inserted,
            result.interrupted,
        )
        return 130 if result.interrupted else 0
    except Exception as exc:
        logger.error("Player summaries sync failed: %s", redact_secrets(str(exc)))
        return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
