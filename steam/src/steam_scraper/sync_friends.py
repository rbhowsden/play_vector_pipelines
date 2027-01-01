"""Resumable Steam player friends-list sync orchestrator, CLI, and rate-limit probe.

Fetches `ISteamUser/GetFriendList/v1` (1 Steam ID per call; HTTP 401 = private),
flushes friend edges to `steam_player_friends` and state flags (`friends_public`,
`friends_synced_at`) to `player_sync_state` via partition-pruned BigQuery MERGEs.

On an HTTP 429 wall, immediately fires a 1-call scope probe to
`ISteamUser/GetPlayerSummaries/v2` (and optionally `GetOwnedGames/v1`) BEFORE
flushing to BigQuery so we capture whether they share a rate-limit bucket at the
exact moment of throttling.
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

from .bq_players_store import BigQueryPlayersStore
from .bq_store import BigQueryAppStore, PipelineRunRecord
from .config import Settings
from .http_client import SteamApiError, SteamHttpClient, redact_secrets
from .players import FriendListResult, PlayersClient

logger = logging.getLogger(__name__)

PIPELINE_NAME = "player_friends"
DEFAULT_LIMIT = 50_000
DEFAULT_FLUSH_PLAYERS = 500
DEFAULT_FLUSH_EDGES = 100_000
DEFAULT_WAVE_SIZE = 5_000
DEFAULT_INTERVAL_SECONDS = 1.0
DEFAULT_MAX_RETRIES = 2
DEFAULT_BASE_BACKOFF_SECONDS = 3.0
DEFAULT_PROGRESS_INTERVAL_SECONDS = 300.0
DEFAULT_COOLDOWN_PROBE_SECONDS = 300.0
DEFAULT_MAX_COOLDOWN_PROBES = 12


@dataclass(frozen=True)
class FriendsSyncResult:
    """Summary returned by a player friends sync execution."""

    run_id: str
    candidates_fetched: int
    api_calls: int
    players_processed: int
    public_players: int
    private_players: int
    friend_edges_merged: int
    sync_state_updated: int
    rate_limit_hits: int
    summaries_probe_status: int | None
    owned_games_probe_status: int | None
    interrupted: bool
    dry_run: bool


def sync_player_friends(
    *,
    players_client: PlayersClient,
    players_store: BigQueryPlayersStore | None,
    app_store: BigQueryAppStore | None = None,
    candidate_ids: list[str] | None = None,
    limit: int = DEFAULT_LIMIT,
    bucket: int | None = None,
    bucket_min: int | None = None,
    bucket_max: int | None = None,
    active_days: int | None = None,
    only_public_profiles: bool = True,
    flush_players: int = DEFAULT_FLUSH_PLAYERS,
    flush_edges: int = DEFAULT_FLUSH_EDGES,
    wave_size: int = DEFAULT_WAVE_SIZE,
    max_calls: int | None = None,
    max_minutes: float | None = None,
    progress_interval_seconds: float = DEFAULT_PROGRESS_INTERVAL_SECONDS,
    cooldown_probe_seconds: float = DEFAULT_COOLDOWN_PROBE_SECONDS,
    max_cooldown_probes: int = DEFAULT_MAX_COOLDOWN_PROBES,
    probe_owned_games: bool = False,
    dry_run: bool = False,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    clock_fn: Callable[[], float] = time.monotonic,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> FriendsSyncResult:
    """Fetch `GetFriendList` per player, flush to BigQuery, and probe scope on HTTP 429."""
    if flush_players < 1:
        raise ValueError("flush_players must be >= 1")
    if flush_edges < 1:
        raise ValueError("flush_edges must be >= 1")
    if not dry_run and players_store is None:
        raise ValueError("players_store is required unless dry_run=True")

    run_id = uuid.uuid4().hex[:12]
    started_at = now_fn()
    start_clock = clock_fn()
    last_progress_clock = start_clock
    max_seconds = max_minutes * 60.0 if max_minutes is not None else None

    if players_store is not None and not dry_run:
        players_store.ensure_tables()
    if app_store is not None and not dry_run:
        app_store.ensure_tables()

    effective_limit = limit
    if max_calls is not None:
        effective_limit = min(effective_limit, max_calls)
    effective_wave_size = max(flush_players, wave_size)

    candidates_fetched = 0
    api_calls = 0
    players_processed = 0
    public_players = 0
    private_players = 0
    friend_edges_merged = 0
    sync_state_updated = 0
    buffered_edges = 0
    rate_limit_hits = 0
    summaries_probe_status: int | None = None
    owned_games_probe_status: int | None = None
    interrupted = False
    flush_failed = False
    budget_stop_logged = False
    buffer: list[FriendListResult] = []

    def _pacing_str() -> str:
        pacing = getattr(getattr(players_client, "_http", None), "current_interval_seconds", None)
        return f" | pacing={pacing:.2f}s" if isinstance(pacing, (int, float)) else ""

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

    def _maybe_log_progress() -> None:
        nonlocal last_progress_clock
        if progress_interval_seconds <= 0:
            return
        now_c = clock_fn()
        if (now_c - last_progress_clock) < progress_interval_seconds:
            return
        last_progress_clock = now_c
        elapsed_s = max(0.001, now_c - start_clock)
        pub_pct = (100.0 * public_players / players_processed) if players_processed else 0.0
        total_edges = friend_edges_merged + buffered_edges
        avg_friends = (total_edges / public_players) if public_players else 0.0
        logger.info(
            "[PROGRESS] elapsed=%.1fm | calls=%d (%.2f/s)%s | processed=%d (public=%d (%.1f%%), private=%d) | buffered=%d (%d edges) | total_edges=%d (avg=%.1f)",
            elapsed_s / 60.0,
            api_calls,
            api_calls / elapsed_s,
            _pacing_str(),
            players_processed,
            public_players,
            pub_pct,
            private_players,
            len(buffer),
            buffered_edges,
            total_edges,
            avg_friends,
        )

    def _flush() -> None:
        nonlocal friend_edges_merged, sync_state_updated, buffered_edges, flush_failed
        if not buffer:
            return
        if dry_run or players_store is None:
            logger.info(
                "[DRY RUN] Would flush %d players (%d friend edges) to BigQuery",
                len(buffer),
                buffered_edges,
            )
            buffer.clear()
            buffered_edges = 0
            return
        try:
            stats = players_store.flush_friends_results(buffer, synced_at=now_fn())
        except BaseException:
            flush_failed = True
            raise
        friend_edges_merged += stats.friend_edges_merged
        sync_state_updated += stats.sync_state_updated
        elapsed_s = max(0.001, clock_fn() - start_clock)
        pub_pct = (100.0 * public_players / players_processed) if players_processed else 0.0
        avg_friends = (friend_edges_merged / public_players) if public_players else 0.0
        logger.info(
            "Flushed %d players across %d bucket(s) (edges=+%d, state=%d | elapsed=%.1fm | calls=%d (%.2f/s)%s | total=%d, public=%d (%.1f%%), private=%d, avg_friends=%.1f)",
            stats.players_flushed,
            stats.buckets_touched,
            stats.friend_edges_merged,
            stats.sync_state_updated,
            elapsed_s / 60.0,
            api_calls,
            api_calls / elapsed_s,
            _pacing_str(),
            players_processed,
            public_players,
            pub_pct,
            private_players,
            avg_friends,
        )
        buffer.clear()
        buffered_edges = 0

    def _run_scope_probes(sid: str) -> None:
        nonlocal summaries_probe_status, owned_games_probe_status
        try:
            players_client.fetch_player_summaries([sid], batch_size=1)
            summaries_probe_status = 200
            logger.info(
                "[RATE_LIMIT] Scope probe: GetPlayerSummaries returned HTTP 200 while GetFriendList is 429 (SEPARATE limit bucket)."
            )
        except SteamApiError as probe_exc:
            summaries_probe_status = probe_exc.status_code
            logger.warning(
                "[RATE_LIMIT] Scope probe: GetPlayerSummaries returned HTTP %s while GetFriendList is 429 (SHARED limit bucket!).",
                probe_exc.status_code,
            )
        except Exception as probe_exc:
            logger.warning(
                "[RATE_LIMIT] Scope probe (GetPlayerSummaries) failed: %s",
                redact_secrets(str(probe_exc)),
            )

        if probe_owned_games:
            try:
                players_client.fetch_owned_games(sid, include_played_free_games=True, include_appinfo=False)
                owned_games_probe_status = 200
                logger.info(
                    "[RATE_LIMIT] Scope probe: GetOwnedGames returned HTTP 200 while GetFriendList is 429 (SEPARATE limit bucket)."
                )
            except SteamApiError as probe_exc:
                owned_games_probe_status = probe_exc.status_code
                logger.warning(
                    "[RATE_LIMIT] Scope probe: GetOwnedGames returned HTTP %s while GetFriendList is 429 (SHARED limit bucket!).",
                    probe_exc.status_code,
                )
            except Exception as probe_exc:
                logger.warning(
                    "[RATE_LIMIT] Scope probe (GetOwnedGames) failed: %s",
                    redact_secrets(str(probe_exc)),
                )

    def _record_run(*, status: str, error_message: str | None = None) -> None:
        if app_store is None or dry_run:
            return
        app_store.record_run(
            PipelineRunRecord(
                run_id=run_id,
                pipeline_name=PIPELINE_NAME,
                sync_mode=f"bucket_{bucket}" if bucket is not None else "unsynced_friends",
                started_at=started_at,
                finished_at=now_fn(),
                status=status,
                if_modified_since_unix=None,
                watermark_unix=None,
                apps_fetched=players_processed,
                apps_inserted=friend_edges_merged,
                apps_updated=sync_state_updated,
                error_message=error_message,
            )
        )

    wave_num = 0
    stop_after_probe = False
    try:
        while not _budget_exhausted() and not stop_after_probe:
            wave_num += 1
            remaining = effective_limit - players_processed
            wave_limit = min(effective_wave_size, remaining)
            if wave_limit <= 0:
                break

            if candidate_ids is not None:
                steamids = list(dict.fromkeys(str(s).strip() for s in candidate_ids if str(s).strip()))
                steamids = steamids[:effective_limit]
            else:
                assert players_store is not None
                steamids = players_store.fetch_unsynced_friends_player_ids(
                    limit=wave_limit,
                    bucket=bucket,
                    bucket_min=bucket_min,
                    bucket_max=bucket_max,
                    active_days=active_days,
                    only_public_profiles=only_public_profiles,
                )
                logger.info(
                    "Wave %d: loaded %d unsynced player IDs for GetFriendList (bucket=%s, range=%s..%s, active_days=%s, public_only=%s)",
                    wave_num,
                    len(steamids),
                    bucket if bucket is not None else "all",
                    bucket_min if bucket_min is not None else "any",
                    bucket_max if bucket_max is not None else "any",
                    active_days if active_days is not None else "all",
                    only_public_profiles,
                )

            if not steamids:
                break
            candidates_fetched += len(steamids)

            for sid in steamids:
                if _budget_exhausted() or stop_after_probe:
                    break

                lockout_start: float | None = None
                probes_this_lockout = 0
                result: FriendListResult | None = None
                while True:
                    try:
                        result = players_client.fetch_friend_list(sid)
                        if lockout_start is not None:
                            lockout_min = (clock_fn() - lockout_start) / 60.0
                            logger.info(
                                "[RATE_LIMIT] GetFriendList recovered HTTP 200 after %.1fm lockout (%d probe(s))%s",
                                lockout_min,
                                probes_this_lockout,
                                _pacing_str(),
                            )
                        break
                    except SteamApiError as exc:
                        if exc.status_code != 429:
                            raise
                        rate_limit_hits += 1
                        if lockout_start is None:
                            lockout_start = clock_fn()
                            elapsed_m = (lockout_start - start_clock) / 60.0
                            logger.warning(
                                "[RATE_LIMIT] GetFriendList HTTP 429 hit at calls=%d (elapsed=%.1fm, steamid=%s); running immediate scope probe before flushing %d buffered players.",
                                api_calls,
                                elapsed_m,
                                sid,
                                len(buffer),
                            )
                            _run_scope_probes(sid)
                            _flush()

                        if cooldown_probe_seconds <= 0 or max_cooldown_probes <= 0:
                            logger.info(
                                "[RATE_LIMIT] Cooldown probing disabled (--cooldown-seconds=%.0f, --max-cooldown-probes=%d); stopping cleanly after probe & flush.",
                                cooldown_probe_seconds,
                                max_cooldown_probes,
                            )
                            stop_after_probe = True
                            break

                        probes_this_lockout += 1
                        if probes_this_lockout > max_cooldown_probes or _budget_exhausted():
                            logger.error(
                                "[RATE_LIMIT] Still 429 after %.1fm (%d probes); giving up cleanly.",
                                (clock_fn() - lockout_start) / 60.0,
                                probes_this_lockout - 1,
                            )
                            raise
                        logger.warning(
                            "[RATE_LIMIT] Cooldown probe %d/%d: sleeping %.0fs before retrying steamid=%s",
                            probes_this_lockout,
                            max_cooldown_probes,
                            cooldown_probe_seconds,
                            sid,
                        )
                        sleep_fn(cooldown_probe_seconds)

                if result is None:
                    break

                api_calls += 1
                players_processed += 1
                if result.is_public:
                    public_players += 1
                else:
                    private_players += 1

                buffer.append(result)
                buffered_edges += len(result.friends)
                _maybe_log_progress()

                if len(buffer) >= flush_players or buffered_edges >= flush_edges:
                    _flush()

            if buffer:
                _flush()

            if candidate_ids is not None or dry_run or len(steamids) < wave_limit:
                break
    except KeyboardInterrupt:
        interrupted = True
        logger.warning(
            "Interrupted (Ctrl+C). Flushing %d buffered players (%d friend edges) before exiting...",
            len(buffer),
            buffered_edges,
        )
    except Exception as exc:
        if buffer and not flush_failed:
            try:
                _flush()
            except Exception as flush_exc:
                logger.error("Failed to flush buffered friends after error: %s", redact_secrets(str(flush_exc)))
        try:
            _record_run(status="failed", error_message=redact_secrets(str(exc))[:1000])
        except Exception as rec_exc:
            logger.error("Failed to record failed pipeline run: %s", redact_secrets(str(rec_exc)))
        raise
    finally:
        if buffer and not flush_failed:
            _flush()

    _record_run(status="interrupted" if interrupted else "success")

    return FriendsSyncResult(
        run_id=run_id,
        candidates_fetched=candidates_fetched,
        api_calls=api_calls,
        players_processed=players_processed,
        public_players=public_players,
        private_players=private_players,
        friend_edges_merged=friend_edges_merged,
        sync_state_updated=sync_state_updated,
        rate_limit_hits=rate_limit_hits,
        summaries_probe_status=summaries_probe_status,
        owned_games_probe_status=owned_games_probe_status,
        interrupted=interrupted,
        dry_run=dry_run,
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Sync Steam player friend lists into BigQuery and probe rate-limit scope on HTTP 429."
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="Optional path to .env file (defaults to steam/.env).",
    )
    parser.add_argument(
        "--limit",
        "--max-players",
        dest="limit",
        type=int,
        default=DEFAULT_LIMIT,
        help=f"Maximum players to process in this run (default: {DEFAULT_LIMIT}).",
    )
    parser.add_argument(
        "--bucket",
        type=int,
        default=None,
        help="Optional single steamid_bucket (0..999) to query (recommended to avoid partition overlap with concurrent jobs).",
    )
    parser.add_argument(
        "--bucket-min",
        type=int,
        default=None,
        help="Optional inclusive minimum steamid_bucket (ignored when --bucket is set).",
    )
    parser.add_argument(
        "--bucket-max",
        type=int,
        default=None,
        help="Optional inclusive maximum steamid_bucket (ignored when --bucket is set).",
    )
    parser.add_argument(
        "--active-days",
        type=int,
        default=None,
        help="Optional filter: only query players who left a review within the last N days.",
    )
    parser.add_argument(
        "--include-private-profiles",
        action="store_true",
        help="Also query players whose Steam profile summary is private (default: only public profiles).",
    )
    parser.add_argument(
        "--flush-players",
        type=int,
        default=DEFAULT_FLUSH_PLAYERS,
        help=f"Players buffered before flushing to BigQuery (default: {DEFAULT_FLUSH_PLAYERS}).",
    )
    parser.add_argument(
        "--flush-edges",
        type=int,
        default=DEFAULT_FLUSH_EDGES,
        help=f"Friend edges buffered before flushing to BigQuery (default: {DEFAULT_FLUSH_EDGES}).",
    )
    parser.add_argument(
        "--wave-size",
        type=int,
        default=DEFAULT_WAVE_SIZE,
        help=f"Candidate Steam IDs fetched from BigQuery per wave (default: {DEFAULT_WAVE_SIZE}).",
    )
    parser.add_argument(
        "--max-calls",
        type=int,
        default=None,
        help="Optional cap on GetFriendList API calls before stopping cleanly.",
    )
    parser.add_argument(
        "--max-minutes",
        type=float,
        default=None,
        help="Optional wall-clock runtime budget in minutes before stopping cleanly.",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=DEFAULT_INTERVAL_SECONDS,
        help=f"Seconds between Steam Web API calls (default: {DEFAULT_INTERVAL_SECONDS}).",
    )
    parser.add_argument(
        "--adaptive-pacing",
        action="store_true",
        help="Enable adaptive pacing on HTTP 429 (default: fixed interval for clean rate-limit testing).",
    )
    parser.add_argument(
        "--max-retries",
        type=int,
        default=DEFAULT_MAX_RETRIES,
        help=f"Retry attempts per API call before triggering scope probe (default: {DEFAULT_MAX_RETRIES}; use 0 to probe on the very first 429).",
    )
    parser.add_argument(
        "--cooldown-seconds",
        type=float,
        default=DEFAULT_COOLDOWN_PROBE_SECONDS,
        help=f"Seconds to sleep between cooldown probes after hitting 429 (default: {DEFAULT_COOLDOWN_PROBE_SECONDS}; 0 = stop cleanly after probing & flushing).",
    )
    parser.add_argument(
        "--max-cooldown-probes",
        type=int,
        default=DEFAULT_MAX_COOLDOWN_PROBES,
        help=f"Max cooldown probes before giving up (default: {DEFAULT_MAX_COOLDOWN_PROBES}; 0 = stop cleanly after probing & flushing).",
    )
    parser.add_argument(
        "--probe-owned-games",
        action="store_true",
        help="Also fire a 1-call probe to GetOwnedGames when GetFriendList hits 429.",
    )
    parser.add_argument(
        "--steamids",
        type=str,
        default=None,
        help="Optional comma-separated Steam IDs to fetch directly (bypasses BigQuery candidate query).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch from Steam API without writing to BigQuery.",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable debug logging.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )

    explicit_ids: list[str] | None = None
    if args.steamids:
        explicit_ids = [s.strip() for s in args.steamids.split(",") if s.strip()]

    need_bq = (not args.dry_run) or (explicit_ids is None)
    default_env = Path(__file__).resolve().parents[2] / ".env"
    env_file = args.env_file if args.env_file is not None else (default_env if default_env.exists() else None)

    try:
        settings = Settings.from_env(env_file=env_file, require_bigquery=need_bq)
    except Exception as exc:
        logger.error("Configuration error: %s", exc)
        return 2

    players_store: BigQueryPlayersStore | None = None
    app_store: BigQueryAppStore | None = None
    if need_bq and settings.gcp_project_id:
        players_store = BigQueryPlayersStore(
            project_id=settings.gcp_project_id,
            dataset=settings.bq_dataset,
            staging_dataset=settings.bq_staging_dataset,
            location=settings.bq_location,
        )
    if (not args.dry_run) and settings.gcp_project_id:
        app_store = BigQueryAppStore(
            project_id=settings.gcp_project_id,
            dataset=settings.bq_dataset,
            staging_dataset=settings.bq_staging_dataset,
            location=settings.bq_location,
        )

    with SteamHttpClient(
        api_key=settings.steam_api_key,
        min_interval_seconds=args.interval,
        adaptive_pacing=args.adaptive_pacing,
        max_retries=args.max_retries,
        base_backoff_seconds=DEFAULT_BASE_BACKOFF_SECONDS,
    ) as http_client:
        players_client = PlayersClient(http_client)
        try:
            result = sync_player_friends(
                players_client=players_client,
                players_store=players_store,
                app_store=app_store,
                candidate_ids=explicit_ids,
                limit=args.limit,
                bucket=args.bucket,
                bucket_min=args.bucket_min,
                bucket_max=args.bucket_max,
                active_days=args.active_days,
                only_public_profiles=not args.include_private_profiles,
                flush_players=args.flush_players,
                flush_edges=args.flush_edges,
                wave_size=args.wave_size,
                max_calls=args.max_calls,
                max_minutes=args.max_minutes,
                cooldown_probe_seconds=args.cooldown_seconds,
                max_cooldown_probes=args.max_cooldown_probes,
                probe_owned_games=args.probe_owned_games,
                dry_run=args.dry_run,
            )
        except Exception as exc:
            logger.error("Player friends sync failed: %s", redact_secrets(str(exc), settings.steam_api_key))
            return 1

    pub_pct = (100.0 * result.public_players / result.players_processed) if result.players_processed else 0.0
    logger.info(
        "Player friends sync complete: run_id=%s calls=%d processed=%d (public=%d (%.1f%%), private=%d) edges_merged=%d state_updated=%d rate_limit_hits=%d summaries_probe=%s owned_games_probe=%s interrupted=%s dry_run=%s",
        result.run_id,
        result.api_calls,
        result.players_processed,
        result.public_players,
        pub_pct,
        result.private_players,
        result.friend_edges_merged,
        result.sync_state_updated,
        result.rate_limit_hits,
        result.summaries_probe_status,
        result.owned_games_probe_status,
        result.interrupted,
        result.dry_run,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
