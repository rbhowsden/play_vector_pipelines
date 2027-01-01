"""Resumable Steam player owned-games sync orchestrator and CLI.

Supports a hybrid longitudinal panel + background sweep over `player_sync_state`:
  - `panel` (default): revisits a deterministic `steamid_bucket` slice (default `0..49`,
    5% of 90-day active public reviewers) every `--refresh-stale-days` (default 14).
  - `sweep`: one-time background sweep of unsynced public players outside the panel.
  - `both`: finishes due panel players first, then spends remaining budget on sweep.

Appends dated snapshots to `steam_player_games_snapshots` and observation headers to
`steam_player_games_sync_log` (0 query bytes scanned), then bucket-pruned MERGEs
`owned_games_public`, `owned_games_synced_at`, and `last_played_at` into `player_sync_state`.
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

from .bq_owned_games_store import (
    BigQueryOwnedGamesStore,
    OwnedGamesObservation,
)
from .bq_store import BigQueryAppStore, PipelineRunRecord
from .config import Settings
from .http_client import SteamApiError, SteamHttpClient, redact_secrets
from .players import PlayersClient

logger = logging.getLogger(__name__)

PIPELINE_NAME = "player_owned_games"
DEFAULT_MODE = "panel"
DEFAULT_BUCKET_MIN = 0
DEFAULT_BUCKET_MAX = 49
DEFAULT_ACTIVE_DAYS = 90
DEFAULT_REFRESH_STALE_DAYS = 14
DEFAULT_PLAYER_LIMIT = 100_000
DEFAULT_FLUSH_PLAYERS = 500
DEFAULT_FLUSH_ROWS = 150_000
DEFAULT_WAVE_SIZE = 10_000
DEFAULT_INTERVAL_SECONDS = 1.0
DEFAULT_PROGRESS_INTERVAL_SECONDS = 300.0
DEFAULT_SHORT_RETRIES = 2
DEFAULT_MAX_RETRIES = 7
DEFAULT_BASE_BACKOFF_SECONDS = 3.0
DEFAULT_COOLDOWN_PROBE_SECONDS = 300.0
DEFAULT_MAX_COOLDOWN_PROBES = 24


@dataclass(frozen=True)
class OwnedGamesSyncResult:
    """Summary returned by a player owned-games sync execution."""

    run_id: str
    mode: str
    candidates_fetched: int
    api_calls: int
    players_processed: int
    public_players: int
    private_players: int
    game_rows_appended: int
    sync_state_updated: int
    interrupted: bool
    dry_run: bool


def sync_player_owned_games(
    *,
    players_client: PlayersClient,
    owned_store: BigQueryOwnedGamesStore | None,
    app_store: BigQueryAppStore | None = None,
    mode: str = DEFAULT_MODE,
    candidate_ids: list[str] | None = None,
    bucket_min: int = DEFAULT_BUCKET_MIN,
    bucket_max: int = DEFAULT_BUCKET_MAX,
    active_days: int | None = DEFAULT_ACTIVE_DAYS,
    refresh_stale_days: int = DEFAULT_REFRESH_STALE_DAYS,
    limit: int = DEFAULT_PLAYER_LIMIT,
    flush_players: int = DEFAULT_FLUSH_PLAYERS,
    flush_rows: int = DEFAULT_FLUSH_ROWS,
    wave_size: int | None = None,
    max_calls: int | None = None,
    max_minutes: float | None = None,
    progress_interval_seconds: float = DEFAULT_PROGRESS_INTERVAL_SECONDS,
    cooldown_probe_seconds: float = DEFAULT_COOLDOWN_PROBE_SECONDS,
    max_cooldown_probes: int = DEFAULT_MAX_COOLDOWN_PROBES,
    dry_run: bool = False,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    clock_fn: Callable[[], float] = time.monotonic,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> OwnedGamesSyncResult:
    """Fetch `GetOwnedGames` for panel/sweep players and persist dated BigQuery snapshots."""
    if mode not in {"panel", "sweep", "both"}:
        raise ValueError(f"Unsupported mode: {mode!r} (expected 'panel', 'sweep', or 'both').")
    if flush_players < 1 or flush_rows < 1:
        raise ValueError("flush_players and flush_rows must be >= 1")
    if not dry_run and owned_store is None:
        raise ValueError("owned_store is required unless dry_run=True")

    run_id = uuid.uuid4().hex[:12]
    started_at = now_fn()
    start_clock = clock_fn()
    last_progress_clock = start_clock
    max_seconds = max_minutes * 60.0 if max_minutes is not None else None

    if owned_store is not None and not dry_run:
        owned_store.ensure_tables()
    if app_store is not None and not dry_run:
        app_store.ensure_tables()

    effective_limit = min(limit, max_calls) if max_calls is not None else limit
    effective_wave_size = max(flush_players, wave_size or DEFAULT_WAVE_SIZE)

    candidates_fetched = 0
    api_calls = 0
    players_processed = 0
    public_players = 0
    private_players = 0
    game_rows_appended = 0
    sync_state_updated = 0
    interrupted = False
    flush_failed = False

    buffer: list[OwnedGamesObservation] = []
    buffered_game_rows = 0
    budget_stop_logged = False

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
        logger.info(
            "[PROGRESS] elapsed=%.1fm | calls=%d (%.2f/s)%s | processed=%d (public=%d (%.1f%%), private=%d) | buffered=%d (%d games) | total_games=%d",
            elapsed_s / 60.0,
            api_calls,
            api_calls / elapsed_s,
            _pacing_str(),
            players_processed,
            public_players,
            pub_pct,
            private_players,
            len(buffer),
            buffered_game_rows,
            game_rows_appended + buffered_game_rows,
        )

    def _flush() -> None:
        nonlocal game_rows_appended, sync_state_updated, buffered_game_rows, flush_failed
        if not buffer:
            return
        if dry_run or owned_store is None:
            logger.info(
                "[DRY RUN] Would flush %d players (%d game rows) to BigQuery",
                len(buffer),
                buffered_game_rows,
            )
            buffer.clear()
            buffered_game_rows = 0
            return
        try:
            stats = owned_store.flush_owned_games_batch(buffer)
        except BaseException:
            flush_failed = True
            raise
        game_rows_appended += stats.game_rows_appended
        sync_state_updated += stats.sync_state_updated
        elapsed_s = max(0.001, clock_fn() - start_clock)
        pub_pct = (100.0 * public_players / players_processed) if players_processed else 0.0
        avg_games = (game_rows_appended / public_players) if public_players else 0.0
        logger.info(
            "Flushed %d players across %d bucket(s) (games=+%d, state=%d | elapsed=%.1fm | calls=%d (%.2f/s)%s | total=%d, public=%d (%.1f%%), private=%d, avg_games=%.1f)",
            stats.players_flushed,
            stats.buckets_touched,
            stats.game_rows_appended,
            stats.sync_state_updated,
            elapsed_s / 60.0,
            api_calls,
            api_calls / elapsed_s,
            _pacing_str(),
            players_processed,
            public_players,
            pub_pct,
            private_players,
            avg_games,
        )
        buffer.clear()
        buffered_game_rows = 0

    def _record_run(*, status: str, error_message: str | None = None) -> None:
        if app_store is None or dry_run:
            return
        app_store.record_run(
            PipelineRunRecord(
                run_id=run_id,
                pipeline_name=PIPELINE_NAME,
                sync_mode=mode,
                started_at=started_at,
                finished_at=now_fn(),
                status=status,
                if_modified_since_unix=None,
                watermark_unix=None,
                apps_fetched=players_processed,
                apps_inserted=game_rows_appended,
                apps_updated=sync_state_updated,
                error_message=error_message,
            )
        )

    def _run_phase(phase: str) -> None:
        nonlocal candidates_fetched, api_calls, players_processed, public_players, private_players, buffered_game_rows
        wave_num = 0
        while not _budget_exhausted():
            wave_num += 1
            remaining = effective_limit - players_processed
            wave_limit = min(effective_wave_size, remaining)
            if wave_limit <= 0:
                break

            if candidate_ids is not None:
                steamids = list(dict.fromkeys(str(s).strip() for s in candidate_ids if str(s).strip()))
                steamids = steamids[:effective_limit]
            else:
                assert owned_store is not None
                if phase == "panel":
                    steamids = owned_store.fetch_panel_player_ids(
                        limit=wave_limit,
                        bucket_min=bucket_min,
                        bucket_max=bucket_max,
                        active_days=active_days,
                        refresh_stale_days=refresh_stale_days,
                    )
                    logger.info(
                        "Panel wave %d: loaded %d due player IDs (buckets=%d..%d, active_days=%s, stale=%dd)",
                        wave_num,
                        len(steamids),
                        bucket_min,
                        bucket_max,
                        active_days if active_days else "all",
                        refresh_stale_days,
                    )
                else:
                    steamids = owned_store.fetch_sweep_player_ids(
                        limit=wave_limit,
                        exclude_bucket_min=bucket_min,
                        exclude_bucket_max=bucket_max,
                        active_days=active_days,
                    )
                    logger.info(
                        "Sweep wave %d: loaded %d unsynced player IDs (excluding buckets=%d..%d, active_days=%s)",
                        wave_num,
                        len(steamids),
                        bucket_min,
                        bucket_max,
                        active_days if active_days else "all",
                    )

            if not steamids:
                break
            candidates_fetched += len(steamids)

            for sid in steamids:
                if _budget_exhausted():
                    break

                lockout_start: float | None = None
                probes_this_lockout = 0
                while True:
                    try:
                        result = players_client.fetch_owned_games(
                            sid,
                            include_played_free_games=True,
                            include_appinfo=False,
                        )
                        if lockout_start is not None:
                            lockout_min = (clock_fn() - lockout_start) / 60.0
                            logger.info(
                                "[RATE_LIMIT] GetOwnedGames recovered HTTP 200 after %.1fm lockout (%d probe(s))%s",
                                lockout_min,
                                probes_this_lockout,
                                _pacing_str(),
                            )
                        break
                    except SteamApiError as exc:
                        if exc.status_code != 429 or cooldown_probe_seconds <= 0:
                            raise
                        if lockout_start is None:
                            lockout_start = clock_fn()
                            elapsed_m = (lockout_start - start_clock) / 60.0
                            logger.warning(
                                "[RATE_LIMIT] Hard 429 wall hit at calls=%d (elapsed=%.1fm, steamid=%s); flushing %d buffered players before probing.",
                                api_calls,
                                elapsed_m,
                                sid,
                                len(buffer),
                            )
                            _flush()
                            try:
                                players_client.fetch_player_summaries([sid], batch_size=1)
                                logger.info(
                                    "[RATE_LIMIT] Scope probe: GetPlayerSummaries returned HTTP 200 while GetOwnedGames is 429 (endpoint-specific limit)."
                                )
                            except SteamApiError as probe_exc:
                                logger.warning(
                                    "[RATE_LIMIT] Scope probe: GetPlayerSummaries returned HTTP %s while GetOwnedGames is 429 (key/IP-wide limit).",
                                    probe_exc.status_code,
                                )
                            except Exception as probe_exc:
                                logger.warning(
                                    "[RATE_LIMIT] Scope probe failed: %s",
                                    redact_secrets(str(probe_exc)),
                                )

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

                api_calls += 1
                players_processed += 1
                if result.is_public:
                    public_players += 1
                else:
                    private_players += 1

                buffer.append(OwnedGamesObservation(result=result, snapshot_at=now_fn()))
                buffered_game_rows += len(result.games)
                _maybe_log_progress()

                if len(buffer) >= flush_players or buffered_game_rows >= flush_rows:
                    _flush()

            # Flush wave remainder so next wave query sees updated `owned_games_synced_at`.
            if buffer:
                _flush()

            if candidate_ids is not None or dry_run or len(steamids) < wave_limit:
                break

    phases = ["panel"] if candidate_ids is not None else (["panel", "sweep"] if mode == "both" else [mode])
    try:
        for phase in phases:
            if _budget_exhausted():
                break
            _run_phase(phase)
    except KeyboardInterrupt:
        interrupted = True
        logger.warning(
            "Interrupted (Ctrl+C). Flushing %d buffered players (%d game rows) before exiting...",
            len(buffer),
            buffered_game_rows,
        )
    except Exception as exc:
        if buffer and not flush_failed:
            try:
                _flush()
            except Exception as flush_exc:
                logger.error("Failed to flush buffered owned games after error: %s", redact_secrets(str(flush_exc)))
        try:
            _record_run(status="failed", error_message=redact_secrets(str(exc))[:1000])
        except Exception as rec_exc:
            logger.error("Failed to record failed pipeline run: %s", redact_secrets(str(rec_exc)))
        raise
    finally:
        if buffer and not flush_failed:
            _flush()

    _record_run(status="interrupted" if interrupted else "success")

    return OwnedGamesSyncResult(
        run_id=run_id,
        mode=mode,
        candidates_fetched=candidates_fetched,
        api_calls=api_calls,
        players_processed=players_processed,
        public_players=public_players,
        private_players=private_players,
        game_rows_appended=game_rows_appended,
        sync_state_updated=sync_state_updated,
        interrupted=interrupted,
        dry_run=dry_run,
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Sync Steam player owned-games snapshots into BigQuery (hybrid panel + sweep)."
    )
    parser.add_argument(
        "--mode",
        choices=["panel", "sweep", "both"],
        default=DEFAULT_MODE,
        help=f"Sync mode: 'panel', 'sweep', or 'both' (default: {DEFAULT_MODE}).",
    )
    parser.add_argument(
        "--bucket-min",
        type=int,
        default=DEFAULT_BUCKET_MIN,
        help=f"Panel start steamid_bucket inclusive (default: {DEFAULT_BUCKET_MIN}).",
    )
    parser.add_argument(
        "--bucket-max",
        type=int,
        default=DEFAULT_BUCKET_MAX,
        help=f"Panel end steamid_bucket inclusive (default: {DEFAULT_BUCKET_MAX}).",
    )
    parser.add_argument(
        "--active-days",
        type=int,
        default=DEFAULT_ACTIVE_DAYS,
        help=f"Only include players with last_review_at within N days; 0 = all (default: {DEFAULT_ACTIVE_DAYS}).",
    )
    parser.add_argument(
        "--refresh-stale-days",
        type=int,
        default=DEFAULT_REFRESH_STALE_DAYS,
        help=f"Panel revisit cadence in days for owned_games_public=TRUE players (default: {DEFAULT_REFRESH_STALE_DAYS}).",
    )
    parser.add_argument(
        "--limit",
        "--max-players",
        dest="limit",
        type=int,
        default=DEFAULT_PLAYER_LIMIT,
        help=f"Maximum number of players to sync in this run (default: {DEFAULT_PLAYER_LIMIT}).",
    )
    parser.add_argument(
        "--flush-players",
        type=int,
        default=DEFAULT_FLUSH_PLAYERS,
        help=f"Flush after this many players buffered (default: {DEFAULT_FLUSH_PLAYERS}).",
    )
    parser.add_argument(
        "--flush-rows",
        type=int,
        default=DEFAULT_FLUSH_ROWS,
        help=f"Flush early if this many game rows are buffered (default: {DEFAULT_FLUSH_ROWS}).",
    )
    parser.add_argument(
        "--max-calls",
        type=int,
        default=None,
        help="Maximum GetOwnedGames API calls (1 player/call).",
    )
    parser.add_argument(
        "--max-minutes",
        type=float,
        default=None,
        help="Maximum wall-clock runtime in minutes before flushing and exiting.",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=DEFAULT_INTERVAL_SECONDS,
        help=f"Initial minimum seconds between API requests (adaptive pacing enabled; default: {DEFAULT_INTERVAL_SECONDS}).",
    )
    parser.add_argument(
        "--cooldown-seconds",
        type=float,
        default=DEFAULT_COOLDOWN_PROBE_SECONDS,
        help=f"Seconds to sleep between gentle 429 recovery probes after flushing (0 = disable; default: {int(DEFAULT_COOLDOWN_PROBE_SECONDS)}).",
    )
    parser.add_argument(
        "--max-cooldown-probes",
        type=int,
        default=DEFAULT_MAX_COOLDOWN_PROBES,
        help=f"Maximum consecutive cooldown probes before exiting (default: {DEFAULT_MAX_COOLDOWN_PROBES}).",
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
        help="Optional comma-separated Steam IDs to fetch directly (useful for smoke tests).",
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
    active_days = args.active_days if args.active_days > 0 else None

    try:
        settings = Settings.from_env(env_file=args.env_file, require_bigquery=need_bq)
        owned_store = (
            BigQueryOwnedGamesStore(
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

        short_retries = DEFAULT_SHORT_RETRIES if args.cooldown_seconds > 0 else DEFAULT_MAX_RETRIES
        with SteamHttpClient(
            settings.steam_api_key,
            min_interval_seconds=args.interval,
            max_retries=short_retries,
            base_backoff_seconds=DEFAULT_BASE_BACKOFF_SECONDS,
        ) as http_client:
            players_client = PlayersClient(http_client)
            result = sync_player_owned_games(
                players_client=players_client,
                owned_store=owned_store,
                app_store=app_store,
                mode=args.mode,
                candidate_ids=candidate_ids,
                bucket_min=args.bucket_min,
                bucket_max=args.bucket_max,
                active_days=active_days,
                refresh_stale_days=args.refresh_stale_days,
                limit=args.limit,
                flush_players=args.flush_players,
                flush_rows=args.flush_rows,
                max_calls=args.max_calls,
                max_minutes=args.max_minutes,
                cooldown_probe_seconds=args.cooldown_seconds,
                max_cooldown_probes=args.max_cooldown_probes,
                dry_run=args.dry_run,
            )

        logger.info(
            "Done (run_id=%s, mode=%s): calls=%d | processed=%d (public=%d, private=%d) | games_appended=%d | state_updated=%d | interrupted=%s",
            result.run_id,
            result.mode,
            result.api_calls,
            result.players_processed,
            result.public_players,
            result.private_players,
            result.game_rows_appended,
            result.sync_state_updated,
            result.interrupted,
        )
        return 130 if result.interrupted else 0
    except Exception as exc:
        logger.error("Player owned-games sync failed: %s", redact_secrets(str(exc)))
        return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
