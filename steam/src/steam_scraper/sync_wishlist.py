"""Resumable keyless Steam player wishlist sync orchestrator with staircase rate-limit ramp.

Designed to run overnight on a VM without requiring a Steam Web API key:
  - Queries `IWishlistService/GetWishlist/v1` (keyless) and uses the `X-eresult`
    HTTP header (`1` = public even when empty, `15` = private, `84` = rate-limited).
  - Writes dated snapshots to `steam_player_wishlists_snapshots` and observation headers
    to `steam_player_wishlists_sync_log` (`WRITE_APPEND`, 0 bytes scanned), then runs a
    bucket-pruned `MERGE` into `player_sync_state` updating `wishlist_synced_at`,
    `owned_games_public`, and (when public) `found_in_api = TRUE` and `is_profile_public = TRUE`.
  - Staircase ramp controller starts conservatively (default `3.0s -> 2.5s -> ... -> 0.25s`,
    holding each tier for `--step-minutes`, default 20m, with random jitter) to find the true
    sustainable keyless rate. On the first HTTP 429 / 403 wall:
      1. Stops immediately (no inner retry hammering) and flushes buffered rows to BigQuery.
      2. Fires 1 keyless scope probe (`GetMostPlayedGames/v1`) to distinguish endpoint vs IP limits.
      3. Waits out the lockout with widening probes (`5m -> 10m -> 20m -> 40m -> 60m`).
      4. Steps back up to a safe cruise interval (previous clean rung or `+25%` slower) and
         continues syncing; any subsequent wall in cruise mode backs off further (`* 1.35`).
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
import uuid
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .bq_store import BigQueryAppStore, PipelineRunRecord
from .bq_wishlist_store import (
    VALID_PROFILE_FILTERS,
    BigQueryWishlistStore,
    WishlistObservation,
)
from .config import Settings
from .http_client import SteamApiError, SteamHttpClient, redact_secrets
from .wishlist import WishlistClient

logger = logging.getLogger(__name__)

PIPELINE_NAME = "player_wishlists"
DEFAULT_MODE = "panel"
DEFAULT_PROFILE_FILTER = "public_profiles"
DEFAULT_BUCKET_MIN = 0
DEFAULT_BUCKET_MAX = 49
DEFAULT_ACTIVE_DAYS = 90
DEFAULT_REFRESH_STALE_DAYS = 14
DEFAULT_PLAYER_LIMIT = 100_000
DEFAULT_FLUSH_PLAYERS = 500
DEFAULT_FLUSH_ROWS = 150_000
DEFAULT_WAVE_SIZE = 10_000
DEFAULT_STAIRCASE_INTERVALS = (3.0, 2.5, 2.0, 1.75, 1.5, 1.25, 1.0, 0.75, 0.5, 0.35, 0.25)
DEFAULT_STEP_MINUTES = 20.0
DEFAULT_JITTER_FRACTION = 0.15
DEFAULT_MAX_INTERVAL_SECONDS = 30.0
DEFAULT_CRUISE_BACKOFF_MULTIPLIER = 1.35
DEFAULT_RAMP_BACKOFF_MULTIPLIER = 1.25
DEFAULT_COOLDOWN_SCHEDULE_SECONDS = (300.0, 600.0, 1200.0, 2400.0, 3600.0)
DEFAULT_MAX_COOLDOWN_PROBES = 24
DEFAULT_PROGRESS_INTERVAL_SECONDS = 300.0
DEFAULT_NETWORK_RETRIES = 3
DEFAULT_BASE_BACKOFF_SECONDS = 3.0


@dataclass(frozen=True)
class WishlistSyncResult:
    """Summary returned by a player wishlist sync execution."""

    run_id: str
    mode: str
    candidates_fetched: int
    api_calls: int
    players_processed: int
    public_players: int
    public_empty_players: int
    private_players: int
    item_rows_appended: int
    sync_state_updated: int
    rate_limit_hits: int
    final_phase: str
    final_interval_seconds: float
    last_clean_interval_seconds: float | None
    interrupted: bool
    dry_run: bool


class StaircasePacer:
    """Staircase speed-up controller that backs off cleanly into cruise mode on rate limits."""

    def __init__(
        self,
        *,
        intervals: Sequence[float],
        step_seconds: float,
        max_interval_seconds: float = DEFAULT_MAX_INTERVAL_SECONDS,
        ramp_backoff_multiplier: float = DEFAULT_RAMP_BACKOFF_MULTIPLIER,
        cruise_backoff_multiplier: float = DEFAULT_CRUISE_BACKOFF_MULTIPLIER,
        enabled: bool = True,
        start_clock: float = 0.0,
    ) -> None:
        cleaned = [round(float(x), 3) for x in intervals if float(x) >= 0]
        if not cleaned:
            raise ValueError("staircase intervals must contain at least one non-negative value")
        self._intervals = cleaned
        self._step_seconds = max(1.0, float(step_seconds))
        self._max_interval = max(float(max_interval_seconds), max(cleaned))
        self._ramp_backoff = max(1.05, float(ramp_backoff_multiplier))
        self._cruise_backoff = max(1.05, float(cruise_backoff_multiplier))
        self._enabled = bool(enabled)
        self._step_index = 0
        self._current_interval = cleaned[0]
        self._last_clean_interval: float | None = None
        self._phase = "ramp" if (self._enabled and len(cleaned) > 1) else "cruise"
        self._step_started_at = start_clock
        self._step_calls = 0

    @property
    def current_interval(self) -> float:
        return self._current_interval

    @property
    def last_clean_interval(self) -> float | None:
        return self._last_clean_interval

    @property
    def phase(self) -> str:
        return self._phase

    @property
    def step_index(self) -> int:
        return self._step_index

    @property
    def total_steps(self) -> int:
        return len(self._intervals)

    @property
    def step_calls(self) -> int:
        return self._step_calls

    def record_success(self, now_clock: float) -> tuple[bool, float, float]:
        """Record a clean response; promote to the next faster rung if the hold window elapsed.

        Returns `(promoted, old_interval, new_interval)`.
        """
        self._step_calls += 1
        if self._phase != "ramp":
            return (False, self._current_interval, self._current_interval)

        if (now_clock - self._step_started_at) < self._step_seconds:
            return (False, self._current_interval, self._current_interval)

        old_interval = self._current_interval
        self._last_clean_interval = old_interval
        if self._step_index + 1 >= len(self._intervals):
            self._phase = "cruise"
            return (False, old_interval, self._current_interval)

        self._step_index += 1
        self._current_interval = self._intervals[self._step_index]
        self._step_started_at = now_clock
        self._step_calls = 0
        return (True, old_interval, self._current_interval)

    def on_rate_limit(self, now_clock: float) -> tuple[str, float, float]:
        """Handle a 429/403 wall: back off and lock into cruise mode (or slow down further).

        Returns `(new_phase, old_interval, new_interval)`.
        """
        old_interval = self._current_interval
        if self._phase == "ramp":
            bumped = round(max(old_interval * self._ramp_backoff, old_interval + 0.25), 3)
            if self._last_clean_interval is not None:
                next_interval = max(self._last_clean_interval, bumped)
            else:
                next_interval = bumped
            self._phase = "cruise"
        else:
            next_interval = round(max(old_interval * self._cruise_backoff, old_interval + 0.5), 3)

        self._current_interval = min(self._max_interval, next_interval)
        self._step_started_at = now_clock
        self._step_calls = 0
        return (self._phase, old_interval, self._current_interval)


class _RollingCallTracker:
    """Tracks recent request timestamps over a 60-minute sliding window for 429 diagnostics."""

    def __init__(self) -> None:
        self._timestamps: deque[float] = deque()

    def record(self, now_clock: float) -> None:
        self._timestamps.append(now_clock)
        self._prune(now_clock)

    def _prune(self, now_clock: float) -> None:
        cutoff = now_clock - 3600.0
        while self._timestamps and self._timestamps[0] < cutoff:
            self._timestamps.popleft()

    def counts(self, now_clock: float) -> dict[str, int]:
        self._prune(now_clock)
        c1 = c5 = c15 = 0
        t1 = now_clock - 60.0
        t5 = now_clock - 300.0
        t15 = now_clock - 900.0
        for ts in self._timestamps:
            if ts >= t15:
                c15 += 1
                if ts >= t5:
                    c5 += 1
                    if ts >= t1:
                        c1 += 1
        return {
            "1m": c1,
            "5m": c5,
            "15m": c15,
            "60m": len(self._timestamps),
        }


def _append_telemetry(path: Path | None, event: dict[str, Any]) -> None:
    if path is None:
        return
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(event, separators=(",", ":")) + "\n")
    except Exception as exc:
        logger.warning("Failed to write telemetry event to %s: %s", path, exc)


def _cooldown_wait_for_probe(schedule: Sequence[float], probe_number: int) -> float:
    if not schedule:
        return 0.0
    idx = min(max(0, probe_number - 1), len(schedule) - 1)
    return float(schedule[idx])


def _parse_float_csv(raw: str) -> list[float]:
    values = [float(part.strip()) for part in raw.split(",") if part.strip()]
    if not values:
        raise ValueError("Expected at least one numeric value")
    return values


def sync_player_wishlists(
    *,
    wishlist_client: WishlistClient,
    wishlist_store: BigQueryWishlistStore | None,
    app_store: BigQueryAppStore | None = None,
    mode: str = DEFAULT_MODE,
    profile_filter: str = DEFAULT_PROFILE_FILTER,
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
    staircase_enabled: bool = True,
    staircase_intervals: Sequence[float] = DEFAULT_STAIRCASE_INTERVALS,
    step_minutes: float = DEFAULT_STEP_MINUTES,
    max_interval_seconds: float = DEFAULT_MAX_INTERVAL_SECONDS,
    ramp_backoff_multiplier: float = DEFAULT_RAMP_BACKOFF_MULTIPLIER,
    cruise_backoff_multiplier: float = DEFAULT_CRUISE_BACKOFF_MULTIPLIER,
    cooldown_schedule_seconds: Sequence[float] = DEFAULT_COOLDOWN_SCHEDULE_SECONDS,
    max_cooldown_probes: int = DEFAULT_MAX_COOLDOWN_PROBES,
    progress_interval_seconds: float = DEFAULT_PROGRESS_INTERVAL_SECONDS,
    telemetry_jsonl: Path | None = None,
    dry_run: bool = False,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    clock_fn: Callable[[], float] = time.monotonic,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> WishlistSyncResult:
    """Fetch keyless `GetWishlist/v1` with staircase ramping & backoff and persist to BigQuery."""
    if mode not in {"panel", "sweep", "both"}:
        raise ValueError(f"Unsupported mode: {mode!r} (expected 'panel', 'sweep', or 'both').")
    if profile_filter not in VALID_PROFILE_FILTERS:
        raise ValueError(
            f"Unsupported profile_filter={profile_filter!r} (expected one of {sorted(VALID_PROFILE_FILTERS)})."
        )
    if flush_players < 1 or flush_rows < 1:
        raise ValueError("flush_players and flush_rows must be >= 1")
    if not dry_run and wishlist_store is None:
        raise ValueError("wishlist_store is required unless dry_run=True")

    run_id = uuid.uuid4().hex[:12]
    started_at = now_fn()
    start_clock = clock_fn()
    last_progress_clock = start_clock
    max_seconds = max_minutes * 60.0 if max_minutes is not None else None

    pacer = StaircasePacer(
        intervals=staircase_intervals,
        step_seconds=step_minutes * 60.0,
        max_interval_seconds=max_interval_seconds,
        ramp_backoff_multiplier=ramp_backoff_multiplier,
        cruise_backoff_multiplier=cruise_backoff_multiplier,
        enabled=staircase_enabled,
        start_clock=start_clock,
    )
    http_client = getattr(wishlist_client, "_http", None)
    if http_client is not None and hasattr(http_client, "set_interval"):
        http_client.set_interval(pacer.current_interval)

    if wishlist_store is not None and not dry_run:
        wishlist_store.ensure_tables()
    if app_store is not None and not dry_run:
        app_store.ensure_tables()

    effective_limit = min(limit, max_calls) if max_calls is not None else limit
    effective_wave_size = max(flush_players, wave_size or DEFAULT_WAVE_SIZE)

    candidates_fetched = 0
    api_calls = 0
    players_processed = 0
    public_players = 0
    public_empty_players = 0
    private_players = 0
    item_rows_appended = 0
    sync_state_updated = 0
    rate_limit_hits = 0
    interrupted = False
    flush_failed = False

    buffer: list[WishlistObservation] = []
    buffered_item_rows = 0
    budget_stop_logged = False
    rolling_calls = _RollingCallTracker()

    _append_telemetry(
        telemetry_jsonl,
        {
            "event": "run_start",
            "ts": started_at.isoformat(),
            "run_id": run_id,
            "mode": mode,
            "profile_filter": profile_filter,
            "phase": pacer.phase,
            "interval_s": pacer.current_interval,
            "staircase_intervals": list(staircase_intervals),
            "step_minutes": step_minutes,
        },
    )

    def _apply_interval(new_interval: float) -> None:
        if http_client is not None and hasattr(http_client, "set_interval"):
            http_client.set_interval(new_interval)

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
        win = rolling_calls.counts(now_c)
        logger.info(
            "[PROGRESS] elapsed=%.1fm | phase=%s (step=%d/%d, interval=%.2fs) | calls=%d (%.2f/s, 5m=%d, 60m=%d) | "
            "processed=%d (public=%d (%.1f%%, empty=%d), private=%d) | items=%d | 429_walls=%d",
            elapsed_s / 60.0,
            pacer.phase,
            pacer.step_index + 1,
            pacer.total_steps,
            pacer.current_interval,
            api_calls,
            api_calls / elapsed_s,
            win["5m"],
            win["60m"],
            players_processed,
            public_players,
            pub_pct,
            public_empty_players,
            private_players,
            item_rows_appended + buffered_item_rows,
            rate_limit_hits,
        )
        _append_telemetry(
            telemetry_jsonl,
            {
                "event": "progress",
                "ts": now_fn().isoformat(),
                "run_id": run_id,
                "elapsed_min": round(elapsed_s / 60.0, 2),
                "phase": pacer.phase,
                "step": pacer.step_index + 1,
                "interval_s": pacer.current_interval,
                "calls_total": api_calls,
                "calls_window": win,
                "players_processed": players_processed,
                "public_players": public_players,
                "public_empty_players": public_empty_players,
                "private_players": private_players,
                "rate_limit_hits": rate_limit_hits,
            },
        )

    def _flush() -> None:
        nonlocal item_rows_appended, sync_state_updated, buffered_item_rows, flush_failed
        if not buffer:
            return
        if dry_run or wishlist_store is None:
            logger.info(
                "[DRY RUN] Would flush %d players (%d wishlist item rows) to BigQuery",
                len(buffer),
                buffered_item_rows,
            )
            buffer.clear()
            buffered_item_rows = 0
            return
        try:
            stats = wishlist_store.flush_wishlist_batch(buffer)
        except BaseException:
            flush_failed = True
            raise
        item_rows_appended += stats.item_rows_appended
        sync_state_updated += stats.sync_state_updated
        elapsed_s = max(0.001, clock_fn() - start_clock)
        pub_pct = (100.0 * public_players / players_processed) if players_processed else 0.0
        avg_items = (item_rows_appended / public_players) if public_players else 0.0
        logger.info(
            "Flushed %d players across %d bucket(s) (items=+%d, state=%d | elapsed=%.1fm | "
            "phase=%s interval=%.2fs | calls=%d (%.2f/s) | total=%d, public=%d (%.1f%%, empty=%d), private=%d, avg_items=%.1f)",
            stats.players_flushed,
            stats.buckets_touched,
            stats.item_rows_appended,
            stats.sync_state_updated,
            elapsed_s / 60.0,
            pacer.phase,
            pacer.current_interval,
            api_calls,
            api_calls / elapsed_s,
            players_processed,
            public_players,
            pub_pct,
            public_empty_players,
            private_players,
            avg_items,
        )
        buffer.clear()
        buffered_item_rows = 0

    def _record_run(*, status: str, error_message: str | None = None) -> None:
        if app_store is None or dry_run:
            return
        app_store.record_run(
            PipelineRunRecord(
                run_id=run_id,
                pipeline_name=PIPELINE_NAME,
                sync_mode=f"{mode}:{profile_filter}",
                started_at=started_at,
                finished_at=now_fn(),
                status=status,
                if_modified_since_unix=None,
                watermark_unix=None,
                apps_fetched=players_processed,
                apps_inserted=item_rows_appended,
                apps_updated=sync_state_updated,
                error_message=error_message,
            )
        )

    def _run_phase(phase: str) -> None:
        nonlocal candidates_fetched, api_calls, players_processed, public_players, public_empty_players, private_players, buffered_item_rows, rate_limit_hits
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
                assert wishlist_store is not None
                if phase == "panel":
                    steamids = wishlist_store.fetch_panel_player_ids(
                        limit=wave_limit,
                        bucket_min=bucket_min,
                        bucket_max=bucket_max,
                        active_days=active_days,
                        refresh_stale_days=refresh_stale_days,
                        profile_filter=profile_filter,
                    )
                    logger.info(
                        "Panel wave %d: loaded %d due player IDs (buckets=%d..%d, filter=%s, active_days=%s, stale=%dd)",
                        wave_num,
                        len(steamids),
                        bucket_min,
                        bucket_max,
                        profile_filter,
                        active_days if active_days else "all",
                        refresh_stale_days,
                    )
                else:
                    steamids = wishlist_store.fetch_sweep_player_ids(
                        limit=wave_limit,
                        exclude_bucket_min=bucket_min,
                        exclude_bucket_max=bucket_max,
                        active_days=active_days,
                        profile_filter=profile_filter,
                    )
                    logger.info(
                        "Sweep wave %d: loaded %d unsynced player IDs (excluding buckets=%d..%d, filter=%s, active_days=%s)",
                        wave_num,
                        len(steamids),
                        bucket_min,
                        bucket_max,
                        profile_filter,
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
                    now_c = clock_fn()
                    try:
                        result = wishlist_client.fetch_wishlist(sid)
                        now_after = clock_fn()
                        rolling_calls.record(now_after)
                        if lockout_start is not None:
                            lockout_min = (now_after - lockout_start) / 60.0
                            logger.info(
                                "[STAIRCASE] Recovered HTTP 200 after %.1fm lockout (%d probe(s)) | "
                                "continuing in phase=%s at interval=%.2fs",
                                lockout_min,
                                probes_this_lockout,
                                pacer.phase,
                                pacer.current_interval,
                            )
                            _append_telemetry(
                                telemetry_jsonl,
                                {
                                    "event": "cooldown_recovered",
                                    "ts": now_fn().isoformat(),
                                    "run_id": run_id,
                                    "lockout_min": round(lockout_min, 2),
                                    "probes": probes_this_lockout,
                                    "phase": pacer.phase,
                                    "interval_s": pacer.current_interval,
                                },
                            )
                        else:
                            promoted, old_i, new_i = pacer.record_success(now_after)
                            if promoted:
                                _apply_interval(new_i)
                                win = rolling_calls.counts(now_after)
                                logger.info(
                                    "[STAIRCASE] Step %d/%d held clean for %.1fm; speeding up %.2fs -> %.2fs (calls_5m=%d, 60m=%d)",
                                    pacer.step_index,
                                    pacer.total_steps,
                                    step_minutes,
                                    old_i,
                                    new_i,
                                    win["5m"],
                                    win["60m"],
                                )
                                _append_telemetry(
                                    telemetry_jsonl,
                                    {
                                        "event": "step_promoted",
                                        "ts": now_fn().isoformat(),
                                        "run_id": run_id,
                                        "step": pacer.step_index + 1,
                                        "old_interval_s": old_i,
                                        "new_interval_s": new_i,
                                        "calls_window": win,
                                        "calls_total": api_calls + 1,
                                    },
                                )
                        break
                    except SteamApiError as exc:
                        is_throttle = exc.status_code in {429, 403}
                        if not is_throttle or not cooldown_schedule_seconds or max_cooldown_probes <= 0:
                            raise
                        if lockout_start is None:
                            rate_limit_hits += 1
                            lockout_start = clock_fn()
                            elapsed_m = (lockout_start - start_clock) / 60.0
                            win = rolling_calls.counts(lockout_start)
                            prev_phase = pacer.phase
                            prev_step = pacer.step_index + 1
                            new_phase, old_i, new_i = pacer.on_rate_limit(lockout_start)
                            _apply_interval(new_i)
                            logger.warning(
                                "[STAIRCASE] HTTP %s wall hit at calls=%d (elapsed=%.1fm, prev_phase=%s step=%d/%d interval=%.2fs, "
                                "window 1m=%d 5m=%d 15m=%d 60m=%d); backing off to phase=%s interval=%.2fs (last_clean=%s) "
                                "and flushing %d buffered players.",
                                exc.status_code,
                                api_calls,
                                elapsed_m,
                                prev_phase,
                                prev_step,
                                pacer.total_steps,
                                old_i,
                                win["1m"],
                                win["5m"],
                                win["15m"],
                                win["60m"],
                                new_phase,
                                new_i,
                                f"{pacer.last_clean_interval:.2f}s" if pacer.last_clean_interval is not None else "none",
                                len(buffer),
                            )
                            _flush()
                            scope_status = wishlist_client.probe_scope_keyless()
                            if scope_status == 200:
                                logger.info(
                                    "[STAIRCASE] Scope probe: GetMostPlayedGames returned HTTP 200 while GetWishlist is %s "
                                    "(endpoint-specific limit).",
                                    exc.status_code,
                                )
                            else:
                                logger.warning(
                                    "[STAIRCASE] Scope probe: GetMostPlayedGames returned HTTP %s while GetWishlist is %s "
                                    "(IP-wide limit).",
                                    scope_status,
                                    exc.status_code,
                                )
                            _append_telemetry(
                                telemetry_jsonl,
                                {
                                    "event": "rate_limit_wall",
                                    "ts": now_fn().isoformat(),
                                    "run_id": run_id,
                                    "status_code": exc.status_code,
                                    "elapsed_min": round(elapsed_m, 2),
                                    "calls_total": api_calls,
                                    "calls_window": win,
                                    "prev_phase": prev_phase,
                                    "prev_step": prev_step,
                                    "old_interval_s": old_i,
                                    "new_phase": new_phase,
                                    "new_interval_s": new_i,
                                    "last_clean_interval_s": pacer.last_clean_interval,
                                    "scope_probe_http": scope_status,
                                },
                            )

                        probes_this_lockout += 1
                        if probes_this_lockout > max_cooldown_probes or _budget_exhausted():
                            logger.error(
                                "[STAIRCASE] Still HTTP %s after %.1fm (%d probes); giving up cleanly.",
                                exc.status_code,
                                (clock_fn() - lockout_start) / 60.0,
                                probes_this_lockout - 1,
                            )
                            raise
                        wait_s = _cooldown_wait_for_probe(cooldown_schedule_seconds, probes_this_lockout)
                        logger.warning(
                            "[STAIRCASE] Cooldown probe %d/%d: sleeping %.0fs before retrying steamid=%s",
                            probes_this_lockout,
                            max_cooldown_probes,
                            wait_s,
                            sid,
                        )
                        sleep_fn(wait_s)

                api_calls += 1
                players_processed += 1
                if result.is_public:
                    public_players += 1
                    if result.item_count == 0:
                        public_empty_players += 1
                else:
                    private_players += 1

                buffer.append(WishlistObservation(result=result, snapshot_at=now_fn()))
                buffered_item_rows += len(result.items)
                _maybe_log_progress()

                if len(buffer) >= flush_players or buffered_item_rows >= flush_rows:
                    _flush()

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
            "Interrupted (Ctrl+C). Flushing %d buffered players (%d wishlist item rows) before exiting...",
            len(buffer),
            buffered_item_rows,
        )
    except Exception as exc:
        if buffer and not flush_failed:
            try:
                _flush()
            except Exception as flush_exc:
                logger.error("Failed to flush buffered wishlists after error: %s", redact_secrets(str(flush_exc)))
        try:
            _record_run(status="failed", error_message=redact_secrets(str(exc))[:1000])
        except Exception as rec_exc:
            logger.error("Failed to record failed pipeline run: %s", redact_secrets(str(rec_exc)))
        raise
    finally:
        if buffer and not flush_failed:
            _flush()

    _record_run(status="interrupted" if interrupted else "success")

    summary_event = {
        "event": "run_summary",
        "ts": now_fn().isoformat(),
        "run_id": run_id,
        "status": "interrupted" if interrupted else "success",
        "api_calls": api_calls,
        "players_processed": players_processed,
        "public_players": public_players,
        "public_empty_players": public_empty_players,
        "private_players": private_players,
        "item_rows_appended": item_rows_appended,
        "rate_limit_hits": rate_limit_hits,
        "final_phase": pacer.phase,
        "final_interval_s": pacer.current_interval,
        "last_clean_interval_s": pacer.last_clean_interval,
    }
    _append_telemetry(telemetry_jsonl, summary_event)

    return WishlistSyncResult(
        run_id=run_id,
        mode=mode,
        candidates_fetched=candidates_fetched,
        api_calls=api_calls,
        players_processed=players_processed,
        public_players=public_players,
        public_empty_players=public_empty_players,
        private_players=private_players,
        item_rows_appended=item_rows_appended,
        sync_state_updated=sync_state_updated,
        rate_limit_hits=rate_limit_hits,
        final_phase=pacer.phase,
        final_interval_seconds=pacer.current_interval,
        last_clean_interval_seconds=pacer.last_clean_interval,
        interrupted=interrupted,
        dry_run=dry_run,
    )


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Sync Steam player wishlists (keyless) into BigQuery with staircase rate-limit probing."
    )
    parser.add_argument(
        "--mode",
        choices=["panel", "sweep", "both"],
        default=DEFAULT_MODE,
        help=f"Sync mode: 'panel', 'sweep', or 'both' (default: {DEFAULT_MODE}).",
    )
    parser.add_argument(
        "--profile-filter",
        choices=sorted(VALID_PROFILE_FILTERS),
        default=DEFAULT_PROFILE_FILTER,
        help=f"Candidate visibility filter (default: {DEFAULT_PROFILE_FILTER}).",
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
        help=f"Panel revisit cadence in days for public players (default: {DEFAULT_REFRESH_STALE_DAYS}).",
    )
    parser.add_argument(
        "--limit",
        "--max-players",
        dest="limit",
        type=int,
        default=DEFAULT_PLAYER_LIMIT,
        help=f"Maximum players to sync in this run (default: {DEFAULT_PLAYER_LIMIT}).",
    )
    parser.add_argument(
        "--flush-players",
        type=int,
        default=DEFAULT_FLUSH_PLAYERS,
        help=f"Flush to BigQuery after this many players buffered (default: {DEFAULT_FLUSH_PLAYERS}).",
    )
    parser.add_argument(
        "--flush-rows",
        type=int,
        default=DEFAULT_FLUSH_ROWS,
        help=f"Flush early if this many wishlist item rows are buffered (default: {DEFAULT_FLUSH_ROWS}).",
    )
    parser.add_argument(
        "--max-calls",
        type=int,
        default=None,
        help="Maximum GetWishlist API calls.",
    )
    parser.add_argument(
        "--max-minutes",
        type=float,
        default=None,
        help="Maximum wall-clock runtime in minutes before flushing and exiting.",
    )
    parser.add_argument(
        "--no-staircase",
        action="store_true",
        help="Disable staircase speed-up ramp and run at fixed --interval (still backs off on 429).",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=None,
        help="Fixed starting interval in seconds (used with --no-staircase, or overrides staircase start).",
    )
    parser.add_argument(
        "--staircase-intervals",
        type=str,
        default=",".join(str(x) for x in DEFAULT_STAIRCASE_INTERVALS),
        help=(
            "Comma-separated descending pacing intervals in seconds for staircase ramp "
            f"(default: {','.join(str(x) for x in DEFAULT_STAIRCASE_INTERVALS)})."
        ),
    )
    parser.add_argument(
        "--step-minutes",
        type=float,
        default=DEFAULT_STEP_MINUTES,
        help=f"Minutes to hold each staircase rung cleanly before speeding up (default: {DEFAULT_STEP_MINUTES}).",
    )
    parser.add_argument(
        "--jitter",
        type=float,
        default=DEFAULT_JITTER_FRACTION,
        help=f"Random +/- jitter fraction on pacing interval (default: {DEFAULT_JITTER_FRACTION}).",
    )
    parser.add_argument(
        "--max-interval",
        type=float,
        default=DEFAULT_MAX_INTERVAL_SECONDS,
        help=f"Maximum backoff pacing interval in seconds (default: {DEFAULT_MAX_INTERVAL_SECONDS}).",
    )
    parser.add_argument(
        "--cooldown-schedule",
        type=str,
        default=",".join(str(int(x)) for x in DEFAULT_COOLDOWN_SCHEDULE_SECONDS),
        help=(
            "Comma-separated widening cooldown probe sleep durations in seconds after 429/403 "
            f"(default: {','.join(str(int(x)) for x in DEFAULT_COOLDOWN_SCHEDULE_SECONDS)})."
        ),
    )
    parser.add_argument(
        "--max-cooldown-probes",
        type=int,
        default=DEFAULT_MAX_COOLDOWN_PROBES,
        help=f"Maximum consecutive cooldown probes per lockout before exiting (default: {DEFAULT_MAX_COOLDOWN_PROBES}).",
    )
    parser.add_argument(
        "--telemetry-jsonl",
        type=Path,
        default=None,
        help="Optional local JSONL file path for logging staircase steps, 429 walls, cooldowns, and progress.",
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
        if args.no_staircase:
            intervals = [args.interval if args.interval is not None else DEFAULT_STAIRCASE_INTERVALS[0]]
            staircase_enabled = False
        else:
            intervals = _parse_float_csv(args.staircase_intervals)
            if args.interval is not None:
                intervals = [args.interval] + [x for x in intervals if x < args.interval]
            staircase_enabled = True

        cooldown_schedule = _parse_float_csv(args.cooldown_schedule)

        settings = Settings.from_env(
            env_file=args.env_file,
            require_bigquery=need_bq,
            require_steam_api_key=False,
        )
        wishlist_store = (
            BigQueryWishlistStore(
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

        with SteamHttpClient(
            api_key=None,
            min_interval_seconds=intervals[0],
            adaptive_pacing=False,
            max_interval_seconds=args.max_interval,
            jitter_fraction=args.jitter,
            retry_on_429=False,
            max_retries=DEFAULT_NETWORK_RETRIES,
            base_backoff_seconds=DEFAULT_BASE_BACKOFF_SECONDS,
        ) as http_client:
            wishlist_client = WishlistClient(http_client)
            result = sync_player_wishlists(
                wishlist_client=wishlist_client,
                wishlist_store=wishlist_store,
                app_store=app_store,
                mode=args.mode,
                profile_filter=args.profile_filter,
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
                staircase_enabled=staircase_enabled,
                staircase_intervals=intervals,
                step_minutes=args.step_minutes,
                max_interval_seconds=args.max_interval,
                cooldown_schedule_seconds=cooldown_schedule,
                max_cooldown_probes=args.max_cooldown_probes,
                telemetry_jsonl=args.telemetry_jsonl,
                dry_run=args.dry_run,
            )

        logger.info(
            "Done (run_id=%s, mode=%s): calls=%d | processed=%d (public=%d, public_empty=%d, private=%d) | "
            "items_appended=%d | state_updated=%d | 429_walls=%d | final=%s@%.2fs (last_clean=%s) | interrupted=%s",
            result.run_id,
            result.mode,
            result.api_calls,
            result.players_processed,
            result.public_players,
            result.public_empty_players,
            result.private_players,
            result.item_rows_appended,
            result.sync_state_updated,
            result.rate_limit_hits,
            result.final_phase,
            result.final_interval_seconds,
            f"{result.last_clean_interval_seconds:.2f}s" if result.last_clean_interval_seconds is not None else "none",
            result.interrupted,
        )
        return 130 if result.interrupted else 0
    except Exception as exc:
        logger.error("Player wishlist sync failed: %s", redact_secrets(str(exc)))
        return 1


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
