"""Two-track resumable Steam reviews sync orchestrator and CLI.

Runs identically on a local machine (for zero-cost initial backfill) or on GCP Cloud Run Jobs
(for automated daily incremental syncs). All state lives in BigQuery `review_sync_state`.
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

from .bq_reviews_store import AppReviewSyncState, BigQueryReviewsStore, ReviewsFlushStats
from .bq_store import BigQueryAppStore, PipelineRunRecord
from .config import Settings
from .http_client import SteamHttpClient, redact_secrets
from .reviews import FILTER_UPDATED, ReviewRecord, ReviewsClient

logger = logging.getLogger(__name__)

PIPELINE_NAME = "app_reviews"


@dataclass(frozen=True)
class ReviewsSyncResult:
    """Summary returned by a reviews sync execution."""

    run_id: str
    mode: str
    api_calls: int
    apps_touched: int
    apps_completed_backfill: int
    reviews_fetched: int
    reviews_inserted: int
    reviews_updated: int
    metrics_inserted: int
    interrupted: bool
    dry_run: bool


class _Budget:
    """Tracks API call and wall-clock time budgets cleanly across both tracks."""

    def __init__(
        self,
        *,
        max_calls: int | None,
        max_minutes: float | None,
        clock_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self.max_calls = max_calls
        self.max_seconds = max_minutes * 60.0 if max_minutes is not None else None
        self._clock = clock_fn
        self._start = clock_fn()
        self.calls_made = 0

    def exhausted(self) -> bool:
        if self.max_calls is not None and self.calls_made >= self.max_calls:
            return True
        if self.max_seconds is not None and (self._clock() - self._start) >= self.max_seconds:
            return True
        return False

    def record_call(self) -> None:
        self.calls_made += 1


class _ProgressReporter:
    """Lightweight periodic progress logger (default every 5 minutes)."""

    def __init__(
        self,
        *,
        interval_seconds: float,
        max_calls: int | None,
        clock_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self._interval = interval_seconds
        self._max_calls = max_calls
        self._clock = clock_fn
        self._start = clock_fn()
        self._last_report = self._start

    def maybe_log(
        self,
        *,
        calls: int,
        apps_touched: int,
        apps_completed: int,
        reviews_fetched: int,
        reviews_inserted: int,
        force: bool = False,
    ) -> None:
        now = self._clock()
        if not force and (self._interval <= 0 or (now - self._last_report) < self._interval):
            return
        self._last_report = now
        elapsed_s = max(0.001, now - self._start)
        rate = calls / elapsed_s
        calls_str = f"{calls}/{self._max_calls}" if self._max_calls else str(calls)
        eta_str = ""
        if self._max_calls and rate > 0 and calls < self._max_calls:
            eta_min = (self._max_calls - calls) / rate / 60.0
            eta_str = f" | eta={eta_min:.1f}m"
        logger.info(
            "[PROGRESS] elapsed=%.1fm | calls=%s (%.2f/s) | apps=%d (completed=%d) | "
            "reviews_fetched=%d | bq_inserted=%d%s",
            elapsed_s / 60.0,
            calls_str,
            rate,
            apps_touched,
            apps_completed,
            reviews_fetched,
            reviews_inserted,
            eta_str,
        )


def _utc_now(now_fn: Callable[[], datetime]) -> datetime:
    dt = now_fn()
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def run_reviews_sync(
    settings: Settings,
    *,
    mode: str = "backfill",
    max_calls: int | None = None,
    max_minutes: float | None = None,
    max_pages_per_app: int | None = None,
    target_pages_per_app: int | None = None,
    flush_size: int | None = None,
    progress_interval_seconds: float = 300.0,
    app_limit: int = 5000,
    min_reviews: int = 1,
    max_reviews: int | None = None,
    order: str = "round_robin",
    explicit_appids: list[int] | None = None,
    skip_state_seed: bool = False,
    skip_metrics: bool = False,
    dry_run: bool = False,
    reviews_client: ReviewsClient | None = None,
    reviews_store: BigQueryReviewsStore | None = None,
    runs_store: BigQueryAppStore | None = None,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    clock_fn: Callable[[], float] = time.monotonic,
) -> ReviewsSyncResult:
    """Run Track A (incremental), Track B (backfill), or both within call/time budgets."""
    if mode not in {"incremental", "backfill", "both"}:
        raise ValueError(f"Unsupported mode: {mode!r} (expected 'incremental', 'backfill', or 'both').")
    if dry_run and not explicit_appids:
        raise ValueError("--dry-run requires --appids (e.g. --appids 1145360).")
    effective_flush_size = flush_size if flush_size is not None else settings.reviews_flush_size
    if effective_flush_size < 1:
        raise ValueError("--flush-size must be >= 1.")

    run_id = uuid.uuid4().hex
    started_at = _utc_now(now_fn)
    budget = _Budget(max_calls=max_calls, max_minutes=max_minutes, clock_fn=clock_fn)
    progress = _ProgressReporter(
        interval_seconds=progress_interval_seconds,
        max_calls=max_calls,
        clock_fn=clock_fn,
    )

    bq_reviews: BigQueryReviewsStore | None = None
    bq_runs: BigQueryAppStore | None = None
    reviews_before = 0
    metrics_before: int | None = None

    if not dry_run:
        bq_reviews = reviews_store or BigQueryReviewsStore(
            project_id=settings.gcp_project_id or "",
            dataset=settings.bq_dataset,
            staging_dataset=settings.bq_staging_dataset,
            location=settings.bq_location,
        )
        bq_runs = runs_store or BigQueryAppStore(
            project_id=settings.gcp_project_id or "",
            dataset=settings.bq_dataset,
            staging_dataset=settings.bq_staging_dataset,
            location=settings.bq_location,
        )
        bq_runs.ensure_tables()
        bq_reviews.ensure_tables(skip_metrics=skip_metrics)
        if not skip_state_seed and explicit_appids is None:
            bq_reviews.sync_state_from_catalog()
        reviews_before, metrics_before = bq_reviews.get_table_row_counts(skip_metrics=skip_metrics)

    owns_http = reviews_client is None
    http_client: SteamHttpClient | None = None

    apps_touched = 0
    apps_completed_backfill = 0
    reviews_fetched = 0
    reviews_inserted = 0
    reviews_updated = 0
    metrics_inserted = 0
    interrupted = False

    def _accumulate(stats: ReviewsFlushStats) -> None:
        nonlocal reviews_inserted, reviews_updated, metrics_inserted
        reviews_inserted += stats.reviews_inserted
        reviews_updated += stats.reviews_updated
        metrics_inserted += stats.metrics_inserted

    try:
        if reviews_client is None:
            http_client = SteamHttpClient(
                settings.steam_api_key,
                min_interval_seconds=settings.reviews_interval_seconds,
            )
            client = ReviewsClient(http_client, languages=("all",), num_per_page=100)
        else:
            client = reviews_client

        logger.info(
            "Starting %s run_id=%s mode=%s max_calls=%s max_minutes=%s max_pages_per_app=%s "
            "target_pages_per_app=%s flush_size=%d skip_metrics=%s dry_run=%s",
            PIPELINE_NAME,
            run_id,
            mode,
            max_calls,
            max_minutes,
            max_pages_per_app,
            target_pages_per_app,
            effective_flush_size,
            skip_metrics,
            dry_run,
        )

        # ------------------------------------------------------------------
        # Track A: Daily Incremental (`filter=2`, cursor="*", stop at cutoff)
        # ------------------------------------------------------------------
        if mode in {"incremental", "both"} and not budget.exhausted():
            if dry_run:
                inc_candidates = [
                    AppReviewSyncState(
                        appid=a,
                        tier="HOT",
                        catalog_review_count=0,
                        last_synced_catalog_review_count=None,
                        high_watermark_updated_unix=int(started_at.timestamp()) - 86400,
                        backfill_cursor=None,
                        backfill_floor_updated_unix=None,
                        backfill_complete=False,
                        total_pages_fetched=0,
                        total_reviews_fetched=0,
                        last_incremental_at=None,
                        last_backfill_at=None,
                    )
                    for a in (explicit_appids or [])
                ]
            elif explicit_appids is not None:
                assert bq_reviews is not None
                inc_candidates = [
                    s
                    for s in bq_reviews.get_states_for_appids(explicit_appids)
                    if s.high_watermark_updated_unix is not None
                ]
            else:
                assert bq_reviews is not None
                inc_candidates = bq_reviews.get_due_incremental_apps(limit=app_limit)

            logger.info("Track A (incremental): %d due app(s)", len(inc_candidates))
            inc_new_buffer: list[ReviewRecord] = []
            inc_edits_buffer: list[ReviewRecord] = []
            inc_dirty_states: list[AppReviewSyncState] = []
            inc_aborted = False

            def _flush_inc() -> None:
                if dry_run or (not inc_new_buffer and not inc_edits_buffer and not inc_dirty_states):
                    return
                assert bq_reviews is not None
                _accumulate(
                    bq_reviews.flush_incremental_chunk(
                        inc_new_buffer,
                        inc_edits_buffer,
                        inc_dirty_states,
                        scraped_at=_utc_now(now_fn),
                        skip_metrics=skip_metrics,
                    )
                )
                inc_new_buffer.clear()
                inc_edits_buffer.clear()
                inc_dirty_states.clear()

            try:
                for state in inc_candidates:
                    if budget.exhausted():
                        break
                    assert state.high_watermark_updated_unix is not None
                    old_watermark = state.high_watermark_updated_unix
                    cutoff = max(0, old_watermark - settings.reviews_overlap_seconds)
                    cursor = "*"
                    newest_ts = old_watermark
                    pages_this_app = 0
                    reached_cutoff = False
                    app_reviews: list[ReviewRecord] = []

                    while not budget.exhausted():
                        page = client.fetch_page(
                            state.appid,
                            cursor=cursor,
                            filter_mode=FILTER_UPDATED,
                        )
                        budget.record_call()
                        pages_this_app += 1

                        if not page.reviews:
                            reached_cutoff = True
                            break

                        if pages_this_app == 1:
                            newest_ts = max(newest_ts, max(r.timestamp_updated_unix for r in page.reviews))

                        kept = [r for r in page.reviews if r.timestamp_updated_unix >= cutoff]
                        app_reviews.extend(kept)
                        reviews_fetched += len(kept)

                        progress.maybe_log(
                            calls=budget.calls_made,
                            apps_touched=apps_touched,
                            apps_completed=apps_completed_backfill,
                            reviews_fetched=reviews_fetched,
                            reviews_inserted=reviews_inserted,
                        )

                        oldest_on_page = min(r.timestamp_updated_unix for r in page.reviews)
                        if oldest_on_page < cutoff or page.next_cursor is None:
                            reached_cutoff = True
                            break
                        cursor = page.next_cursor

                    if reached_cutoff:
                        apps_touched += 1
                        for rec in app_reviews:
                            if rec.timestamp_created_unix > old_watermark and rec.timestamp_updated_unix > old_watermark:
                                inc_new_buffer.append(rec)
                            else:
                                inc_edits_buffer.append(rec)
                        state.high_watermark_updated_unix = newest_ts
                        state.last_synced_catalog_review_count = state.catalog_review_count
                        state.last_incremental_at = _utc_now(now_fn)
                        inc_dirty_states.append(state)

                    if (
                        len(inc_new_buffer) + len(inc_edits_buffer) >= effective_flush_size
                        or len(inc_dirty_states) >= 1000
                    ):
                        _flush_inc()
            except KeyboardInterrupt:
                interrupted = True
                logger.warning("KeyboardInterrupt received during Track A; flushing buffered reviews...")
            except BaseException:
                inc_aborted = True
                raise
            finally:
                if not inc_aborted:
                    _flush_inc()
                progress.maybe_log(
                    calls=budget.calls_made,
                    apps_touched=apps_touched,
                    apps_completed=apps_completed_backfill,
                    reviews_fetched=reviews_fetched,
                    reviews_inserted=reviews_inserted,
                    force=True,
                )

        # ------------------------------------------------------------------
        # Track B: Resumable Historical Backfill (`filter=2`, backfill_cursor)
        # ------------------------------------------------------------------
        if mode in {"backfill", "both"} and not interrupted and not budget.exhausted():
            bf_buffer: list[ReviewRecord] = []
            bf_dirty_states: list[AppReviewSyncState] = []
            first_wave = True
            bf_aborted = False

            def _flush_bf() -> None:
                if dry_run or (not bf_buffer and not bf_dirty_states):
                    return
                assert bq_reviews is not None
                _accumulate(
                    bq_reviews.flush_backfill_chunk(
                        bf_buffer,
                        bf_dirty_states,
                        scraped_at=_utc_now(now_fn),
                        skip_metrics=skip_metrics,
                    )
                )
                bf_buffer.clear()
                bf_dirty_states.clear()

            try:
                while not budget.exhausted():
                    if dry_run:
                        if not first_wave:
                            break
                        bf_candidates = [
                            AppReviewSyncState(
                                appid=a,
                                tier="HOT",
                                catalog_review_count=0,
                                last_synced_catalog_review_count=None,
                                high_watermark_updated_unix=None,
                                backfill_cursor=None,
                                backfill_floor_updated_unix=None,
                                backfill_complete=False,
                                total_pages_fetched=0,
                                total_reviews_fetched=0,
                                last_incremental_at=None,
                                last_backfill_at=None,
                            )
                            for a in (explicit_appids or [])
                        ]
                    elif explicit_appids is not None:
                        if not first_wave:
                            break
                        assert bq_reviews is not None
                        bf_candidates = [
                            s
                            for s in bq_reviews.get_states_for_appids(explicit_appids)
                            if not s.backfill_complete
                            and (target_pages_per_app is None or s.total_pages_fetched < target_pages_per_app)
                        ]
                    else:
                        assert bq_reviews is not None
                        bf_candidates = bq_reviews.get_backfill_candidates(
                            limit=app_limit,
                            min_reviews=min_reviews,
                            max_reviews=max_reviews,
                            max_total_pages=target_pages_per_app,
                            order=order,
                        )
                    first_wave = False

                    if not bf_candidates:
                        logger.info("Track B (backfill): no remaining candidate apps matching criteria.")
                        break

                    logger.info(
                        "Track B (backfill): %d candidate app(s) (order=%s min_reviews=%d max_reviews=%s target_pages=%s)",
                        len(bf_candidates),
                        order,
                        min_reviews,
                        max_reviews,
                        target_pages_per_app,
                    )

                    progressed_this_wave = False
                    for state in bf_candidates:
                        if budget.exhausted():
                            break
                        if target_pages_per_app is not None and state.total_pages_fetched >= target_pages_per_app:
                            continue

                        cursor = state.backfill_cursor or "*"
                        is_first_ever = (
                            state.high_watermark_updated_unix is None and state.backfill_cursor is None
                        )
                        pages_this_app = 0
                        app_reviews_this_run = 0
                        touched_this_app = False

                        while not budget.exhausted():
                            if max_pages_per_app is not None and pages_this_app >= max_pages_per_app:
                                break
                            if (
                                target_pages_per_app is not None
                                and state.total_pages_fetched >= target_pages_per_app
                            ):
                                break
                            page = client.fetch_page(
                                state.appid,
                                cursor=cursor,
                                filter_mode=FILTER_UPDATED,
                            )
                            budget.record_call()
                            pages_this_app += 1
                            if not touched_this_app:
                                touched_this_app = True
                                apps_touched += 1
                                bf_dirty_states.append(state)
                            progressed_this_wave = True
                            now_ts = _utc_now(now_fn)

                            if page.reviews:
                                if is_first_ever and pages_this_app == 1:
                                    state.high_watermark_updated_unix = max(
                                        r.timestamp_updated_unix for r in page.reviews
                                    )
                                    state.last_incremental_at = now_ts
                                    state.last_synced_catalog_review_count = state.catalog_review_count

                                state.backfill_floor_updated_unix = min(
                                    r.timestamp_updated_unix for r in page.reviews
                                )
                                state.total_pages_fetched += 1
                                state.total_reviews_fetched += len(page.reviews)
                                app_reviews_this_run += len(page.reviews)
                                state.last_backfill_at = now_ts
                                bf_buffer.extend(page.reviews)
                                reviews_fetched += len(page.reviews)

                            progress.maybe_log(
                                calls=budget.calls_made,
                                apps_touched=apps_touched,
                                apps_completed=apps_completed_backfill,
                                reviews_fetched=reviews_fetched,
                                reviews_inserted=reviews_inserted,
                            )

                            reached_total = (
                                is_first_ever
                                and page.total_matching is not None
                                and page.total_matching > 0
                                and app_reviews_this_run >= page.total_matching
                            )
                            if not page.reviews or page.next_cursor is None or reached_total:
                                state.backfill_complete = True
                                state.backfill_cursor = None
                                state.last_backfill_at = now_ts
                                apps_completed_backfill += 1
                                break

                            state.backfill_cursor = page.next_cursor
                            cursor = page.next_cursor

                        if not dry_run and (
                            len(bf_buffer) >= effective_flush_size or len(bf_dirty_states) >= 1000
                        ):
                            _flush_bf()
                            logger.info(
                                "Backfill checkpoint: calls=%d apps=%d completed=%d fetched=%d inserted=%d",
                                budget.calls_made,
                                apps_touched,
                                apps_completed_backfill,
                                reviews_fetched,
                                reviews_inserted,
                            )

                    # Flush at wave boundary so next candidate query sees updated state in BigQuery.
                    _flush_bf()
                    if not progressed_this_wave or len(bf_candidates) < app_limit:
                        break
            except KeyboardInterrupt:
                interrupted = True
                logger.warning("KeyboardInterrupt received during Track B; flushing buffered reviews...")
            except Exception:
                bf_aborted = True
                raise
            finally:
                if not bf_aborted:
                    _flush_bf()
                progress.maybe_log(
                    calls=budget.calls_made,
                    apps_touched=apps_touched,
                    apps_completed=apps_completed_backfill,
                    reviews_fetched=reviews_fetched,
                    reviews_inserted=reviews_inserted,
                    force=True,
                )

        if not dry_run and bq_reviews is not None:
            bq_reviews.verify_batch_integrity(
                reviews_before=reviews_before,
                metrics_before=metrics_before,
                expected_reviews_added=reviews_inserted,
                expected_metrics_added=metrics_inserted,
                skip_metrics=skip_metrics,
            )

        if not dry_run and bq_runs is not None:
            finished_at = _utc_now(now_fn)
            bq_runs.record_run(
                PipelineRunRecord(
                    run_id=run_id,
                    pipeline_name=PIPELINE_NAME,
                    sync_mode=mode.upper(),
                    started_at=started_at,
                    finished_at=finished_at,
                    status="INTERRUPTED" if interrupted else "SUCCESS",
                    if_modified_since_unix=None,
                    watermark_unix=int(started_at.timestamp()),
                    apps_fetched=reviews_fetched,
                    apps_inserted=reviews_inserted,
                    apps_updated=reviews_updated,
                    error_message="Interrupted by user (buffers flushed cleanly)" if interrupted else None,
                )
            )

        logger.info(
            "Reviews sync %s run_id=%s mode=%s calls=%d apps=%d backfill_done=%d "
            "fetched=%d inserted=%d updated=%d metrics=%d",
            "INTERRUPTED" if interrupted else "SUCCESS",
            run_id,
            mode,
            budget.calls_made,
            apps_touched,
            apps_completed_backfill,
            reviews_fetched,
            reviews_inserted,
            reviews_updated,
            metrics_inserted,
        )
        return ReviewsSyncResult(
            run_id=run_id,
            mode=mode,
            api_calls=budget.calls_made,
            apps_touched=apps_touched,
            apps_completed_backfill=apps_completed_backfill,
            reviews_fetched=reviews_fetched,
            reviews_inserted=reviews_inserted,
            reviews_updated=reviews_updated,
            metrics_inserted=metrics_inserted,
            interrupted=interrupted,
            dry_run=dry_run,
        )

    except Exception as exc:
        safe_msg = redact_secrets(str(exc), settings.steam_api_key)[:1000]
        logger.error("Reviews sync FAILED run_id=%s: %s", run_id, safe_msg)
        if bq_runs is not None:
            try:
                bq_runs.record_run(
                    PipelineRunRecord(
                        run_id=run_id,
                        pipeline_name=PIPELINE_NAME,
                        sync_mode=mode.upper(),
                        started_at=started_at,
                        finished_at=_utc_now(now_fn),
                        status="FAILED",
                        if_modified_since_unix=None,
                        watermark_unix=None,
                        apps_fetched=reviews_fetched,
                        apps_inserted=reviews_inserted,
                        apps_updated=reviews_updated,
                        error_message=safe_msg,
                    )
                )
            except Exception as record_exc:
                logger.warning("Could not record FAILED run row: %s", record_exc)
        raise
    finally:
        if owns_http and http_client is not None:
            http_client.close()


def _parse_appids(raw: str | None) -> list[int] | None:
    if not raw:
        return None
    return [int(part.strip()) for part in raw.split(",") if part.strip()]


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Two-track Steam reviews sync into BigQuery (backfill + daily incremental)."
    )
    parser.add_argument(
        "--mode",
        choices=("backfill", "incremental", "both"),
        default="backfill",
        help="Track to run: 'backfill', 'incremental', or 'both' (default: backfill).",
    )
    parser.add_argument(
        "--max-calls",
        type=int,
        default=None,
        help="Stop cleanly after at most N Steam API calls.",
    )
    parser.add_argument(
        "--max-minutes",
        type=float,
        default=None,
        help="Stop cleanly after at most M wall-clock minutes.",
    )
    parser.add_argument(
        "--max-pages-per-app",
        type=int,
        default=None,
        help="Cap pages fetched per game in this single run (e.g. 5 = 500 reviews/game this run).",
    )
    parser.add_argument(
        "--target-pages-per-app",
        type=int,
        default=None,
        help="Cap TOTAL pages per game across all runs (e.g. 5 = stop once each game reaches 500 reviews total).",
    )
    parser.add_argument(
        "--flush-size",
        type=int,
        default=None,
        help="Buffer this many reviews before flushing to BigQuery (default: STEAM_REVIEWS_FLUSH_SIZE = 100000).",
    )
    parser.add_argument(
        "--progress-interval-seconds",
        type=float,
        default=300.0,
        help="Emit a [PROGRESS] heartbeat log every N seconds (default: 300 = 5 min).",
    )
    parser.add_argument(
        "--app-limit",
        type=int,
        default=5000,
        help="Max candidate apps pulled from review_sync_state per run (default: 5000).",
    )
    parser.add_argument(
        "--min-reviews",
        type=int,
        default=1,
        help="Backfill filter: minimum catalog_review_count (default: 1).",
    )
    parser.add_argument(
        "--max-reviews",
        type=int,
        default=None,
        help="Backfill filter: optional maximum catalog_review_count.",
    )
    parser.add_argument(
        "--order",
        choices=("round_robin", "largest", "smallest"),
        default="round_robin",
        help="Backfill ordering: round_robin (breadth-first, default), largest, or smallest.",
    )
    parser.add_argument(
        "--appids",
        type=str,
        default=None,
        help="Comma-separated App IDs to target explicitly (e.g. 1145360,1245620).",
    )
    parser.add_argument(
        "--skip-state-seed",
        action="store_true",
        help="Skip refreshing review_sync_state from steam_app_details before fetching.",
    )
    parser.add_argument(
        "--skip-metrics",
        action="store_true",
        help="Skip writing to disposable steam_review_metrics (only write core steam_reviews).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch from Steam without touching BigQuery (requires --appids).",
    )
    parser.add_argument("--env-file", type=Path, default=None, help="Optional path to .env file.")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    try:
        settings = Settings.from_env(
            env_file=args.env_file,
            require_bigquery=not args.dry_run,
        )
        run_reviews_sync(
            settings,
            mode=args.mode,
            max_calls=args.max_calls,
            max_minutes=args.max_minutes,
            max_pages_per_app=args.max_pages_per_app,
            target_pages_per_app=args.target_pages_per_app,
            flush_size=args.flush_size,
            progress_interval_seconds=args.progress_interval_seconds,
            app_limit=args.app_limit,
            min_reviews=args.min_reviews,
            max_reviews=args.max_reviews,
            order=args.order,
            explicit_appids=_parse_appids(args.appids),
            skip_state_seed=args.skip_state_seed,
            skip_metrics=args.skip_metrics,
            dry_run=args.dry_run,
        )
    except Exception as exc:
        logger.error("Aborted: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
