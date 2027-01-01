"""Daily-cadence Steam App ID sync orchestrator and CLI."""

from __future__ import annotations

import argparse
import logging
import sys
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pyarrow.parquet as pq

from .applist import AppListClient, AppListFilters
from .bq_store import (
    BigQueryAppStore,
    MergeStats,
    PipelineRunRecord,
    apps_to_arrow_table,
)
from .config import Settings
from .http_client import SteamHttpClient, redact_secrets

logger = logging.getLogger(__name__)

PIPELINE_NAME = "applist"


@dataclass(frozen=True)
class SyncResult:
    """Summary returned by a completed App ID sync run."""

    run_id: str
    sync_mode: str
    if_modified_since_unix: int | None
    watermark_unix: int | None
    apps_fetched: int
    apps_inserted: int
    apps_updated: int
    dry_run: bool


def compute_if_modified_since(
    last_watermark: int | None,
    *,
    full: bool,
    explicit_since: int | None,
    lookback_seconds: int,
) -> tuple[str, int | None]:
    """Decide sync mode and `if_modified_since` Unix timestamp."""
    if full and explicit_since is not None:
        raise ValueError("Cannot specify both --full and --since.")
    if explicit_since is not None:
        return "INCREMENTAL", max(0, int(explicit_since))
    if full or last_watermark is None:
        return "FULL", None
    return "INCREMENTAL", max(0, last_watermark - lookback_seconds)


def run_applist_sync(
    settings: Settings,
    *,
    full: bool = False,
    explicit_since: int | None = None,
    dry_run: bool = False,
    max_pages: int | None = None,
    output_parquet: Path | None = None,
    applist_client: AppListClient | None = None,
    store: BigQueryAppStore | None = None,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
) -> SyncResult:
    """Run one full or incremental Steam App ID sync into BigQuery."""
    if max_pages is not None and not dry_run:
        raise ValueError("--max-pages is only allowed with --dry-run to protect BigQuery watermarks.")

    run_id = uuid.uuid4().hex
    started_at = now_fn()
    if started_at.tzinfo is None:
        started_at = started_at.replace(tzinfo=timezone.utc)
    else:
        started_at = started_at.astimezone(timezone.utc)

    filters = AppListFilters(
        include_games=settings.include_games,
        include_dlc=settings.include_dlc,
        include_software=settings.include_software,
        include_videos=settings.include_videos,
        include_hardware=settings.include_hardware,
    )

    bq_store: BigQueryAppStore | None = None
    last_watermark: int | None = None
    if not dry_run:
        bq_store = store or BigQueryAppStore(
            project_id=settings.gcp_project_id or "",
            dataset=settings.bq_dataset,
            staging_dataset=settings.bq_staging_dataset,
            location=settings.bq_location,
        )
        bq_store.ensure_tables()
        if not full and explicit_since is None:
            last_watermark = bq_store.get_last_watermark(PIPELINE_NAME)

    sync_mode, if_modified_since = compute_if_modified_since(
        last_watermark,
        full=full,
        explicit_since=explicit_since,
        lookback_seconds=settings.lookback_seconds,
    )

    logger.info(
        "Starting %s run_id=%s mode=%s if_modified_since=%s dry_run=%s types=%s",
        PIPELINE_NAME,
        run_id,
        sync_mode,
        if_modified_since,
        dry_run,
        filters.enabled_types(),
    )

    owns_http = applist_client is None
    http_client: SteamHttpClient | None = None
    try:
        if applist_client is None:
            http_client = SteamHttpClient(
                settings.steam_api_key,
                min_interval_seconds=settings.request_interval_seconds,
            )
            client = AppListClient(http_client)
        else:
            client = applist_client

        apps = client.fetch_apps(
            filters=filters,
            if_modified_since=if_modified_since,
            max_results=settings.applist_page_size,
            max_pages=max_pages,
        )

        if output_parquet is not None:
            output_parquet.parent.mkdir(parents=True, exist_ok=True)
            arrow_table = apps_to_arrow_table(apps, synced_at=started_at)
            pq.write_table(arrow_table, output_parquet, compression="snappy")
            logger.info("Wrote %d apps to local Parquet: %s", len(apps), output_parquet)

        if dry_run:
            logger.info("Dry run complete: fetched %d apps (no BigQuery writes).", len(apps))
            for sample in apps[:5]:
                logger.info(
                    "  sample: appid=%d type=%s name=%r last_modified=%d price_change=%d",
                    sample.appid,
                    sample.app_type,
                    sample.name,
                    sample.last_modified_unix,
                    sample.price_change_number,
                )
            return SyncResult(
                run_id=run_id,
                sync_mode=sync_mode,
                if_modified_since_unix=if_modified_since,
                watermark_unix=None,
                apps_fetched=len(apps),
                apps_inserted=0,
                apps_updated=0,
                dry_run=True,
            )

        assert bq_store is not None
        merge_stats = bq_store.upsert_apps(apps, synced_at=started_at) if apps else MergeStats(0, 0)
        watermark_unix = int(started_at.timestamp())
        finished_at = now_fn()

        bq_store.record_run(
            PipelineRunRecord(
                run_id=run_id,
                pipeline_name=PIPELINE_NAME,
                sync_mode=sync_mode,
                started_at=started_at,
                finished_at=finished_at,
                status="SUCCESS",
                if_modified_since_unix=if_modified_since,
                watermark_unix=watermark_unix,
                apps_fetched=len(apps),
                apps_inserted=merge_stats.inserted,
                apps_updated=merge_stats.updated,
                error_message=None,
            )
        )

        logger.info(
            "Sync SUCCESS run_id=%s mode=%s fetched=%d inserted=%d updated=%d watermark=%d",
            run_id,
            sync_mode,
            len(apps),
            merge_stats.inserted,
            merge_stats.updated,
            watermark_unix,
        )
        return SyncResult(
            run_id=run_id,
            sync_mode=sync_mode,
            if_modified_since_unix=if_modified_since,
            watermark_unix=watermark_unix,
            apps_fetched=len(apps),
            apps_inserted=merge_stats.inserted,
            apps_updated=merge_stats.updated,
            dry_run=False,
        )

    except Exception as exc:
        safe_msg = redact_secrets(str(exc), settings.steam_api_key)[:1000]
        logger.error("Sync FAILED run_id=%s: %s", run_id, safe_msg)
        if bq_store is not None:
            try:
                bq_store.record_run(
                    PipelineRunRecord(
                        run_id=run_id,
                        pipeline_name=PIPELINE_NAME,
                        sync_mode=sync_mode,
                        started_at=started_at,
                        finished_at=now_fn(),
                        status="FAILED",
                        if_modified_since_unix=if_modified_since,
                        watermark_unix=None,
                        apps_fetched=0,
                        apps_inserted=0,
                        apps_updated=0,
                        error_message=safe_msg,
                    )
                )
            except Exception as record_exc:
                logger.warning("Could not write FAILED run audit row to BigQuery: %s", record_exc)
        raise
    finally:
        if owns_http and http_client is not None:
            http_client.close()


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Sync Steam App IDs into BigQuery (auto-incremental for daily runs)."
    )
    parser.add_argument(
        "--full",
        action="store_true",
        help="Force a full catalog sync instead of incremental sync from the last watermark.",
    )
    parser.add_argument(
        "--since",
        type=int,
        default=None,
        help="Override if_modified_since with a specific Unix timestamp (seconds).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch from Steam without creating or writing BigQuery tables.",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=None,
        help="Limit pages fetched per app type (requires --dry-run).",
    )
    parser.add_argument(
        "--output-parquet",
        type=Path,
        default=None,
        help="Optional path to also write fetched rows as a local Parquet file.",
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="Optional path to a .env file (defaults to .env in working directory).",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Enable debug logging.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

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
        run_applist_sync(
            settings,
            full=args.full,
            explicit_since=args.since,
            dry_run=args.dry_run,
            max_pages=args.max_pages,
            output_parquet=args.output_parquet,
        )
    except Exception as exc:
        logger.error("Aborted: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
