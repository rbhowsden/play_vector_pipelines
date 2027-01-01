"""Chunked, resumable Steam metadata enricher (tags, categories, details, history)."""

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

from .bq_details_store import BigQueryDetailsStore, details_to_arrow_table
from .bq_store import BigQueryAppStore, PipelineRunRecord
from .config import Settings
from .details import AppDetailRecord, AppDetailsClient
from .http_client import SteamHttpClient, redact_secrets
from .reference import StoreReferenceClient

logger = logging.getLogger(__name__)

PIPELINE_NAME = "app_details"


@dataclass(frozen=True)
class DetailsSyncResult:
    """Summary returned by a metadata enrichment run."""

    run_id: str
    tags_loaded: int
    categories_loaded: int
    apps_targeted: int
    apps_fetched: int
    details_inserted: int
    details_updated: int
    history_inserted: int
    flags_cleared: int
    dry_run: bool


def _batched(items: list[int], size: int) -> list[list[int]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def run_details_sync(
    settings: Settings,
    *,
    limit: int | None = None,
    refresh_stale_days: int | None = None,
    explicit_appids: list[int] | None = None,
    skip_reference: bool = False,
    dry_run: bool = False,
    output_parquet: Path | None = None,
    details_client: AppDetailsClient | None = None,
    reference_client: StoreReferenceClient | None = None,
    details_store: BigQueryDetailsStore | None = None,
    runs_store: BigQueryAppStore | None = None,
    now_fn: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
) -> DetailsSyncResult:
    """Enrich pending Steam apps into `steam_app_details` + `steam_app_details_history`."""
    if dry_run and not explicit_appids:
        raise ValueError("--dry-run requires --appids (e.g. --appids 1145360,1245620) since BigQuery is skipped.")

    run_id = uuid.uuid4().hex
    started_at = now_fn()
    if started_at.tzinfo is None:
        started_at = started_at.replace(tzinfo=timezone.utc)
    else:
        started_at = started_at.astimezone(timezone.utc)

    bq_details: BigQueryDetailsStore | None = None
    bq_runs: BigQueryAppStore | None = None

    if not dry_run:
        bq_details = details_store or BigQueryDetailsStore(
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
        bq_details.ensure_tables()

    owns_http = details_client is None or (not skip_reference and reference_client is None)
    http_client: SteamHttpClient | None = None

    tags_loaded = 0
    categories_loaded = 0
    apps_fetched = 0
    details_inserted = 0
    details_updated = 0
    history_inserted = 0
    flags_cleared = 0
    sync_mode = "STALE_REFRESH" if refresh_stale_days is not None else "INCREMENTAL"

    try:
        if owns_http:
            http_client = SteamHttpClient(
                settings.steam_api_key,
                min_interval_seconds=settings.request_interval_seconds,
            )
        ref_client = reference_client or (StoreReferenceClient(http_client) if http_client else None)
        det_client = details_client or (
            AppDetailsClient(
                http_client,  # type: ignore[arg-type]
                language=settings.details_language,
                country_code=settings.details_country_code,
            )
        )

        # 1. Refresh tag & category lookup tables (2 tiny API calls).
        if not skip_reference and ref_client is not None:
            tags = ref_client.fetch_tags(language=settings.details_language)
            categories = ref_client.fetch_categories(language=settings.details_language)
            if not dry_run and bq_details is not None:
                ref_ts = now_fn()
                tags_loaded = bq_details.replace_tags(tags, ref_ts)
                categories_loaded = bq_details.replace_categories(categories, ref_ts)
            else:
                tags_loaded = len(tags)
                categories_loaded = len(categories)

        # 2. Select target App IDs to enrich.
        if explicit_appids is not None:
            target_appids = list(dict.fromkeys(explicit_appids))
            if limit is not None:
                target_appids = target_appids[:limit]
        else:
            assert bq_details is not None
            target_appids = bq_details.get_pending_appids(
                limit=limit,
                refresh_stale_days=refresh_stale_days,
            )

        logger.info(
            "Starting %s run_id=%s mode=%s targets=%d batch_size=%d flush_size=%d dry_run=%s",
            PIPELINE_NAME,
            run_id,
            sync_mode,
            len(target_appids),
            settings.details_batch_size,
            settings.details_flush_size,
            dry_run,
        )

        # 3. Fetch in batches of `details_batch_size` and flush every `details_flush_size` apps.
        buffer: list[AppDetailRecord] = []
        all_dry_run_records: list[AppDetailRecord] = []
        batches = _batched(target_appids, settings.details_batch_size)

        for idx, batch in enumerate(batches, 1):
            records = det_client.fetch_batch(batch)
            apps_fetched += len(records)
            if dry_run:
                all_dry_run_records.extend(records)
            else:
                buffer.extend(records)
                if len(buffer) >= settings.details_flush_size or idx == len(batches):
                    assert bq_details is not None
                    stats = bq_details.flush_details(buffer, enriched_at=now_fn())
                    details_inserted += stats.details_inserted
                    details_updated += stats.details_updated
                    history_inserted += stats.history_inserted
                    flags_cleared += stats.flags_cleared
                    buffer.clear()

            if idx % 10 == 0 or idx == len(batches):
                logger.info(
                    "Details progress: batch %d/%d | fetched=%d/%d | ins=%d upd=%d hist=%d",
                    idx,
                    len(batches),
                    apps_fetched,
                    len(target_appids),
                    details_inserted,
                    details_updated,
                    history_inserted,
                )

        if output_parquet is not None:
            records_to_write = all_dry_run_records if dry_run else buffer
            if records_to_write:
                output_parquet.parent.mkdir(parents=True, exist_ok=True)
                pq.write_table(
                    details_to_arrow_table(records_to_write, enriched_at=started_at),
                    output_parquet,
                    compression="snappy",
                )
                logger.info("Wrote %d detail rows to %s", len(records_to_write), output_parquet)

        if dry_run:
            for sample in all_dry_run_records[:5]:
                logger.info(
                    "  sample: appid=%d ok=%d name=%r price=%s reviews=%s tags=%d screenshots=%d",
                    sample.appid,
                    sample.fetch_success_code,
                    sample.name,
                    sample.formatted_final_price,
                    sample.review_count,
                    len(sample.tag_ids),
                    len(sample.screenshot_urls),
                )
            return DetailsSyncResult(
                run_id=run_id,
                tags_loaded=tags_loaded,
                categories_loaded=categories_loaded,
                apps_targeted=len(target_appids),
                apps_fetched=apps_fetched,
                details_inserted=0,
                details_updated=0,
                history_inserted=0,
                flags_cleared=0,
                dry_run=True,
            )

        assert bq_runs is not None
        finished_at = now_fn()
        bq_runs.record_run(
            PipelineRunRecord(
                run_id=run_id,
                pipeline_name=PIPELINE_NAME,
                sync_mode=sync_mode,
                started_at=started_at,
                finished_at=finished_at,
                status="SUCCESS",
                if_modified_since_unix=None,
                watermark_unix=int(started_at.timestamp()),
                apps_fetched=apps_fetched,
                apps_inserted=details_inserted,
                apps_updated=details_updated,
                error_message=None,
            )
        )

        logger.info(
            "Details sync SUCCESS run_id=%s fetched=%d inserted=%d updated=%d history=%d cleared=%d",
            run_id,
            apps_fetched,
            details_inserted,
            details_updated,
            history_inserted,
            flags_cleared,
        )
        return DetailsSyncResult(
            run_id=run_id,
            tags_loaded=tags_loaded,
            categories_loaded=categories_loaded,
            apps_targeted=len(target_appids),
            apps_fetched=apps_fetched,
            details_inserted=details_inserted,
            details_updated=details_updated,
            history_inserted=history_inserted,
            flags_cleared=flags_cleared,
            dry_run=False,
        )

    except Exception as exc:
        safe_msg = redact_secrets(str(exc), settings.steam_api_key)[:1000]
        logger.error("Details sync FAILED run_id=%s: %s", run_id, safe_msg)
        if bq_runs is not None:
            try:
                bq_runs.record_run(
                    PipelineRunRecord(
                        run_id=run_id,
                        pipeline_name=PIPELINE_NAME,
                        sync_mode=sync_mode,
                        started_at=started_at,
                        finished_at=now_fn(),
                        status="FAILED",
                        if_modified_since_unix=None,
                        watermark_unix=None,
                        apps_fetched=apps_fetched,
                        apps_inserted=details_inserted,
                        apps_updated=details_updated,
                        error_message=safe_msg,
                    )
                )
            except Exception as record_exc:
                logger.warning("Could not write FAILED run audit row: %s", record_exc)
        raise
    finally:
        if http_client is not None:
            http_client.close()


def _parse_appids(raw: str | None) -> list[int] | None:
    if not raw:
        return None
    return [int(part.strip()) for part in raw.split(",") if part.strip()]


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Enrich pending Steam App IDs with full store metadata into BigQuery."
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of apps to enrich in this run (useful for smoke tests or bounded batches).",
    )
    parser.add_argument(
        "--refresh-stale-days",
        type=int,
        default=None,
        help="Also re-fetch apps whose details are older than N days (for rolling price/review freshness).",
    )
    parser.add_argument(
        "--appids",
        type=str,
        default=None,
        help="Comma-separated App IDs to enrich explicitly (e.g. 1145360,1245620).",
    )
    parser.add_argument(
        "--skip-reference",
        action="store_true",
        help="Skip refreshing steam_tags and steam_categories lookup tables.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch from Steam without touching BigQuery (requires --appids).",
    )
    parser.add_argument(
        "--output-parquet",
        type=Path,
        default=None,
        help="Optional local Parquet path (mainly for --dry-run inspection).",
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
        run_details_sync(
            settings,
            limit=args.limit,
            refresh_stale_days=args.refresh_stale_days,
            explicit_appids=_parse_appids(args.appids),
            skip_reference=args.skip_reference,
            dry_run=args.dry_run,
            output_parquet=args.output_parquet,
        )
    except Exception as exc:
        logger.error("Aborted: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
