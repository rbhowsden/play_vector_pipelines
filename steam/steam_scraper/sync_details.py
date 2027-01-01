"""Chunked metadata enrichment orchestrator and CLI for `steam.app_details`."""

from __future__ import annotations

import argparse
import logging
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from .bq_details_store import BigQueryDetailsStore
from .bq_runs import BigQueryRunLog, PipelineRunRecord
from .config import Settings
from .details import AppDetailRecord, AppDetailsClient
from .http_client import SteamHttpClient, redact_secrets
from .reference import StoreReferenceClient

logger = logging.getLogger(__name__)

PIPELINE_NAME = "app_details"


@dataclass(frozen=True)
class DetailsSyncResult:
    """Summary returned by a completed metadata enrichment run."""

    run_id: str
    tags_loaded: int
    categories_loaded: int
    apps_targeted: int
    apps_fetched: int
    details_inserted: int
    details_updated: int
    history_inserted: int
    flags_cleared: int


def _batched(items: list[int], size: int) -> list[list[int]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


def run_details_sync(
    settings: Settings,
    *,
    limit: int | None = None,
    refresh_stale_days: int | None = None,
    explicit_appids: list[int] | None = None,
    skip_reference: bool = False,
) -> DetailsSyncResult:
    """Enrich pending Steam apps into `app_details` + `app_details_history`."""
    run_id = uuid.uuid4().hex
    started_at = datetime.now(timezone.utc)
    sync_mode = "STALE_REFRESH" if refresh_stale_days is not None else "INCREMENTAL"

    bq_details = BigQueryDetailsStore(
        project_id=settings.gcp_project_id or "",
        dataset=settings.bq_dataset,
        staging_dataset=settings.bq_staging_dataset,
        location=settings.bq_location,
    )
    bq_runs = BigQueryRunLog(
        project_id=settings.gcp_project_id or "",
        dataset=settings.bq_dataset,
        location=settings.bq_location,
    )
    bq_runs.ensure_table()
    bq_details.ensure_tables()

    tags_loaded = 0
    categories_loaded = 0
    apps_fetched = 0
    details_inserted = 0
    details_updated = 0
    history_inserted = 0
    flags_cleared = 0

    try:
        with SteamHttpClient(
            settings.steam_api_key,
            min_interval_seconds=settings.request_interval_seconds,
        ) as http:
            ref_client = StoreReferenceClient(http)
            det_client = AppDetailsClient(
                http,
                language=settings.details_language,
                country_code=settings.details_country_code,
            )

            # 1. Refresh tag & category lookup tables (2 tiny API calls).
            if not skip_reference:
                tags = ref_client.fetch_tags(language=settings.details_language)
                categories = ref_client.fetch_categories(language=settings.details_language)
                ref_ts = datetime.now(timezone.utc)
                tags_loaded = bq_details.replace_tags(tags, ref_ts)
                categories_loaded = bq_details.replace_categories(categories, ref_ts)

            # 2. Select target App IDs to enrich.
            if explicit_appids is not None:
                target_appids = list(dict.fromkeys(explicit_appids))
                if limit is not None:
                    target_appids = target_appids[:limit]
            else:
                target_appids = bq_details.get_pending_appids(
                    limit=limit,
                    refresh_stale_days=refresh_stale_days,
                )

            logger.info(
                "Starting %s run_id=%s mode=%s targets=%d batch_size=%d flush_size=%d",
                PIPELINE_NAME,
                run_id,
                sync_mode,
                len(target_appids),
                settings.details_batch_size,
                settings.details_flush_size,
            )

            # 3. Fetch in batches and flush periodically to BigQuery.
            buffer: list[AppDetailRecord] = []
            batches = _batched(target_appids, settings.details_batch_size)
            for idx, batch in enumerate(batches, 1):
                records = det_client.fetch_batch(batch)
                apps_fetched += len(records)
                buffer.extend(records)
                if len(buffer) >= settings.details_flush_size or idx == len(batches):
                    stats = bq_details.flush_details(buffer, enriched_at=datetime.now(timezone.utc))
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

        bq_runs.record_run(
            PipelineRunRecord(
                run_id=run_id,
                pipeline_name=PIPELINE_NAME,
                sync_mode=sync_mode,
                started_at=started_at,
                finished_at=datetime.now(timezone.utc),
                status="SUCCESS",
                records_fetched=apps_fetched,
                records_inserted=details_inserted,
                records_updated=details_updated,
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
        )
    except Exception as exc:
        safe_msg = redact_secrets(str(exc), settings.steam_api_key)[:1000]
        logger.error("Details sync FAILED run_id=%s: %s", run_id, safe_msg)
        try:
            bq_runs.record_run(
                PipelineRunRecord(
                    run_id=run_id,
                    pipeline_name=PIPELINE_NAME,
                    sync_mode=sync_mode,
                    started_at=started_at,
                    finished_at=datetime.now(timezone.utc),
                    status="FAILED",
                    records_fetched=apps_fetched,
                    records_inserted=details_inserted,
                    records_updated=details_updated,
                    error_message=safe_msg,
                )
            )
        except Exception as record_exc:
            logger.warning("Could not write FAILED run audit row: %s", record_exc)
        raise


def _parse_appids(raw: str | None) -> list[int] | None:
    if not raw:
        return None
    return [int(part.strip()) for part in raw.split(",") if part.strip()]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Enrich pending Steam App IDs with full store metadata into BigQuery."
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of apps to enrich in this run.",
    )
    parser.add_argument(
        "--refresh-stale-days",
        type=int,
        default=None,
        help="Also re-fetch apps whose details are older than N days.",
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
        help="Skip refreshing tags and categories lookup tables.",
    )
    parser.add_argument("--env-file", type=Path, default=None, help="Optional path to .env file.")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging.")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    try:
        settings = Settings.from_env(env_file=args.env_file, require_bigquery=True)
        run_details_sync(
            settings,
            limit=args.limit,
            refresh_stale_days=args.refresh_stale_days,
            explicit_appids=_parse_appids(args.appids),
            skip_reference=args.skip_reference,
        )
    except Exception as exc:
        logger.error("Aborted: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
