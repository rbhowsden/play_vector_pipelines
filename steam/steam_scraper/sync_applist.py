"""Daily full Steam App ID sync orchestrator and CLI."""

from __future__ import annotations

import argparse
import logging
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

from .applist import AppListClient
from .bq_runs import BigQueryRunLog, PipelineRunRecord
from .bq_store import BigQueryAppStore, MergeStats
from .config import Settings
from .http_client import SteamHttpClient, redact_secrets

logger = logging.getLogger(__name__)

PIPELINE_NAME = "applist"


def run_applist_sync(settings: Settings) -> MergeStats:
    """Fetch the full Steam catalog into staging, log per-field diffs, and MERGE into `apps`."""
    run_id = uuid.uuid4().hex
    started_at = datetime.now(timezone.utc)

    bq_store = BigQueryAppStore(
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
    bq_store.ensure_tables()
    bq_runs.ensure_table()

    logger.info("Starting %s run_id=%s", PIPELINE_NAME, run_id)
    try:
        with SteamHttpClient(
            settings.steam_api_key,
            min_interval_seconds=settings.request_interval_seconds,
        ) as http:
            apps = AppListClient(http).fetch_apps()

        stats = bq_store.upsert_apps(apps, synced_at=started_at)
        bq_runs.record_run(
            PipelineRunRecord(
                run_id=run_id,
                pipeline_name=PIPELINE_NAME,
                sync_mode="FULL",
                started_at=started_at,
                finished_at=datetime.now(timezone.utc),
                status="SUCCESS",
                records_fetched=len(apps),
                records_inserted=stats.inserted,
                records_updated=stats.updated,
            )
        )
        logger.info(
            "Sync SUCCESS run_id=%s fetched=%d inserted=%d updated=%d history=%d",
            run_id,
            len(apps),
            stats.inserted,
            stats.updated,
            stats.history_inserted,
        )
        return stats
    except Exception as exc:
        safe_msg = redact_secrets(str(exc), settings.steam_api_key)[:1000]
        logger.error("Sync FAILED run_id=%s: %s", run_id, safe_msg)
        try:
            bq_runs.record_run(
                PipelineRunRecord(
                    run_id=run_id,
                    pipeline_name=PIPELINE_NAME,
                    sync_mode="FULL",
                    started_at=started_at,
                    finished_at=datetime.now(timezone.utc),
                    status="FAILED",
                    records_fetched=0,
                    records_inserted=0,
                    records_updated=0,
                    error_message=safe_msg,
                )
            )
        except Exception as record_exc:
            logger.warning("Could not write FAILED run audit row to BigQuery: %s", record_exc)
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Sync the full Steam App ID catalog into BigQuery (staging load + history + MERGE)."
    )
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="Optional path to a .env file (defaults to .env in working directory).",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging.")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    try:
        settings = Settings.from_env(env_file=args.env_file, require_bigquery=True)
        run_applist_sync(settings)
    except Exception as exc:
        logger.error("Aborted: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
