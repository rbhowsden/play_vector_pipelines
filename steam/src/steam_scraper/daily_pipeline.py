"""Unified daily pipeline: App ID sync -> Tags/Categories -> Game Metadata & History."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from .config import Settings
from .sync_applist import run_applist_sync
from .sync_details import run_details_sync

logger = logging.getLogger(__name__)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the daily Steam catalog pipeline (AppList sync + Metadata & History enrichment)."
    )
    parser.add_argument(
        "--full-applist",
        action="store_true",
        help="Force a full GetAppList sync instead of incremental watermark sync.",
    )
    parser.add_argument(
        "--details-limit",
        type=int,
        default=None,
        help="Cap how many apps are enriched in this run (e.g. 10000 for rolling daily refreshes).",
    )
    parser.add_argument(
        "--refresh-stale-days",
        type=int,
        default=30,
        help="Also re-enrich apps whose details are older than N days (default: 30; set 0 to disable).",
    )
    parser.add_argument(
        "--skip-applist",
        action="store_true",
        help="Skip Step 1 (AppList sync) and only enrich pending details.",
    )
    parser.add_argument(
        "--skip-details",
        action="store_true",
        help="Skip Step 2 (Metadata enrichment) and only sync AppList.",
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
        settings = Settings.from_env(env_file=args.env_file, require_bigquery=True)

        if not args.skip_applist:
            logger.info("=== Step 1/2: Syncing Steam App IDs ===")
            applist_res = run_applist_sync(settings, full=args.full_applist)
            logger.info(
                "Step 1 complete: mode=%s fetched=%d inserted=%d updated=%d",
                applist_res.sync_mode,
                applist_res.apps_fetched,
                applist_res.apps_inserted,
                applist_res.apps_updated,
            )

        if not args.skip_details:
            logger.info("=== Step 2/2: Enriching Steam Game Metadata & History ===")
            stale_days = args.refresh_stale_days if args.refresh_stale_days and args.refresh_stale_days > 0 else None
            details_res = run_details_sync(
                settings,
                limit=args.details_limit,
                refresh_stale_days=stale_days,
            )
            logger.info(
                "Step 2 complete: targeted=%d fetched=%d inserted=%d updated=%d history=%d cleared=%d",
                details_res.apps_targeted,
                details_res.apps_fetched,
                details_res.details_inserted,
                details_res.details_updated,
                details_res.history_inserted,
                details_res.flags_cleared,
            )

        logger.info("Daily pipeline completed successfully.")
    except Exception as exc:
        logger.error("Daily pipeline failed: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
