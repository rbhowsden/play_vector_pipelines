"""Unified daily Steam catalog pipeline: applist -> tags -> categories -> details."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from .sync_applist import run_applist_sync
from .sync_categories import run_categories_sync
from .sync_details import run_details_sync
from .sync_tags import run_tags_sync

logger = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run daily Steam catalog pipeline (applist, tags, categories, details).")
    parser.add_argument("--details-limit", type=int, default=None)
    parser.add_argument("--refresh-stale-days", type=int, default=7)
    parser.add_argument("--skip-applist", action="store_true")
    parser.add_argument("--skip-details", action="store_true")
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )

    if not args.skip_applist:
        run_applist_sync(env_file=args.env_file)
    run_tags_sync(env_file=args.env_file)
    run_categories_sync(env_file=args.env_file)
    if not args.skip_details:
        stale = args.refresh_stale_days if args.refresh_stale_days and args.refresh_stale_days > 0 else None
        run_details_sync(limit=args.details_limit, refresh_stale_days=stale, env_file=args.env_file)

    logger.info("Daily pipeline complete.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
