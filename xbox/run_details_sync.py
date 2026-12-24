from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from xbox_scraper.config import Config
from xbox_scraper.sync_details import sync_details


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Batch-sync Xbox Store product metadata, media, pricing, subscriptions, and ratings into BigQuery."
    )
    parser.add_argument(
        "--only-dirty",
        action="store_true",
        help="Only fetch products with needs_detail_refresh = TRUE (or older than --refresh-stale-days).",
    )
    parser.add_argument(
        "--refresh-stale-days",
        type=int,
        default=None,
        help="When combined with --only-dirty, also re-enrich products older than N days.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of products to fetch in this run.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=None,
        help="Product IDs per displaycatalog request (defaults to XBOX_DETAILS_BATCH_SIZE=50).",
    )
    parser.add_argument(
        "--flush-size",
        type=int,
        default=None,
        help="Flush buffered rows to BigQuery after this many products (defaults to XBOX_DETAILS_FLUSH_SIZE=2500).",
    )
    parser.add_argument(
        "--skip-sigls",
        action="store_true",
        help="Skip fetching live Game Pass / EA Play SIGLs when computing subscription slices.",
    )
    parser.add_argument("--env-file", type=Path, default=None, help="Optional path to .env file.")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging.")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    config = Config.from_env(env_file=args.env_file)
    summary = sync_details(
        config,
        only_dirty=args.only_dirty,
        refresh_stale_days=args.refresh_stale_days,
        limit=args.limit,
        batch_size=args.batch_size,
        flush_size=args.flush_size,
        include_sigls=not args.skip_sigls,
    )
    print(f"xbox_details_sync complete: {summary}")


if __name__ == "__main__":
    main()
