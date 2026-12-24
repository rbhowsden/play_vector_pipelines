from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from xbox_scraper.config import Config
from xbox_scraper.sync_catalog import sync_catalog
from xbox_scraper.sync_details import sync_details


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run daily Xbox Store catalog discovery + full product details sweep into BigQuery."
    )
    parser.add_argument(
        "--discovery-mode",
        choices=("daily", "full"),
        default="daily",
        help="Catalog discovery mode (default: daily).",
    )
    parser.add_argument(
        "--skip-discovery",
        action="store_true",
        help="Skip Stage 1 (catalog discovery) and only run details enrichment.",
    )
    parser.add_argument(
        "--skip-details",
        action="store_true",
        help="Skip Stage 2 (details enrichment) and only run catalog discovery.",
    )
    parser.add_argument(
        "--only-dirty",
        action="store_true",
        help="Only enrich products flagged needs_detail_refresh = TRUE (default sweeps all products).",
    )
    parser.add_argument(
        "--refresh-stale-days",
        type=int,
        default=None,
        help="When combined with --only-dirty, also re-enrich products older than N days.",
    )
    parser.add_argument(
        "--details-limit",
        type=int,
        default=None,
        help="Optional cap on how many products are enriched in Stage 2.",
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
        help="Flush buffered rows to BigQuery after this many products.",
    )
    parser.add_argument("--env-file", type=Path, default=None, help="Optional path to .env file.")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging.")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    config = Config.from_env(env_file=args.env_file)

    catalog_summary = None
    details_summary = None

    if not args.skip_discovery:
        catalog_summary = sync_catalog(config, mode=args.discovery_mode)

    if not args.skip_details:
        details_summary = sync_details(
            config,
            only_dirty=args.only_dirty,
            refresh_stale_days=args.refresh_stale_days,
            limit=args.details_limit,
            batch_size=args.batch_size,
            flush_size=args.flush_size,
        )

    print(f"Daily pipeline complete: catalog={catalog_summary}, details={details_summary}")


if __name__ == "__main__":
    main()
