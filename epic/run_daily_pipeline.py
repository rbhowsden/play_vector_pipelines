from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from epic_scraper.config import Config
from epic_scraper.sync_catalog import sync_catalog
from epic_scraper.sync_details import sync_details


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run daily Epic Games Store full catalog/pricing/rankings/free-games sweep + batched sandbox ratings/achievements/specs enrichment into BigQuery."
    )
    parser.add_argument(
        "--discovery-mode",
        choices=("full", "daily"),
        default="full",
        help="Catalog sweep mode (default: 'full' to refresh all ~29.5k US offers, prices, and charts daily).",
    )
    parser.add_argument(
        "--skip-catalog",
        action="store_true",
        help="Skip Stage 1 (catalog, tags, free games, media, pricing, and rankings sweep).",
    )
    parser.add_argument(
        "--skip-details",
        action="store_true",
        help="Skip Stage 2 (batched sandbox RatingsPolls/Achievements/StoreConfiguration enrichment).",
    )
    parser.add_argument(
        "--all-details",
        action="store_true",
        help="Re-enrich all sandboxes in Stage 2 instead of only dirty/stale sandboxes.",
    )
    parser.add_argument(
        "--refresh-stale-days",
        type=int,
        default=14,
        help="Also re-enrich sandboxes older than N days on daily runs to keep player ratings fresh (default: 14; pass 0 to disable).",
    )
    parser.add_argument(
        "--details-limit",
        type=int,
        default=2500,
        help="Max sandboxes to enrich in Stage 2 per daily run (default: 2500; pass 0 for unlimited).",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=None,
        help="Sandboxes per aliased GraphQL POST in Stage 2 (default 15).",
    )
    parser.add_argument(
        "--catalog-flush-size",
        type=int,
        default=None,
        help="BigQuery flush size for Stage 1 catalog slices.",
    )
    parser.add_argument(
        "--details-flush-size",
        type=int,
        default=None,
        help="BigQuery flush size for Stage 2 sandbox enrichment rows.",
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

    if not args.skip_catalog:
        catalog_summary = sync_catalog(
            config,
            mode=args.discovery_mode,
            flush_size=args.catalog_flush_size,
        )

    if not args.skip_details:
        effective_limit = None if args.details_limit == 0 else args.details_limit
        effective_stale = None if args.refresh_stale_days == 0 else args.refresh_stale_days
        details_summary = sync_details(
            config,
            only_dirty=not args.all_details,
            refresh_stale_days=effective_stale,
            limit=effective_limit,
            batch_size=args.batch_size,
            flush_size=args.details_flush_size,
        )

    print(f"Daily pipeline complete: catalog={catalog_summary}, details={details_summary}")


if __name__ == "__main__":
    main()
