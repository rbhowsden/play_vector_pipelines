from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from nintendo_scraper.config import Config
from nintendo_scraper.sync_catalog import sync_catalog
from nintendo_scraper.sync_details import sync_details


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run daily Nintendo US Store full Algolia catalog/pricing/rankings sweep + dirty _next/data detail enrichment into BigQuery."
    )
    parser.add_argument(
        "--discovery-mode",
        choices=("full", "daily"),
        default="full",
        help="Algolia catalog sweep mode (default: 'full' to refresh all ~37.6k prices & rankings daily).",
    )
    parser.add_argument(
        "--skip-catalog",
        action="store_true",
        help="Skip Stage 1 (Algolia catalog, media, pricing, and rankings sweep).",
    )
    parser.add_argument(
        "--skip-details",
        action="store_true",
        help="Skip Stage 2 (_next/data deep metadata enrichment).",
    )
    parser.add_argument(
        "--all-details",
        action="store_true",
        help="Re-enrich all products in Stage 2 instead of only dirty/unenriched products.",
    )
    parser.add_argument(
        "--refresh-stale-days",
        type=int,
        default=None,
        help="Also re-enrich products whose detail_enriched_at is older than N days.",
    )
    parser.add_argument(
        "--details-limit",
        type=int,
        default=2000,
        help="Max products to enrich via _next/data per daily run (default: 2000; pass 0 for unlimited).",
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
        help="BigQuery flush size for Stage 2 detail rows.",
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
        details_summary = sync_details(
            config,
            only_dirty=not args.all_details,
            refresh_stale_days=args.refresh_stale_days,
            limit=effective_limit,
            flush_size=args.details_flush_size,
        )

    print(f"Daily pipeline complete: catalog={catalog_summary}, details={details_summary}")


if __name__ == "__main__":
    main()
