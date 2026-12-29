from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from epic_scraper.config import Config
from epic_scraper.sync_catalog import sync_catalog


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Sweep Epic Games Store catalog (tags, offers, games, media, pricing, free games, rankings) into BigQuery."
    )
    parser.add_argument(
        "--mode",
        choices=("full", "daily"),
        default="full",
        help="Sweep scope: 'full' (lossless effectiveDate-partitioned harvest of all ~29.5k US offers, default) or 'daily' (recent updates/releases only).",
    )
    parser.add_argument(
        "--skip-tags",
        action="store_true",
        help="Skip refreshing the epic_tags reference table.",
    )
    parser.add_argument(
        "--skip-free-games",
        action="store_true",
        help="Skip fetching Akamai freeGamesPromotions giveaway windows.",
    )
    parser.add_argument(
        "--skip-rankings",
        action="store_true",
        help="Skip fetching Akamai storefrontLayout live chart rankings.",
    )
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=None,
        help="Lookback window in days when --mode daily (defaults to EPIC_DAILY_LOOKBACK_DAYS=30).",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=None,
        help="Optional cap on pages per feed when --mode daily.",
    )
    parser.add_argument(
        "--max-requests",
        type=int,
        default=None,
        help="Optional cap on GraphQL requests when --mode full (useful for quick smoke tests).",
    )
    parser.add_argument(
        "--flush-size",
        type=int,
        default=None,
        help="Flush buffered catalog slices to BigQuery after this many offers (default 5000).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run harvest and parsing without writing to BigQuery.",
    )
    parser.add_argument("--env-file", type=Path, default=None, help="Optional path to .env file.")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging.")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    config = Config.from_env(env_file=args.env_file)
    summary = sync_catalog(
        config,
        mode=args.mode,
        include_tags=not args.skip_tags,
        include_free_games=not args.skip_free_games,
        include_rankings=not args.skip_rankings,
        lookback_days=args.lookback_days,
        max_pages=args.max_pages,
        max_requests=args.max_requests,
        flush_size=args.flush_size,
        dry_run=args.dry_run,
    )
    print(f"epic_catalog_sync ({args.mode}) complete: {summary}")


if __name__ == "__main__":
    main()
