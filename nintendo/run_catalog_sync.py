from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from nintendo_scraper.config import Config
from nintendo_scraper.sync_catalog import sync_catalog


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Sweep Nintendo US Store Algolia catalog (products, games, media, pricing, rankings) into BigQuery."
    )
    parser.add_argument(
        "--mode",
        choices=("full", "daily"),
        default="full",
        help="Sweep scope: 'full' (lossless partitioned harvest of all ~37.6k US items, default) or 'daily' (recent/upcoming releases only).",
    )
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=None,
        help="Lookback window in days when --mode daily (defaults to NINTENDO_DAILY_LOOKBACK_DAYS=30).",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=None,
        help="Optional cap on pages when --mode daily.",
    )
    parser.add_argument(
        "--max-requests",
        type=int,
        default=None,
        help="Optional cap on Algolia requests when --mode full (useful for quick smoke tests).",
    )
    parser.add_argument(
        "--flush-size",
        type=int,
        default=None,
        help="Flush buffered catalog slices to BigQuery after this many items (default 5000).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run Algolia harvest and parsing without writing to BigQuery.",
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
        lookback_days=args.lookback_days,
        max_pages=args.max_pages,
        max_requests=args.max_requests,
        flush_size=args.flush_size,
        dry_run=args.dry_run,
    )
    print(f"nintendo_catalog_sync ({args.mode}) complete: {summary}")


if __name__ == "__main__":
    main()
