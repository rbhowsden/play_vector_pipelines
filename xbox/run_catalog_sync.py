from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from xbox_scraper.config import Config
from xbox_scraper.sync_catalog import sync_catalog


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Discover Xbox Store product IDs (BigIds) into BigQuery."
    )
    parser.add_argument(
        "--mode",
        choices=("daily", "full"),
        default="daily",
        help="Discovery scope: 'daily' (newest/TBA releases + SIGLs) or 'full' (entire Xbox browse catalog + SIGLs).",
    )
    parser.add_argument(
        "--skip-sigls",
        action="store_true",
        help="Skip Game Pass / EA Play SIGL list discovery.",
    )
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=None,
        help="Lookback window in days for daily release-date discovery (defaults to XBOX_DAILY_LOOKBACK_DAYS=30).",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=None,
        help="Optional cap on browse pages fetched (useful for testing or bounded runs).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Run API discovery without writing to BigQuery.",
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
        include_sigls=not args.skip_sigls,
        lookback_days=args.lookback_days,
        max_pages=args.max_pages,
        dry_run=args.dry_run,
    )
    print(f"xbox_catalog_sync ({args.mode}) complete: {summary}")


if __name__ == "__main__":
    main()
