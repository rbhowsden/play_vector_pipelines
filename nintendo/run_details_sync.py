from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from nintendo_scraper.config import Config
from nintendo_scraper.sync_details import sync_details


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Enrich Nintendo US Store products via _next/data JSON (descriptions, Title IDs, ROM sizes, languages, Switch 2 compatibility, DLC/bundle graph)."
    )
    parser.add_argument(
        "--all",
        dest="fetch_all",
        action="store_true",
        help="Re-enrich all products in nintendo_products instead of only dirty/unenriched products.",
    )
    parser.add_argument(
        "--refresh-stale-days",
        type=int,
        default=None,
        help="Also re-enrich products whose detail_enriched_at is older than N days.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of products to enrich in this run.",
    )
    parser.add_argument(
        "--flush-size",
        type=int,
        default=None,
        help="Flush buffered detail rows to BigQuery after this many products (default 500).",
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
        only_dirty=not args.fetch_all,
        refresh_stale_days=args.refresh_stale_days,
        limit=args.limit,
        flush_size=args.flush_size,
    )
    print(f"nintendo_details_sync complete: {summary}")


if __name__ == "__main__":
    main()
