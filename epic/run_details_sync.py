from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from epic_scraper.config import Config
from epic_scraper.sync_details import sync_details


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Enrich Epic Games Store sandboxes in batches via GraphQL (RatingsPolls, Achievements, StoreConfiguration languages & system requirements)."
    )
    parser.add_argument(
        "--all",
        dest="fetch_all",
        action="store_true",
        help="Re-enrich all sandboxes in epic_sandboxes instead of only dirty/unenriched sandboxes.",
    )
    parser.add_argument(
        "--refresh-stale-days",
        type=int,
        default=None,
        help="Also re-enrich sandboxes whose enriched_at is older than N days (keeps epic_ratings fresh).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of sandboxes to enrich in this run.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=None,
        help="Sandboxes per aliased GraphQL POST (defaults to EPIC_DETAILS_BATCH_SIZE=15).",
    )
    parser.add_argument(
        "--flush-size",
        type=int,
        default=None,
        help="Flush buffered sandbox rows to BigQuery after this many sandboxes (default 500).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Fetch and parse live sandbox batches without touching BigQuery.",
    )
    parser.add_argument(
        "--namespaces",
        type=str,
        default=None,
        help="Comma-separated sandbox namespaces to test during --dry-run.",
    )
    parser.add_argument("--env-file", type=Path, default=None, help="Optional path to .env file.")
    parser.add_argument("-v", "--verbose", action="store_true", help="Enable debug logging.")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    config = Config.from_env(env_file=args.env_file)
    dry_run_ns = [s.strip() for s in args.namespaces.split(",") if s.strip()] if args.namespaces else None
    summary = sync_details(
        config,
        only_dirty=not args.fetch_all,
        refresh_stale_days=args.refresh_stale_days,
        limit=args.limit,
        batch_size=args.batch_size,
        flush_size=args.flush_size,
        dry_run=args.dry_run,
        dry_run_namespaces=dry_run_ns,
    )
    print(f"epic_details_sync complete: {summary}")


if __name__ == "__main__":
    main()
