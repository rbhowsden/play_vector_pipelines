from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from ps_scraper.config import Config
from ps_scraper.sync_details import sync_details


def main() -> None:
    parser = argparse.ArgumentParser(description="Batch-sync PlayStation concept details into BigQuery.")
    parser.add_argument(
        "--only-dirty",
        action="store_true",
        help="Only fetch concepts with needs_detail_refresh = TRUE (default sweeps all concepts).",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of concepts to fetch in this run.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=None,
        help="Concept IDs per catalog/v2 request (defaults to PSN_CONCEPT_BATCH_SIZE=500).",
    )
    parser.add_argument(
        "--flush-size",
        type=int,
        default=2500,
        help="Flush buffered rows to BigQuery after this many concepts.",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    config = Config.from_env()
    summary = sync_details(
        config,
        only_dirty=args.only_dirty,
        limit=args.limit,
        batch_size=args.batch_size,
        flush_size=args.flush_size,
    )
    print(f"ps_details_sync complete: {summary}")


if __name__ == "__main__":
    main()
