from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from ps_scraper.config import Config
from ps_scraper.sync_concepts import sync_concepts


def main() -> None:
    parser = argparse.ArgumentParser(description="Discover PlayStation Store concept IDs into BigQuery.")
    parser.add_argument(
        "--mode",
        choices=("daily", "full"),
        default="daily",
        help="Discovery scope: 'daily' (last/next 30 days) or 'full' (all price buckets + coming soon).",
    )
    parser.add_argument(
        "--import-legacy",
        action="store_true",
        help="Also import historical concept IDs from ps-store-scraper.ps_store.",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    config = Config.from_env()
    summary = sync_concepts(config, mode=args.mode, import_legacy=args.import_legacy)
    print(f"ps_concepts_sync ({args.mode}) complete: {summary}")


if __name__ == "__main__":
    main()
