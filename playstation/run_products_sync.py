from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from ps_scraper.config import Config
from ps_scraper.sync_products import sync_products


def main() -> None:
    parser = argparse.ArgumentParser(description="Sync child PlayStation products (editions/bundles/DLCs) into BigQuery.")
    parser.add_argument(
        "--include-addons",
        action="store_true",
        help="Also include single-edition concepts that have ADD_ON products.",
    )
    parser.add_argument(
        "--all",
        dest="all_concepts",
        action="store_true",
        help="Sync products for every concept in ps_concepts.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of concepts to fetch products for in this run.",
    )
    parser.add_argument(
        "--flush-concepts",
        type=int,
        default=50,
        help="Flush buffered products to BigQuery every N concepts.",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    config = Config.from_env()
    summary = sync_products(
        config,
        include_addons=args.include_addons,
        all_concepts=args.all_concepts,
        limit=args.limit,
        flush_concepts=args.flush_concepts,
    )
    print(f"ps_products_sync complete: {summary}")


if __name__ == "__main__":
    main()
