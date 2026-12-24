from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from ps_scraper.config import Config
from ps_scraper.sync_concepts import sync_concepts
from ps_scraper.sync_details import sync_details


def main() -> None:
    parser = argparse.ArgumentParser(description="Run daily PlayStation Store discovery + full concept details sweep.")
    parser.add_argument(
        "--discovery-mode",
        choices=("daily", "full"),
        default="daily",
        help="Concept discovery mode (default: daily).",
    )
    parser.add_argument(
        "--import-legacy",
        action="store_true",
        help="Include legacy ps-store-scraper concept import during discovery.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=None,
        help="Concept IDs per catalog/v2 request (defaults to PSN_CONCEPT_BATCH_SIZE=500).",
    )
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    config = Config.from_env()

    concepts_summary = sync_concepts(
        config,
        mode=args.discovery_mode,
        import_legacy=args.import_legacy,
    )
    details_summary = sync_details(
        config,
        only_dirty=False,
        batch_size=args.batch_size,
    )
    print(f"Daily pipeline complete: concepts={concepts_summary}, details={details_summary}")


if __name__ == "__main__":
    main()
