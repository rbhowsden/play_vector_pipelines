"""Unified daily PlayStation catalog pipeline: concepts -> details."""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

from .sync_concepts import run_concepts_sync
from .sync_details import run_details_sync

logger = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run daily PlayStation catalog pipeline (concepts + full concept details sweep).")
    parser.add_argument("--discovery-mode", choices=("daily", "full"), default="daily")
    parser.add_argument("--batch-size", type=int, default=None)
    parser.add_argument("--details-limit", type=int, default=None)
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )

    run_concepts_sync(mode=args.discovery_mode, env_file=args.env_file)
    run_details_sync(only_dirty=False, limit=args.details_limit, batch_size=args.batch_size, env_file=args.env_file)
    logger.info("Daily pipeline complete.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
