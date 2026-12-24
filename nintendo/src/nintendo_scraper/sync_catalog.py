from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from nintendo_scraper.bq_store import BigQueryStore
from nintendo_scraper.config import Config
from nintendo_scraper.nintendo_client import NintendoClient
from nintendo_scraper.parsers import parse_algolia_hit

logger = logging.getLogger(__name__)


def sync_catalog(
    config: Config,
    *,
    mode: str = "full",
    lookback_days: int | None = None,
    max_pages: int | None = None,
    max_requests: int | None = None,
    flush_size: int | None = None,
    dry_run: bool = False,
) -> dict[str, int]:
    if mode not in ("daily", "full"):
        raise ValueError(f"Unsupported mode: {mode!r} (expected 'daily' or 'full')")

    client = NintendoClient(config)
    store = None if dry_run else BigQueryStore(config)
    if store is not None:
        store.ensure_tables()

    effective_flush_size = flush_size or config.catalog_flush_size
    started_at = datetime.now(timezone.utc)
    source = "algolia_full" if mode == "full" else "algolia_daily"

    total_fetched = 0
    total_inserted = 0
    total_updated = 0
    total_pricing_changes = 0
    total_rankings_changes = 0
    overflow_buckets = 0
    expected_total = 0

    try:
        if mode == "full":
            logger.info("Running lossless full Algolia sweep on %s...", config.algolia_index)
            hits_by_sku, stats = client.discover_algolia_full(max_requests=max_requests)
            overflow_buckets = stats["overflow_buckets"]
            expected_total = stats["expected_total"]
        else:
            logger.info(
                "Running incremental daily Algolia discovery on %s...",
                config.algolia_release_index,
            )
            hits_by_sku = client.discover_algolia_daily(
                lookback_days=lookback_days,
                max_pages=max_pages,
            )
            expected_total = len(hits_by_sku)

        now = datetime.now(timezone.utc)
        slices: list[dict[str, dict[str, Any]]] = []
        for hit in hits_by_sku.values():
            slices.append(parse_algolia_hit(hit, now))
        total_fetched = len(slices)

        if store is not None:
            for start in range(0, len(slices), effective_flush_size):
                chunk = slices[start : start + effective_flush_size]
                res = store.merge_catalog_slices(chunk, source=source)
                total_inserted += res["products_inserted"]
                total_updated += res["products_updated"]
                total_pricing_changes += res["pricing_changes"]
                total_rankings_changes += res["rankings_changes"]
                logger.info(
                    "Flushed %d catalog items -> inserted=%d updated=%d pricing_changes=%d rankings_changes=%d (%d/%d)",
                    len(chunk),
                    res["products_inserted"],
                    res["products_updated"],
                    res["pricing_changes"],
                    res["rankings_changes"],
                    min(start + len(chunk), len(slices)),
                    len(slices),
                )

            store.record_pipeline_run(
                pipeline_name="nintendo_catalog_sync",
                sync_mode=mode,
                started_at=started_at,
                finished_at=datetime.now(timezone.utc),
                status="success",
                items_fetched=total_fetched,
                items_inserted=total_inserted,
                items_updated=total_pricing_changes + total_rankings_changes,
            )
        else:
            logger.info(
                "Dry-run catalog (%s): fetched=%d expected=%d overflows=%d",
                mode,
                total_fetched,
                expected_total,
                overflow_buckets,
            )

        return {
            "fetched": total_fetched,
            "expected": expected_total,
            "inserted": total_inserted,
            "updated": total_updated,
            "pricing_changes": total_pricing_changes,
            "rankings_changes": total_rankings_changes,
            "overflow_buckets": overflow_buckets,
        }
    except Exception as exc:
        if store is not None:
            store.record_pipeline_run(
                pipeline_name="nintendo_catalog_sync",
                sync_mode=mode,
                started_at=started_at,
                finished_at=datetime.now(timezone.utc),
                status="failed",
                items_fetched=total_fetched,
                items_inserted=total_inserted,
                items_updated=total_pricing_changes + total_rankings_changes,
                error_message=f"{type(exc).__name__}: {exc}",
            )
        raise
