from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from nintendo_scraper.bq_store import BigQueryStore
from nintendo_scraper.config import Config
from nintendo_scraper.nintendo_client import NintendoClient
from nintendo_scraper.parsers import (
    find_product_node_in_next_data,
    parse_detail_product,
    parse_missing_detail,
)

logger = logging.getLogger(__name__)


def sync_details(
    config: Config,
    *,
    only_dirty: bool = True,
    refresh_stale_days: int | None = None,
    limit: int | None = None,
    flush_size: int | None = None,
) -> dict[str, int]:
    store = BigQueryStore(config)
    store.ensure_tables()
    client = NintendoClient(config)

    started_at = datetime.now(timezone.utc)
    if only_dirty and refresh_stale_days:
        sync_mode = f"dirty+stale_{refresh_stale_days}d"
    elif only_dirty:
        sync_mode = "dirty"
    else:
        sync_mode = "full"

    effective_flush_size = flush_size or config.details_flush_size
    targets = store.get_products_for_details(
        only_dirty=only_dirty,
        refresh_stale_days=refresh_stale_days,
        limit=limit,
    )
    logger.info(
        "Syncing Nintendo product _next/data details (%s): %d product(s), flush_size=%d",
        sync_mode,
        len(targets),
        effective_flush_size,
    )

    total_fetched = 0
    total_succeeded = 0
    total_missing = 0
    buffer: list[dict[str, Any]] = []

    def flush() -> None:
        nonlocal total_succeeded, total_missing
        if not buffer:
            return
        res = store.merge_detail_rows(buffer)
        total_succeeded += res["details_succeeded"]
        total_missing += res["details_missing"]
        logger.info(
            "Flushed %d detail rows -> succeeded=%d missing=%d (cumulative fetched=%d/%d)",
            len(buffer),
            res["details_succeeded"],
            res["details_missing"],
            total_fetched,
            len(targets),
        )
        buffer.clear()

    try:
        if targets:
            # Resolve Next.js buildId up front before iterating
            client.get_next_build_id()

        for sku, url_key in targets:
            now = datetime.now(timezone.utc)
            next_data = client.fetch_product_next_data(url_key)
            if next_data is None:
                buffer.append(parse_missing_detail(sku, now, reason="http_404"))
            else:
                node = find_product_node_in_next_data(next_data, sku=sku, url_key=url_key)
                if node is None:
                    buffer.append(parse_missing_detail(sku, now, reason="product_node_not_found"))
                else:
                    buffer.append(parse_detail_product(sku, node, now))
            total_fetched += 1

            if len(buffer) >= effective_flush_size:
                flush()

        flush()

        store.record_pipeline_run(
            pipeline_name="nintendo_details_sync",
            sync_mode=sync_mode,
            started_at=started_at,
            finished_at=datetime.now(timezone.utc),
            status="success",
            items_fetched=total_fetched,
            items_inserted=0,
            items_updated=total_succeeded,
        )
        return {
            "fetched": total_fetched,
            "succeeded": total_succeeded,
            "missing": total_missing,
        }
    except KeyboardInterrupt:
        logger.warning("Interrupted by user; flushing %d buffered detail(s)...", len(buffer))
        flush()
        store.record_pipeline_run(
            pipeline_name="nintendo_details_sync",
            sync_mode=sync_mode,
            started_at=started_at,
            finished_at=datetime.now(timezone.utc),
            status="interrupted",
            items_fetched=total_fetched,
            items_inserted=0,
            items_updated=total_succeeded,
            error_message="KeyboardInterrupt",
        )
        raise
    except Exception as exc:
        store.record_pipeline_run(
            pipeline_name="nintendo_details_sync",
            sync_mode=sync_mode,
            started_at=started_at,
            finished_at=datetime.now(timezone.utc),
            status="failed",
            items_fetched=total_fetched,
            items_inserted=0,
            items_updated=total_succeeded,
            error_message=f"{type(exc).__name__}: {exc}",
        )
        raise
