from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from xbox_scraper.bq_store import BigQueryStore
from xbox_scraper.config import Config
from xbox_scraper.parsers import parse_missing_product, parse_product
from xbox_scraper.xbox_client import XboxClient

logger = logging.getLogger(__name__)


def sync_details(
    config: Config,
    *,
    only_dirty: bool = False,
    refresh_stale_days: int | None = None,
    limit: int | None = None,
    batch_size: int | None = None,
    flush_size: int | None = None,
    include_sigls: bool = True,
) -> dict[str, int]:
    store = BigQueryStore(config)
    store.ensure_tables()
    client = XboxClient(config)

    started_at = datetime.now(timezone.utc)
    if only_dirty and refresh_stale_days:
        sync_mode = f"dirty+stale_{refresh_stale_days}d"
    elif only_dirty:
        sync_mode = "dirty"
    else:
        sync_mode = "full"

    effective_batch_size = batch_size or config.details_batch_size
    effective_flush_size = flush_size or config.details_flush_size

    sigl_brands_by_pid = client.fetch_subscription_sigls() if include_sigls else {}

    product_ids = store.get_product_ids_for_details(
        only_dirty=only_dirty,
        refresh_stale_days=refresh_stale_days,
        limit=limit,
    )
    logger.info(
        "Syncing Xbox product slices (%s): %d product(s), batch_size=%d",
        sync_mode,
        len(product_ids),
        effective_batch_size,
    )

    total_fetched = 0
    total_games_inserted = 0
    total_pricing_changes = 0
    total_subscriptions_changes = 0
    total_ratings_changes = 0
    total_missing = 0
    buffer: list[dict[str, dict[str, Any]]] = []

    def flush() -> None:
        nonlocal total_games_inserted, total_pricing_changes
        nonlocal total_subscriptions_changes, total_ratings_changes
        if not buffer:
            return
        res = store.merge_product_slices(buffer)
        total_games_inserted += res["games_inserted"]
        total_pricing_changes += res["pricing_changes"]
        total_subscriptions_changes += res["subscriptions_changes"]
        total_ratings_changes += res["ratings_changes"]
        logger.info(
            "Flushed %d products -> new_games=%d pricing_changes=%d sub_changes=%d ratings_changes=%d (cumulative fetched=%d)",
            len(buffer),
            res["games_inserted"],
            res["pricing_changes"],
            res["subscriptions_changes"],
            res["ratings_changes"],
            total_fetched,
        )
        buffer.clear()

    try:
        for start in range(0, len(product_ids), effective_batch_size):
            batch_ids = product_ids[start : start + effective_batch_size]
            raw_items = client.fetch_products_batch(batch_ids)
            now = datetime.now(timezone.utc)

            returned_by_id = {
                str(item["ProductId"]).strip().upper(): item
                for item in raw_items
                if isinstance(item, dict) and item.get("ProductId")
            }

            for pid in batch_ids:
                norm_pid = str(pid).strip().upper()
                raw = returned_by_id.get(norm_pid)
                if raw is None:
                    total_missing += 1
                    buffer.append(parse_missing_product(norm_pid, now))
                else:
                    buffer.append(
                        parse_product(
                            raw,
                            now,
                            sigl_brands=sigl_brands_by_pid.get(norm_pid),
                        )
                    )
                total_fetched += 1

            if len(buffer) >= effective_flush_size:
                flush()

        flush()

        store.record_pipeline_run(
            pipeline_name="xbox_details_sync",
            sync_mode=sync_mode,
            started_at=started_at,
            finished_at=datetime.now(timezone.utc),
            status="success",
            items_fetched=total_fetched,
            items_inserted=total_games_inserted,
            items_updated=(
                total_pricing_changes
                + total_subscriptions_changes
                + total_ratings_changes
            ),
        )
        return {
            "fetched": total_fetched,
            "games_inserted": total_games_inserted,
            "pricing_changes": total_pricing_changes,
            "subscriptions_changes": total_subscriptions_changes,
            "ratings_changes": total_ratings_changes,
            "missing": total_missing,
        }
    except KeyboardInterrupt:
        logger.warning("Interrupted by user; flushing %d buffered product(s)...", len(buffer))
        flush()
        store.record_pipeline_run(
            pipeline_name="xbox_details_sync",
            sync_mode=sync_mode,
            started_at=started_at,
            finished_at=datetime.now(timezone.utc),
            status="interrupted",
            items_fetched=total_fetched,
            items_inserted=total_games_inserted,
            items_updated=(
                total_pricing_changes
                + total_subscriptions_changes
                + total_ratings_changes
            ),
            error_message="KeyboardInterrupt",
        )
        raise
    except Exception as exc:
        store.record_pipeline_run(
            pipeline_name="xbox_details_sync",
            sync_mode=sync_mode,
            started_at=started_at,
            finished_at=datetime.now(timezone.utc),
            status="failed",
            items_fetched=total_fetched,
            items_inserted=total_games_inserted,
            items_updated=(
                total_pricing_changes
                + total_subscriptions_changes
                + total_ratings_changes
            ),
            error_message=f"{type(exc).__name__}: {exc}",
        )
        raise
