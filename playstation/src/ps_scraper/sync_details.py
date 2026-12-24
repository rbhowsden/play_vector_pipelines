from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from ps_scraper.bq_store import BigQueryStore
from ps_scraper.config import Config
from ps_scraper.parsers import parse_concept
from ps_scraper.psn_client import PSNClient

logger = logging.getLogger(__name__)


def sync_details(
    config: Config,
    *,
    only_dirty: bool = False,
    limit: int | None = None,
    batch_size: int | None = None,
    flush_size: int = 2500,
) -> dict[str, int]:
    store = BigQueryStore(config)
    store.ensure_tables()
    client = PSNClient(config)

    started_at = datetime.now(timezone.utc)
    sync_mode = "dirty" if only_dirty else "full"
    effective_batch_size = batch_size or config.concept_batch_size

    concept_ids = store.get_concept_ids_for_details(only_dirty=only_dirty, limit=limit)
    logger.info(
        "Syncing concept slices (%s): %d concept(s), batch_size=%d",
        sync_mode,
        len(concept_ids),
        effective_batch_size,
    )

    total_fetched = 0
    total_games_inserted = 0
    total_pricing_changes = 0
    total_subscriptions_changes = 0
    total_ratings_changes = 0
    total_errors = 0
    buffer: list[dict[str, dict[str, Any]]] = []

    def flush() -> None:
        nonlocal total_games_inserted, total_pricing_changes, total_subscriptions_changes, total_ratings_changes
        if not buffer:
            return
        res = store.merge_concept_slices(buffer)
        total_games_inserted += res["games_inserted"]
        total_pricing_changes += res["pricing_changes"]
        total_subscriptions_changes += res["subscriptions_changes"]
        total_ratings_changes += res["ratings_changes"]
        logger.info(
            "Flushed %d concepts -> new_games=%d pricing_changes=%d sub_changes=%d ratings_changes=%d (cumulative fetched=%d)",
            len(buffer),
            res["games_inserted"],
            res["pricing_changes"],
            res["subscriptions_changes"],
            res["ratings_changes"],
            total_fetched,
        )
        buffer.clear()

    try:
        for start in range(0, len(concept_ids), effective_batch_size):
            batch_ids = concept_ids[start : start + effective_batch_size]
            raw_items = client.fetch_concepts_batch(batch_ids)
            now = datetime.now(timezone.utc)

            if len(raw_items) != len(batch_ids):
                logger.warning(
                    "Requested %d concepts but received %d items",
                    len(batch_ids),
                    len(raw_items),
                )

            for raw in raw_items:
                slices = parse_concept(raw, now)
                if not slices["game"]["fetch_success"]:
                    total_errors += 1
                buffer.append(slices)
                total_fetched += 1

            if len(buffer) >= flush_size:
                flush()

        flush()

        store.record_pipeline_run(
            pipeline_name="ps_details_sync",
            sync_mode=sync_mode,
            started_at=started_at,
            finished_at=datetime.now(timezone.utc),
            status="success",
            items_fetched=total_fetched,
            items_inserted=total_games_inserted,
            items_updated=total_pricing_changes + total_subscriptions_changes + total_ratings_changes,
        )
        return {
            "fetched": total_fetched,
            "games_inserted": total_games_inserted,
            "pricing_changes": total_pricing_changes,
            "subscriptions_changes": total_subscriptions_changes,
            "ratings_changes": total_ratings_changes,
            "errors": total_errors,
        }
    except KeyboardInterrupt:
        logger.warning("Interrupted by user; flushing %d buffered concept(s)...", len(buffer))
        flush()
        store.record_pipeline_run(
            pipeline_name="ps_details_sync",
            sync_mode=sync_mode,
            started_at=started_at,
            finished_at=datetime.now(timezone.utc),
            status="interrupted",
            items_fetched=total_fetched,
            items_inserted=total_games_inserted,
            items_updated=total_pricing_changes + total_subscriptions_changes + total_ratings_changes,
            error_message="KeyboardInterrupt",
        )
        raise
    except Exception as exc:
        store.record_pipeline_run(
            pipeline_name="ps_details_sync",
            sync_mode=sync_mode,
            started_at=started_at,
            finished_at=datetime.now(timezone.utc),
            status="failed",
            items_fetched=total_fetched,
            items_inserted=total_games_inserted,
            items_updated=total_pricing_changes + total_subscriptions_changes + total_ratings_changes,
            error_message=f"{type(exc).__name__}: {exc}",
        )
        raise
