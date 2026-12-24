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
        "Syncing concept details (%s): %d concept(s), batch_size=%d",
        sync_mode,
        len(concept_ids),
        effective_batch_size,
    )

    total_fetched = 0
    total_inserted = 0
    total_updated = 0
    total_errors = 0
    buffer: list[dict[str, Any]] = []

    def flush() -> None:
        nonlocal total_inserted, total_updated
        if not buffer:
            return
        ins, upd = store.merge_concept_details(buffer)
        total_inserted += ins
        total_updated += upd
        logger.info(
            "Flushed %d concepts -> inserted=%d changed=%d (cumulative fetched=%d)",
            len(buffer),
            ins,
            upd,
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
                parsed = parse_concept(raw, now)
                if not parsed["fetch_success"]:
                    total_errors += 1
                buffer.append(parsed)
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
            items_inserted=total_inserted,
            items_updated=total_updated,
        )
        return {
            "fetched": total_fetched,
            "inserted": total_inserted,
            "updated": total_updated,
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
            items_inserted=total_inserted,
            items_updated=total_updated,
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
            items_inserted=total_inserted,
            items_updated=total_updated,
            error_message=f"{type(exc).__name__}: {exc}",
        )
        raise
