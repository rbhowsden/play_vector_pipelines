from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from psnawp_api.core.psnawp_exceptions import PSNAWPNotFoundError

from ps_scraper.bq_store import BigQueryStore
from ps_scraper.config import Config
from ps_scraper.parsers import parse_product
from ps_scraper.psn_client import PSNClient

logger = logging.getLogger(__name__)


def sync_products(
    config: Config,
    *,
    include_addons: bool = False,
    all_concepts: bool = False,
    limit: int | None = None,
    flush_concepts: int = 50,
) -> dict[str, int]:
    store = BigQueryStore(config)
    store.ensure_tables()
    client = PSNClient(config)

    started_at = datetime.now(timezone.utc)
    if all_concepts:
        sync_mode = "all"
    elif include_addons:
        sync_mode = "multi_edition+addons"
    else:
        sync_mode = "multi_edition"

    concept_ids = store.get_concept_ids_for_products(
        include_addons=include_addons,
        all_concepts=all_concepts,
        limit=limit,
    )
    logger.info(
        "Syncing child products (%s): %d concept(s) queued",
        sync_mode,
        len(concept_ids),
    )

    total_fetched = 0
    total_inserted = 0
    total_updated = 0
    concepts_done = 0
    product_buffer: list[dict[str, Any]] = []
    synced_cids_buffer: list[int] = []
    discovered_bundle_cids: set[int] = set()

    def flush() -> None:
        nonlocal total_inserted, total_updated
        if not product_buffer and not synced_cids_buffer:
            return
        now = datetime.now(timezone.utc)
        ins, upd = store.merge_products(
            product_buffer,
            synced_concept_ids=synced_cids_buffer,
            synced_at=now,
        )
        total_inserted += ins
        total_updated += upd
        if discovered_bundle_cids:
            store.merge_concepts(
                {cid: None for cid in discovered_bundle_cids},
                source="bundle_entitlement",
                synced_at=now,
            )
            discovered_bundle_cids.clear()
        logger.info(
            "Flushed %d product(s) across %d concept(s) -> inserted=%d changed=%d",
            len(product_buffer),
            len(synced_cids_buffer),
            ins,
            upd,
        )
        product_buffer.clear()
        synced_cids_buffer.clear()

    try:
        for cid in concept_ids:
            try:
                raw_products = client.fetch_concept_products(cid)
            except PSNAWPNotFoundError:
                logger.warning("Concept %d returned 404 on /products; marking synced", cid)
                synced_cids_buffer.append(cid)
                concepts_done += 1
                continue

            now = datetime.now(timezone.utc)
            for raw in raw_products:
                parsed = parse_product(raw, concept_id=cid, now=now)
                product_buffer.append(parsed)
                total_fetched += 1
                for ent_cid in parsed["entitlement_full_game_concept_ids"]:
                    if ent_cid != cid:
                        discovered_bundle_cids.add(ent_cid)

            synced_cids_buffer.append(cid)
            concepts_done += 1

            if len(synced_cids_buffer) >= flush_concepts:
                flush()

        flush()

        store.record_pipeline_run(
            pipeline_name="ps_products_sync",
            sync_mode=sync_mode,
            started_at=started_at,
            finished_at=datetime.now(timezone.utc),
            status="success",
            items_fetched=total_fetched,
            items_inserted=total_inserted,
            items_updated=total_updated,
        )
        return {
            "concepts": concepts_done,
            "fetched": total_fetched,
            "inserted": total_inserted,
            "updated": total_updated,
        }
    except KeyboardInterrupt:
        logger.warning(
            "Interrupted by user; flushing %d buffered product(s)...", len(product_buffer)
        )
        flush()
        store.record_pipeline_run(
            pipeline_name="ps_products_sync",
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
            pipeline_name="ps_products_sync",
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
