from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from epic_scraper.bq_store import BigQueryStore
from epic_scraper.config import Config
from epic_scraper.epic_client import EpicClient
from epic_scraper.parsers import parse_sandbox_enrichment

logger = logging.getLogger(__name__)


def sync_details(
    config: Config,
    *,
    only_dirty: bool = True,
    refresh_stale_days: int | None = None,
    limit: int | None = None,
    batch_size: int | None = None,
    flush_size: int | None = None,
    dry_run: bool = False,
    dry_run_namespaces: list[str] | None = None,
) -> dict[str, int]:
    client = EpicClient(config)
    store = None if dry_run else BigQueryStore(config)
    if store is not None:
        store.ensure_tables()

    started_at = datetime.now(timezone.utc)
    if only_dirty and refresh_stale_days:
        sync_mode = f"dirty+stale_{refresh_stale_days}d"
    elif only_dirty:
        sync_mode = "dirty"
    else:
        sync_mode = "full"

    effective_batch_size = batch_size or config.details_batch_size
    effective_flush_size = flush_size or config.details_flush_size

    if store is not None:
        namespaces = store.get_sandboxes_for_enrichment(
            only_dirty=only_dirty,
            refresh_stale_days=refresh_stale_days,
            limit=limit,
        )
    elif dry_run_namespaces:
        namespaces = [ns.strip() for ns in dry_run_namespaces if ns.strip()]
    else:
        # Sample real namespaces from page 1 of searchStore for dry-run verification
        sample_elements, _ = client.search_store_page(
            start=0,
            count=min(40, limit or 20),
            category="games/edition/base",
            sort_by="releaseDate",
            sort_dir="DESC",
        )
        namespaces = list(
            dict.fromkeys(
                str(el.get("namespace") or "").strip()
                for el in sample_elements
                if el.get("namespace")
            )
        )
        if limit is not None:
            namespaces = namespaces[:limit]

    logger.info(
        "Syncing Epic sandbox details/ratings/achievements (%s): %d sandbox(es), batch_size=%d, flush_size=%d",
        sync_mode,
        len(namespaces),
        effective_batch_size,
        effective_flush_size,
    )

    total_fetched = 0
    total_succeeded = 0
    total_empty = 0
    total_ratings_changes = 0
    buffer: list[dict[str, dict[str, Any]]] = []

    def flush() -> None:
        nonlocal total_succeeded, total_empty, total_ratings_changes
        if not buffer:
            return
        if store is not None:
            res = store.merge_sandbox_slices(buffer)
            total_succeeded += res["sandboxes_succeeded"]
            total_empty += res["sandboxes_empty"]
            total_ratings_changes += res["ratings_changes"]
            logger.info(
                "Flushed %d sandboxes -> succeeded=%d empty=%d ratings_changes=%d (cumulative %d/%d)",
                len(buffer),
                res["sandboxes_succeeded"],
                res["sandboxes_empty"],
                res["ratings_changes"],
                total_fetched,
                len(namespaces),
            )
        else:
            succ = sum(1 for s in buffer if s["sandbox"]["fetch_success"])
            rated = sum(1 for s in buffer if s["ratings"]["average_rating"] is not None)
            ach = sum(1 for s in buffer if s["sandbox"]["total_achievements"])
            total_succeeded += succ
            total_empty += len(buffer) - succ
            logger.info(
                "Dry-run batch: %d sandboxes -> succeeded=%d rated=%d with_achievements=%d",
                len(buffer),
                succ,
                rated,
                ach,
            )
        buffer.clear()

    try:
        for start in range(0, len(namespaces), effective_batch_size):
            batch_ns = namespaces[start : start + effective_batch_size]
            raw_map = client.fetch_sandboxes_batch(batch_ns)
            now = datetime.now(timezone.utc)

            for ns in batch_ns:
                bundle = raw_map.get(ns) or {
                    "namespace": ns,
                    "ratings_polls": None,
                    "achievements": None,
                    "sandbox_product": None,
                }
                buffer.append(parse_sandbox_enrichment(ns, bundle, now))
                total_fetched += 1

            if len(buffer) >= effective_flush_size:
                flush()

        flush()

        if store is not None:
            store.record_pipeline_run(
                pipeline_name="epic_details_sync",
                sync_mode=sync_mode,
                started_at=started_at,
                finished_at=datetime.now(timezone.utc),
                status="success",
                items_fetched=total_fetched,
                items_inserted=0,
                items_updated=total_succeeded + total_ratings_changes,
            )

        return {
            "fetched": total_fetched,
            "succeeded": total_succeeded,
            "empty": total_empty,
            "ratings_changes": total_ratings_changes,
        }
    except KeyboardInterrupt:
        logger.warning("Interrupted by user; flushing %d buffered sandbox(es)...", len(buffer))
        flush()
        if store is not None:
            store.record_pipeline_run(
                pipeline_name="epic_details_sync",
                sync_mode=sync_mode,
                started_at=started_at,
                finished_at=datetime.now(timezone.utc),
                status="interrupted",
                items_fetched=total_fetched,
                items_inserted=0,
                items_updated=total_succeeded + total_ratings_changes,
                error_message="KeyboardInterrupt",
            )
        raise
    except Exception as exc:
        if store is not None:
            store.record_pipeline_run(
                pipeline_name="epic_details_sync",
                sync_mode=sync_mode,
                started_at=started_at,
                finished_at=datetime.now(timezone.utc),
                status="failed",
                items_fetched=total_fetched,
                items_inserted=0,
                items_updated=total_succeeded + total_ratings_changes,
                error_message=f"{type(exc).__name__}: {exc}",
            )
        raise
