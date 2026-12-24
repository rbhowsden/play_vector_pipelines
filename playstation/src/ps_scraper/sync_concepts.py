from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from ps_scraper.bq_store import BigQueryStore
from ps_scraper.config import Config
from ps_scraper.psn_client import (
    DAILY_DISCOVERY_FILTERS,
    FULL_DISCOVERY_FILTERS,
    PSNClient,
)

logger = logging.getLogger(__name__)


def sync_concepts(
    config: Config,
    *,
    mode: str = "daily",
    import_legacy: bool = False,
) -> dict[str, int]:
    if mode not in ("daily", "full"):
        raise ValueError(f"Unsupported mode: {mode!r} (expected 'daily' or 'full')")

    store = BigQueryStore(config)
    store.ensure_tables()
    client = PSNClient(config)

    started_at = datetime.now(timezone.utc)
    sync_mode = f"{mode}+legacy" if import_legacy else mode
    total_fetched = 0
    total_inserted = 0
    total_updated = 0

    try:
        filters = FULL_DISCOVERY_FILTERS if mode == "full" else DAILY_DISCOVERY_FILTERS
        source = "category_grid_full" if mode == "full" else "category_grid_daily"

        logger.info("Discovering concepts (%s) via %d filter(s)...", mode, len(filters))
        discovered = client.discover_concepts(filters)
        now = datetime.now(timezone.utc)
        ins, upd = store.merge_concepts(discovered, source=source, synced_at=now)
        total_fetched += len(discovered)
        total_inserted += ins
        total_updated += upd
        logger.info(
            "Category grid (%s): fetched=%d inserted=%d updated=%d",
            mode,
            len(discovered),
            ins,
            upd,
        )

        if import_legacy:
            logger.info(
                "Importing legacy concepts from %s.%s...",
                config.legacy_gcp_project,
                config.legacy_bq_dataset,
            )
            legacy = store.fetch_legacy_concepts()
            now = datetime.now(timezone.utc)
            ins_leg, upd_leg = store.merge_concepts(legacy, source="legacy_import", synced_at=now)
            total_fetched += len(legacy)
            total_inserted += ins_leg
            total_updated += upd_leg
            logger.info(
                "Legacy import: fetched=%d inserted=%d updated=%d",
                len(legacy),
                ins_leg,
                upd_leg,
            )

        store.record_pipeline_run(
            pipeline_name="ps_concepts_sync",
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
        }
    except Exception as exc:
        store.record_pipeline_run(
            pipeline_name="ps_concepts_sync",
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
