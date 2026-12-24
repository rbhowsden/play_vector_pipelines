from __future__ import annotations

import logging
from datetime import datetime, timezone

from xbox_scraper.bq_store import BigQueryStore
from xbox_scraper.config import Config
from xbox_scraper.xbox_client import XboxClient

logger = logging.getLogger(__name__)


def sync_catalog(
    config: Config,
    *,
    mode: str = "daily",
    include_sigls: bool = True,
    lookback_days: int | None = None,
    max_pages: int | None = None,
    dry_run: bool = False,
) -> dict[str, int]:
    if mode not in ("daily", "full"):
        raise ValueError(f"Unsupported mode: {mode!r} (expected 'daily' or 'full')")

    client = XboxClient(config)
    store = None if dry_run else BigQueryStore(config)
    if store is not None:
        store.ensure_tables()

    started_at = datetime.now(timezone.utc)
    sync_mode = f"{mode}+sigls" if include_sigls else mode
    total_fetched = 0
    total_inserted = 0
    total_updated = 0

    try:
        browse_source = "xbox_browse_full" if mode == "full" else "xbox_browse_daily"
        logger.info("Discovering Xbox products (%s) via emerald browse...", mode)
        discovered = client.discover_browse_products(
            mode=mode,
            lookback_days=lookback_days,
            max_pages=max_pages,
        )
        total_fetched += len(discovered)

        if store is not None:
            now = datetime.now(timezone.utc)
            ins, upd = store.merge_products(discovered, source=browse_source, synced_at=now)
            total_inserted += ins
            total_updated += upd
            logger.info(
                "Browse (%s): fetched=%d inserted=%d updated=%d",
                mode,
                len(discovered),
                ins,
                upd,
            )
        else:
            logger.info("Dry-run browse (%s): fetched=%d", mode, len(discovered))

        if include_sigls:
            logger.info("Discovering Game Pass / EA Play product IDs via SIGLs...")
            sigl_map = client.fetch_subscription_sigls()
            sigl_products: dict[str, str | None] = {pid: None for pid in sigl_map}
            total_fetched += len(sigl_products)

            if store is not None:
                now = datetime.now(timezone.utc)
                ins_sigl, upd_sigl = store.merge_products(
                    sigl_products,
                    source="gamepass_sigls",
                    synced_at=now,
                )
                total_inserted += ins_sigl
                total_updated += upd_sigl
                logger.info(
                    "SIGLs: fetched=%d inserted=%d updated=%d",
                    len(sigl_products),
                    ins_sigl,
                    upd_sigl,
                )
            else:
                logger.info("Dry-run SIGLs: fetched=%d", len(sigl_products))

        if store is not None:
            store.record_pipeline_run(
                pipeline_name="xbox_catalog_sync",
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
        if store is not None:
            store.record_pipeline_run(
                pipeline_name="xbox_catalog_sync",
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
