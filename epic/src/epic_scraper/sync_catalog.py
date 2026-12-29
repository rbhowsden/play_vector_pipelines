from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

from epic_scraper.bq_store import BigQueryStore
from epic_scraper.config import Config
from epic_scraper.epic_client import EpicClient
from epic_scraper.parsers import (
    extract_free_giveaways,
    extract_product_slug,
    parse_offer,
    parse_tag,
)

logger = logging.getLogger(__name__)


def sync_catalog(
    config: Config,
    *,
    mode: str = "full",
    include_tags: bool = True,
    include_free_games: bool = True,
    include_rankings: bool = True,
    lookback_days: int | None = None,
    max_pages: int | None = None,
    max_requests: int | None = None,
    flush_size: int | None = None,
    dry_run: bool = False,
) -> dict[str, int]:
    if mode not in ("daily", "full"):
        raise ValueError(f"Unsupported mode: {mode!r} (expected 'daily' or 'full')")

    client = EpicClient(config)
    store = None if dry_run else BigQueryStore(config)
    if store is not None:
        store.ensure_tables()

    effective_flush_size = flush_size or config.catalog_flush_size
    started_at = datetime.now(timezone.utc)
    source = "epic_graphql_full" if mode == "full" else "epic_graphql_daily"

    tags_synced = 0
    free_games_fetched = 0
    ranked_offers_fetched = 0
    total_fetched = 0
    total_inserted = 0
    total_updated = 0
    total_pricing_changes = 0
    total_rankings_changes = 0
    total_sandboxes_discovered = 0
    expected_total = 0
    overflow_buckets = 0
    requests_made = 0

    try:
        # 1. Reference tag lookup table
        if include_tags:
            logger.info("Refreshing Epic Store tag taxonomy via Catalog.tags...")
            raw_tags = client.fetch_tags()
            tag_now = datetime.now(timezone.utc)
            tag_rows = [parse_tag(t, tag_now) for t in raw_tags]
            if store is not None:
                tags_synced = store.replace_tags(tag_rows)
                logger.info("Replaced epic_tags with %d tags.", tags_synced)
            else:
                tags_synced = len(tag_rows)
                logger.info("Dry-run tags: fetched=%d", tags_synced)

        # 2. Active & upcoming free game giveaways (Akamai static JSON)
        free_elements: list[dict[str, Any]] = []
        giveaway_by_offer_id: dict[str, dict[str, Any]] = {}
        giveaway_by_slug: dict[str, dict[str, Any]] = {}
        if include_free_games:
            logger.info("Fetching Epic freeGamesPromotions from Akamai static feed...")
            free_elements = client.fetch_free_games_promotions()
            free_games_fetched = len(free_elements)
            giveaway_by_offer_id, giveaway_by_slug = extract_free_giveaways(
                free_elements,
                datetime.now(timezone.utc),
            )
            logger.info(
                "Free games feed: %d element(s), %d active/upcoming giveaway window(s).",
                free_games_fetched,
                len(giveaway_by_offer_id),
            )

        # 3. Live storefront chart rankings (Akamai storefrontLayout JSON)
        rankings_by_offer: dict[str, dict[str, Any]] = {}
        if include_rankings:
            logger.info("Fetching Epic live storefront charts from Akamai storefrontLayout...")
            rankings_by_offer = client.fetch_storefront_rankings()
            ranked_offers_fetched = len(rankings_by_offer)
            logger.info("Storefront charts: %d ranked/featured offer(s).", ranked_offers_fetched)

        # 4. Full or daily incremental GraphQL catalog sweep
        if mode == "full":
            logger.info("Running lossless full Epic Store catalog sweep (%s/%s)...", config.country, config.locale)
            offers_by_id, stats = client.discover_catalog_full(max_requests=max_requests)
            expected_total = stats["expected_total"]
            overflow_buckets = stats["overflow_buckets"]
            requests_made = stats["requests_made"]
        else:
            logger.info("Running daily incremental Epic Store catalog sweep (%s/%s)...", config.country, config.locale)
            offers_by_id = client.discover_catalog_daily(
                lookback_days=lookback_days,
                max_pages=max_pages,
            )
            expected_total = len(offers_by_id)

        # Ensure free-giveaway vault offers (sometimes hidden outside regular browse) are included
        for el in free_elements:
            oid = str(el.get("id") or "").strip()
            if oid and oid not in offers_by_id:
                offers_by_id[oid] = el

        # 5. Parse all offers into normalized BigQuery slices
        parse_now = datetime.now(timezone.utc)
        slices: list[dict[str, dict[str, Any]]] = []
        for oid, raw in offers_by_id.items():
            giveaway = giveaway_by_offer_id.get(oid)
            if giveaway is None and str(raw.get("offerType") or "").upper() == "BASE_GAME":
                pslug, _, _ = extract_product_slug(raw)
                if pslug:
                    giveaway = giveaway_by_slug.get(pslug)
            ranking = rankings_by_offer.get(oid)
            slices.append(parse_offer(raw, parse_now, giveaway=giveaway, ranking=ranking))
        total_fetched = len(slices)

        # 6. Chunked BigQuery flushes
        if store is not None:
            for start in range(0, len(slices), effective_flush_size):
                chunk = slices[start : start + effective_flush_size]
                res = store.merge_catalog_slices(chunk, source=source)
                total_inserted += res["offers_inserted"]
                total_updated += res["offers_updated"]
                total_pricing_changes += res["pricing_changes"]
                total_rankings_changes += res["rankings_changes"]
                total_sandboxes_discovered += res["sandboxes_discovered"]
                logger.info(
                    "Flushed %d offers -> inserted=%d updated=%d pricing_changes=%d rankings_changes=%d new_sandboxes=%d (%d/%d)",
                    len(chunk),
                    res["offers_inserted"],
                    res["offers_updated"],
                    res["pricing_changes"],
                    res["rankings_changes"],
                    res["sandboxes_discovered"],
                    min(start + len(chunk), len(slices)),
                    len(slices),
                )

            store.record_pipeline_run(
                pipeline_name="epic_catalog_sync",
                sync_mode=mode,
                started_at=started_at,
                finished_at=datetime.now(timezone.utc),
                status="success",
                items_fetched=total_fetched,
                items_inserted=total_inserted,
                items_updated=total_pricing_changes + total_rankings_changes,
            )
        else:
            unique_sandboxes = len({s["offer"]["namespace"] for s in slices if s["offer"]["namespace"]})
            logger.info(
                "Dry-run catalog (%s): fetched=%d expected=%d unique_sandboxes=%d tags=%d free_games=%d ranked=%d overflows=%d",
                mode,
                total_fetched,
                expected_total,
                unique_sandboxes,
                tags_synced,
                free_games_fetched,
                ranked_offers_fetched,
                overflow_buckets,
            )

        return {
            "fetched": total_fetched,
            "expected": expected_total,
            "inserted": total_inserted,
            "updated": total_updated,
            "pricing_changes": total_pricing_changes,
            "rankings_changes": total_rankings_changes,
            "sandboxes_discovered": total_sandboxes_discovered,
            "tags_synced": tags_synced,
            "free_games_fetched": free_games_fetched,
            "ranked_offers_fetched": ranked_offers_fetched,
            "overflow_buckets": overflow_buckets,
            "requests_made": requests_made,
        }
    except Exception as exc:
        if store is not None:
            store.record_pipeline_run(
                pipeline_name="epic_catalog_sync",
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
