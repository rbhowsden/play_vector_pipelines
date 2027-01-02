"""PlayStation child products (editions/bundles/DLCs) sync -> products + products_history."""

from __future__ import annotations

import argparse
import logging
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from google.cloud import bigquery
from psnawp_api.core.psnawp_exceptions import PSNAWPNotFoundError

from .bq import (
    bq_env,
    check_no_partition_expiration,
    ensure_datasets,
    ensure_pipeline_runs,
    ensure_table,
    load_rows_parquet,
    load_sql,
    record_run,
    safe_record_failed_run,
)
from .http_client import PsnHttpClient, load_npsso, redact_secrets
from .sync_concepts import CONCEPTS_BQ_SCHEMA, merge_concepts
from .sync_details import (
    compute_hash,
    extract_release_info,
    int_or_none,
    parse_iso_ts,
    parse_sku_and_offers,
)

logger = logging.getLogger(__name__)

CATALOG_CONCEPT_PRODUCTS_URL = "https://m.np.playstation.com/api/catalog/v2/concepts/{concept_id}/products"

_PRODUCTS_CORE_FIELDS = [
    bigquery.SchemaField("product_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("title_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("top_category", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("store_classification", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("store_display_classification", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("edition_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("edition_type", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("edition_features", "STRING", mode="REPEATED"),
    bigquery.SchemaField("is_default_product", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("storefronts", "STRING", mode="REPEATED"),
    bigquery.SchemaField("target_platforms", "STRING", mode="REPEATED"),
    bigquery.SchemaField("release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("primary_sku_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("plus_final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("plus_discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("promo_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("first_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("first_price_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("subscription_brands", "STRING", mode="REPEATED"),
    bigquery.SchemaField("subscription_collection_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("entitlement_full_game_concept_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("entitlement_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("content_hash", "STRING", mode="REQUIRED"),
]

PRODUCTS_BQ_SCHEMA = [
    *_PRODUCTS_CORE_FIELDS,
    bigquery.SchemaField("first_enriched_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

PRODUCTS_STAGING_BQ_SCHEMA = [
    *_PRODUCTS_CORE_FIELDS,
    bigquery.SchemaField("enriched_at", "TIMESTAMP", mode="REQUIRED"),
]

PRODUCTS_HISTORY_BQ_SCHEMA = [
    bigquery.SchemaField("product_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("content_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("top_category", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("store_display_classification", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("plus_final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("plus_discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("promo_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("subscription_brands", "STRING", mode="REPEATED"),
    bigquery.SchemaField("subscription_collection_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("entitlement_full_game_concept_ids", "INT64", mode="REPEATED"),
]


def parse_product(raw: dict[str, Any], concept_id: int, now: datetime) -> dict[str, Any]:
    skus = raw.get("skus") or []
    pricing = parse_sku_and_offers(skus, raw.get("offers"), now)
    edition = raw.get("edition") or {}
    first_price = raw.get("firstPrice") or {}
    release_date, _ = extract_release_info(raw.get("releaseDate"), now, localized_fallback=raw.get("localizedReleaseDate"))

    full_game_concept_ids: set[int] = set()
    entitlement_ids: set[str] = set()
    for sku in skus:
        for ent in sku.get("entitlements") or []:
            if ent.get("id"):
                entitlement_ids.add(str(ent["id"]))
            if ent.get("featureType") == "FULL_GAME":
                ecid = int_or_none(ent.get("conceptId"))
                if ecid is not None:
                    full_game_concept_ids.add(ecid)

    row: dict[str, Any] = {
        "product_id": str(raw["id"]),
        "concept_id": int_or_none(raw.get("conceptId")) or concept_id,
        "title_id": raw.get("titleId"),
        "name": raw.get("name"),
        "top_category": raw.get("topCategory"),
        "store_classification": raw.get("storeClassification"),
        "store_display_classification": raw.get("storeDisplayClassification"),
        "edition_name": edition.get("name") or None,
        "edition_type": edition.get("type") or None,
        "edition_features": list(dict.fromkeys(edition.get("features") or [])),
        "is_default_product": bool(raw.get("isDefaultProduct", False)),
        "storefronts": list(dict.fromkeys(raw.get("storeFronts") or [])),
        "target_platforms": list(dict.fromkeys(raw.get("targetPlatforms") or [])),
        "release_date": release_date,
        "primary_sku_id": pricing["primary_sku_id"],
        "is_free": pricing["is_free"],
        "original_price_cents": pricing["original_price_cents"],
        "final_price_cents": pricing["final_price_cents"],
        "discount_pct": pricing["discount_pct"],
        "plus_final_price_cents": pricing["plus_final_price_cents"],
        "plus_discount_pct": pricing["plus_discount_pct"],
        "promo_id": pricing["promo_id"],
        "promo_start_at": pricing["promo_start_at"],
        "promo_end_at": pricing["promo_end_at"],
        "first_price_cents": int_or_none(first_price.get("price")),
        "first_price_at": parse_iso_ts(first_price.get("startDate")),
        "subscription_brands": pricing["subscription_brands"],
        "subscription_collection_ids": pricing["subscription_collection_ids"],
        "entitlement_full_game_concept_ids": sorted(full_game_concept_ids),
        "entitlement_ids": sorted(entitlement_ids),
    }

    # Hash core product/price/subscription attributes (excluding promo date/ID noise).
    hash_fields = {
        "name": row["name"],
        "top_category": row["top_category"],
        "store_display_classification": row["store_display_classification"],
        "edition_name": row["edition_name"],
        "edition_features": row["edition_features"],
        "is_default_product": row["is_default_product"],
        "storefronts": row["storefronts"],
        "target_platforms": row["target_platforms"],
        "release_date": release_date.isoformat() if release_date else None,
        "is_free": row["is_free"],
        "original_price_cents": row["original_price_cents"],
        "final_price_cents": row["final_price_cents"],
        "discount_pct": row["discount_pct"],
        "plus_final_price_cents": row["plus_final_price_cents"],
        "plus_discount_pct": row["plus_discount_pct"],
        "subscription_brands": row["subscription_brands"],
        "subscription_collection_ids": row["subscription_collection_ids"],
        "entitlement_full_game_concept_ids": row["entitlement_full_game_concept_ids"],
    }
    row["content_hash"] = compute_hash(hash_fields)
    row["enriched_at"] = now
    return row


def fetch_concept_products(
    http: PsnHttpClient,
    concept_id: int,
    *,
    country: str = "US",
    language: str = "en-US",
    age: int = 99,
    page_size: int = 100,
) -> list[dict[str, Any]]:
    products: list[dict[str, Any]] = []
    offset = 0
    while True:
        payload = http.get_json(
            CATALOG_CONCEPT_PRODUCTS_URL.format(concept_id=concept_id),
            params={"age": age, "country": country, "language": language, "limit": page_size, "offset": offset},
        )
        batch = payload.get("products") or []
        products.extend(batch)
        total_count = payload.get("totalCount")
        next_offset = payload.get("nextOffset")
        if not batch or next_offset is None or next_offset <= offset:
            break
        if total_count is not None and len(products) >= total_count:
            break
        offset = next_offset
    return products


def run_products_sync(
    *,
    include_addons: bool = False,
    all_concepts: bool = False,
    limit: int | None = None,
    flush_concepts: int = 50,
    env_file: Path | str | None = None,
) -> dict[str, int]:
    project, dataset, staging, location = bq_env(env_file)
    npsso = load_npsso()
    country = os.getenv("PSN_COUNTRY", "US").strip() or "US"
    language = os.getenv("PSN_LANGUAGE", "en-US").strip() or "en-US"
    age = int(os.getenv("PSN_AGE", "99"))
    interval = float(os.getenv("PSN_REQUEST_INTERVAL_SECONDS", "3.0"))

    ds_id = f"{project}.{dataset}"
    stg_id = f"{project}.{staging}"
    concepts_tbl, concepts_stg = f"{ds_id}.concepts", f"{stg_id}.concepts_staging"
    games_tbl = f"{ds_id}.games"
    products_tbl, products_stg = f"{ds_id}.products", f"{stg_id}.products_staging"
    products_hist_tbl = f"{ds_id}.products_history"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id)
    day_snapshot = bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="snapshot_at")
    ensure_table(bq, concepts_tbl, CONCEPTS_BQ_SCHEMA, clustering_fields=["concept_id"])
    ensure_table(bq, products_tbl, PRODUCTS_BQ_SCHEMA, clustering_fields=["concept_id", "product_id"])
    ensure_table(bq, products_hist_tbl, PRODUCTS_HISTORY_BQ_SCHEMA, time_partitioning=day_snapshot, clustering_fields=["concept_id", "product_id"])
    check_no_partition_expiration(bq, [products_hist_tbl])

    run_id = uuid.uuid4().hex
    started_at = datetime.now(timezone.utc)
    sync_mode = "ALL" if all_concepts else ("MULTI_EDITION+ADDONS" if include_addons else "MULTI_EDITION")

    fetched = inserted = updated = concepts_done = 0
    product_buf: list[dict[str, Any]] = []
    synced_cids_buf: list[int] = []
    discovered_bundle_cids: set[int] = set()

    def _flush() -> None:
        nonlocal inserted, updated
        if not product_buf and not synced_cids_buf:
            return
        now = datetime.now(timezone.utc)
        batch_ins = batch_upd = 0

        if product_buf:
            deduped = list({r["product_id"]: r for r in product_buf}.values())
            load_rows_parquet(bq, products_stg, deduped, PRODUCTS_STAGING_BQ_SCHEMA, location=location)

            hist_job = bq.query(
                load_sql("products_history.sql", history_tbl=products_hist_tbl, staging_tbl=products_stg, products_tbl=products_tbl),
                location=location,
            )
            hist_job.result()

            merge_job = bq.query(
                load_sql("products_merge.sql", products_tbl=products_tbl, staging_tbl=products_stg),
                location=location,
            )
            merge_job.result()
            batch_ins = int(merge_job.dml_stats.inserted_row_count or 0)
            batch_upd = max(0, int(hist_job.dml_stats.inserted_row_count or 0) - batch_ins)
            inserted += batch_ins
            updated += batch_upd

        if synced_cids_buf:
            q_cfg = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("synced_at", "TIMESTAMP", now),
                    bigquery.ArrayQueryParameter("concept_ids", "INT64", synced_cids_buf),
                ]
            )
            bq.query(load_sql("products_mark_synced.sql", concepts_tbl=concepts_tbl), job_config=q_cfg, location=location).result()

        if discovered_bundle_cids:
            merge_concepts(
                bq, concepts_tbl, concepts_stg,
                {cid: None for cid in discovered_bundle_cids},
                source="bundle_entitlement", synced_at=now, location=location,
            )
            discovered_bundle_cids.clear()

        logger.info(
            "Flushed %d product(s) across %d concept(s) -> inserted=%d changed=%d",
            len(product_buf), len(synced_cids_buf), batch_ins, batch_upd,
        )
        product_buf.clear()
        synced_cids_buf.clear()

    try:
        q_params: list[bigquery.ScalarQueryParameter] = []
        limit_clause = ""
        if limit is not None:
            limit_clause = "LIMIT @limit"
            q_params.append(bigquery.ScalarQueryParameter("limit", "INT64", int(limit)))

        if all_concepts:
            sql = load_sql("products_pending_all.sql", concepts_tbl=concepts_tbl, limit_clause=limit_clause)
        elif include_addons:
            sql = load_sql("products_pending_addons.sql", concepts_tbl=concepts_tbl, games_tbl=games_tbl, limit_clause=limit_clause)
        else:
            sql = load_sql("products_pending.sql", concepts_tbl=concepts_tbl, limit_clause=limit_clause)
        q_cfg = bigquery.QueryJobConfig(query_parameters=q_params) if q_params else None
        targets = [int(r["concept_id"]) for r in bq.query(sql, job_config=q_cfg, location=location).result()]

        logger.info("Starting products sync run_id=%s mode=%s targets=%d", run_id, sync_mode, len(targets))
        with PsnHttpClient(npsso, country=country, language=language, min_interval_seconds=interval) as http:
            for cid in targets:
                try:
                    raw_products = fetch_concept_products(http, cid, country=country, language=language, age=age)
                except PSNAWPNotFoundError:
                    # Some retired/delisted concepts 404 on /products; mark synced so they aren't retried forever.
                    logger.warning("Concept %d returned 404 on /products; marking synced", cid)
                    synced_cids_buf.append(cid)
                    concepts_done += 1
                    continue

                now = datetime.now(timezone.utc)
                for raw in raw_products:
                    parsed = parse_product(raw, concept_id=cid, now=now)
                    product_buf.append(parsed)
                    fetched += 1
                    for ent_cid in parsed["entitlement_full_game_concept_ids"]:
                        if ent_cid != cid:
                            discovered_bundle_cids.add(ent_cid)

                synced_cids_buf.append(cid)
                concepts_done += 1
                if len(synced_cids_buf) >= flush_concepts:
                    _flush()

        _flush()
        record_run(
            bq, ds_id, run_id=run_id, pipeline_name="products", sync_mode=sync_mode,
            started_at=started_at, status="SUCCESS",
            fetched=fetched, inserted=inserted, updated=updated,
            secret=npsso, location=location,
        )
        logger.info("products SUCCESS run_id=%s concepts=%d fetched=%d inserted=%d changed=%d", run_id, concepts_done, fetched, inserted, updated)
        return {"concepts": concepts_done, "fetched": fetched, "inserted": inserted, "updated": updated}
    except KeyboardInterrupt:
        logger.warning("Interrupted by user; flushing %d buffered product(s)...", len(product_buf))
        _flush()
        record_run(
            bq, ds_id, run_id=run_id, pipeline_name="products", sync_mode=sync_mode,
            started_at=started_at, status="INTERRUPTED",
            fetched=fetched, inserted=inserted, updated=updated,
            error_message="KeyboardInterrupt", secret=npsso, location=location,
        )
        raise
    except Exception as exc:
        logger.error("products FAILED run_id=%s: %s", run_id, redact_secrets(str(exc), npsso))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="products", sync_mode=sync_mode,
            started_at=started_at, fetched=fetched, inserted=inserted, updated=updated,
            error_message=str(exc), secret=npsso, location=location,
        )
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sync child PlayStation products (editions/bundles/DLCs) into BigQuery.")
    parser.add_argument("--include-addons", action="store_true")
    parser.add_argument("--all", dest="all_concepts", action="store_true")
    parser.add_argument("--limit", type=int, default=None)
    parser.add_argument("--flush-concepts", type=int, default=50)
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    run_products_sync(
        include_addons=args.include_addons,
        all_concepts=args.all_concepts,
        limit=args.limit,
        flush_concepts=args.flush_concepts,
        env_file=args.env_file,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
