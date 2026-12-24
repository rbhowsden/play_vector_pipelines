from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from google.cloud import bigquery

from ps_scraper.config import Config

logger = logging.getLogger(__name__)

PIPELINE_RUNS_SCHEMA = [
    bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("pipeline_name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("sync_mode", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("started_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("finished_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("status", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("items_fetched", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("items_inserted", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("items_updated", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("error_message", "STRING", mode="NULLABLE"),
]

PS_CONCEPTS_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("first_source", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("sources", "STRING", mode="REPEATED"),
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("last_synced_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("needs_detail_refresh", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("needs_products_refresh", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("products_synced_at", "TIMESTAMP", mode="NULLABLE"),
]

PS_CONCEPTS_STAGING_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("source", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
]

_CONCEPT_DETAIL_CORE_FIELDS = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("fetch_success", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("error_code", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("country", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("language", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("name_en", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("concept_type", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("publisher_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("short_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("long_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("genres", "STRING", mode="REPEATED"),
    bigquery.SchemaField("sub_genres", "STRING", mode="REPEATED"),
    bigquery.SchemaField("synonyms", "STRING", mode="REPEATED"),
    bigquery.SchemaField("acronyms", "STRING", mode="REPEATED"),
    bigquery.SchemaField("release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("release_date_display", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("minimum_age", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("is_recommendable_on_store", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_searchable_on_store", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("storefronts", "STRING", mode="REPEATED"),
    bigquery.SchemaField("target_platforms", "STRING", mode="REPEATED"),
    bigquery.SchemaField("title_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("default_product_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("default_title_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("game_product_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("addon_product_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("game_product_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("addon_product_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("default_sku_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("formatted_base_price", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("plus_final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("plus_discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_campaign_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("promo_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("first_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("first_price_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("lowest_recent_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("subscription_brands", "STRING", mode="REPEATED"),
    bigquery.SchemaField("subscription_collection_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("is_best_selling", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_trending", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("download_size_bytes", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("spoken_languages_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("screen_languages_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("star_rating_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("star_rating_total", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_5_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_4_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_3_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_2_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_1_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("content_rating_authority", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("content_rating", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("content_descriptors", "STRING", mode="REPEATED"),
    bigquery.SchemaField("interactive_elements", "STRING", mode="REPEATED"),
    bigquery.SchemaField("max_offline_players", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("max_online_players", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("compatibility_notices_json", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("accessibility_notices_json", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("master_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("cover_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("background_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("logo_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("screenshot_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_hls_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("revision_all", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("content_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("raw_json", "STRING", mode="REQUIRED"),
]

PS_CONCEPT_DETAILS_SCHEMA = [
    *_CONCEPT_DETAIL_CORE_FIELDS,
    bigquery.SchemaField("first_enriched_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

PS_CONCEPT_DETAILS_STAGING_SCHEMA = [
    *_CONCEPT_DETAIL_CORE_FIELDS,
    bigquery.SchemaField("enriched_at", "TIMESTAMP", mode="REQUIRED"),
]

PS_CONCEPT_DETAILS_HISTORY_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("content_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("fetch_success", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("error_code", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("default_product_id", "STRING", mode="NULLABLE"),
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
    bigquery.SchemaField("is_best_selling", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_trending", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("star_rating_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("star_rating_total", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_5_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_4_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_3_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_2_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_1_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("game_product_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("addon_product_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("short_description", "STRING", mode="NULLABLE"),
]

_PRODUCT_CORE_FIELDS = [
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
    bigquery.SchemaField("formatted_base_price", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("plus_final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("plus_discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_campaign_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("promo_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("first_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("first_price_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("lowest_recent_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("subscription_brands", "STRING", mode="REPEATED"),
    bigquery.SchemaField("subscription_collection_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("entitlement_full_game_concept_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("entitlement_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("content_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("raw_json", "STRING", mode="REQUIRED"),
]

PS_PRODUCTS_SCHEMA = [
    *_PRODUCT_CORE_FIELDS,
    bigquery.SchemaField("first_enriched_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

PS_PRODUCTS_STAGING_SCHEMA = [
    *_PRODUCT_CORE_FIELDS,
    bigquery.SchemaField("enriched_at", "TIMESTAMP", mode="REQUIRED"),
]

PS_PRODUCTS_HISTORY_SCHEMA = [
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


def _utc_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


class BigQueryStore:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.client = bigquery.Client(project=config.gcp_project)
        self.dataset_ref = f"{config.gcp_project}.{config.bq_dataset}"

    def table_id(self, name: str) -> str:
        return f"{self.dataset_ref}.{name}"

    def ensure_tables(self) -> None:
        dataset = bigquery.Dataset(self.dataset_ref)
        dataset.location = "US"
        self.client.create_dataset(dataset, exists_ok=True)

        specs = [
            ("pipeline_runs", PIPELINE_RUNS_SCHEMA, None, None),
            ("ps_concepts", PS_CONCEPTS_SCHEMA, None, ["concept_id"]),
            ("ps_concepts_staging", PS_CONCEPTS_STAGING_SCHEMA, None, None),
            ("ps_concept_details", PS_CONCEPT_DETAILS_SCHEMA, None, ["concept_id"]),
            ("ps_concept_details_staging", PS_CONCEPT_DETAILS_STAGING_SCHEMA, None, None),
            (
                "ps_concept_details_history",
                PS_CONCEPT_DETAILS_HISTORY_SCHEMA,
                bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="snapshot_at"),
                ["concept_id"],
            ),
            ("ps_products", PS_PRODUCTS_SCHEMA, None, ["concept_id", "product_id"]),
            ("ps_products_staging", PS_PRODUCTS_STAGING_SCHEMA, None, None),
            (
                "ps_products_history",
                PS_PRODUCTS_HISTORY_SCHEMA,
                bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="snapshot_at"),
                ["concept_id", "product_id"],
            ),
        ]

        for name, schema, partitioning, clustering in specs:
            table = bigquery.Table(self.table_id(name), schema=schema)
            if partitioning is not None:
                table.time_partitioning = partitioning
            if clustering is not None:
                table.clustering_fields = clustering
            self.client.create_table(table, exists_ok=True)

        view_sql = f"""
        CREATE OR REPLACE VIEW `{self.table_id("ps_title_concept_map")}` AS
        SELECT
            title_id,
            concept_id,
            name,
            default_product_id,
            updated_at
        FROM `{self.table_id("ps_concept_details")}`,
        UNNEST(title_ids) AS title_id
        WHERE fetch_success = TRUE
        """
        self.client.query(view_sql).result()

    def _load_staging(
        self,
        staging_table: str,
        rows: list[dict[str, Any]],
        schema: list[bigquery.SchemaField],
    ) -> None:
        job_config = bigquery.LoadJobConfig(
            schema=schema,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        self.client.load_table_from_json(
            rows,
            self.table_id(staging_table),
            job_config=job_config,
        ).result()

    def merge_concepts(
        self,
        concepts: dict[int, str | None],
        *,
        source: str,
        synced_at: datetime,
    ) -> tuple[int, int]:
        if not concepts:
            return 0, 0
        synced_iso = _utc_iso(synced_at)
        rows = [
            {
                "concept_id": int(cid),
                "name": name,
                "source": source,
                "synced_at": synced_iso,
            }
            for cid, name in concepts.items()
        ]
        self._load_staging("ps_concepts_staging", rows, PS_CONCEPTS_STAGING_SCHEMA)

        counts_row = next(
            iter(
                self.client.query(
                    f"""
                    SELECT
                        COUNTIF(T.concept_id IS NULL) AS inserted_count,
                        COUNTIF(T.concept_id IS NOT NULL) AS updated_count
                    FROM `{self.table_id("ps_concepts_staging")}` S
                    LEFT JOIN `{self.table_id("ps_concepts")}` T
                      ON T.concept_id = S.concept_id
                    """
                ).result()
            )
        )
        inserted = int(counts_row["inserted_count"])
        updated = int(counts_row["updated_count"])

        self.client.query(
            f"""
            MERGE `{self.table_id("ps_concepts")}` T
            USING (
                SELECT
                    S.concept_id,
                    S.name,
                    S.source,
                    S.synced_at,
                    ARRAY(
                        SELECT DISTINCT src
                        FROM UNNEST(ARRAY_CONCAT(COALESCE(EXISTING.sources, []), [S.source])) AS src
                    ) AS merged_sources
                FROM `{self.table_id("ps_concepts_staging")}` S
                LEFT JOIN `{self.table_id("ps_concepts")}` EXISTING
                  ON EXISTING.concept_id = S.concept_id
            ) S
            ON T.concept_id = S.concept_id
            WHEN MATCHED THEN UPDATE SET
                name = COALESCE(S.name, T.name),
                sources = S.merged_sources,
                last_synced_at = S.synced_at
            WHEN NOT MATCHED THEN INSERT (
                concept_id,
                name,
                first_source,
                sources,
                first_seen_at,
                last_synced_at,
                needs_detail_refresh,
                needs_products_refresh,
                products_synced_at
            ) VALUES (
                S.concept_id,
                S.name,
                S.source,
                [S.source],
                S.synced_at,
                S.synced_at,
                TRUE,
                FALSE,
                NULL
            )
            """
        ).result()
        return inserted, updated

    def get_concept_ids_for_details(
        self,
        *,
        only_dirty: bool = False,
        limit: int | None = None,
    ) -> list[int]:
        where = "WHERE needs_detail_refresh = TRUE" if only_dirty else ""
        limit_clause = f"LIMIT {int(limit)}" if limit is not None else ""
        sql = f"""
        SELECT concept_id
        FROM `{self.table_id("ps_concepts")}`
        {where}
        ORDER BY needs_detail_refresh DESC, concept_id ASC
        {limit_clause}
        """
        return [int(row["concept_id"]) for row in self.client.query(sql).result()]

    def merge_concept_details(self, rows: list[dict[str, Any]]) -> tuple[int, int]:
        if not rows:
            return 0, 0
        deduped = list({int(row["concept_id"]): row for row in rows}.values())
        self._load_staging("ps_concept_details_staging", deduped, PS_CONCEPT_DETAILS_STAGING_SCHEMA)

        counts_row = next(
            iter(
                self.client.query(
                    f"""
                    SELECT
                        COUNTIF(T.concept_id IS NULL) AS inserted_count,
                        COUNTIF(T.concept_id IS NOT NULL AND T.content_hash != S.content_hash) AS updated_count
                    FROM `{self.table_id("ps_concept_details_staging")}` S
                    LEFT JOIN `{self.table_id("ps_concept_details")}` T
                      ON T.concept_id = S.concept_id
                    """
                ).result()
            )
        )
        inserted = int(counts_row["inserted_count"])
        updated = int(counts_row["updated_count"])

        self.client.query(
            f"""
            INSERT INTO `{self.table_id("ps_concept_details_history")}` (
                concept_id, snapshot_at, content_hash, fetch_success, error_code,
                name, default_product_id, is_free, original_price_cents, final_price_cents,
                discount_pct, plus_final_price_cents, plus_discount_pct, promo_start_at,
                promo_end_at, subscription_brands, subscription_collection_ids,
                is_best_selling, is_trending, release_date, star_rating_score,
                star_rating_total, star_5_count, star_4_count, star_3_count,
                star_2_count, star_1_count, game_product_count, addon_product_count,
                short_description
            )
            SELECT
                S.concept_id, S.enriched_at, S.content_hash, S.fetch_success, S.error_code,
                S.name, S.default_product_id, S.is_free, S.original_price_cents, S.final_price_cents,
                S.discount_pct, S.plus_final_price_cents, S.plus_discount_pct, S.promo_start_at,
                S.promo_end_at, S.subscription_brands, S.subscription_collection_ids,
                S.is_best_selling, S.is_trending, S.release_date, S.star_rating_score,
                S.star_rating_total, S.star_5_count, S.star_4_count, S.star_3_count,
                S.star_2_count, S.star_1_count, S.game_product_count, S.addon_product_count,
                S.short_description
            FROM `{self.table_id("ps_concept_details_staging")}` S
            LEFT JOIN `{self.table_id("ps_concept_details")}` T
              ON T.concept_id = S.concept_id
            WHERE T.concept_id IS NULL OR T.content_hash != S.content_hash
            """
        ).result()

        self.client.query(
            f"""
            MERGE `{self.table_id("ps_concepts")}` T
            USING (
                SELECT
                    S.concept_id,
                    S.name,
                    S.fetch_success,
                    S.game_product_count,
                    (
                        D.concept_id IS NULL
                        OR TO_JSON_STRING(S.game_product_ids) != TO_JSON_STRING(D.game_product_ids)
                    ) AS game_products_changed
                FROM `{self.table_id("ps_concept_details_staging")}` S
                LEFT JOIN `{self.table_id("ps_concept_details")}` D
                  ON D.concept_id = S.concept_id
            ) SRC
            ON T.concept_id = SRC.concept_id
            WHEN MATCHED THEN UPDATE SET
                name = COALESCE(SRC.name, T.name),
                needs_detail_refresh = FALSE,
                needs_products_refresh = CASE
                    WHEN SRC.fetch_success AND SRC.game_product_count > 1
                         AND (T.products_synced_at IS NULL OR SRC.game_products_changed)
                    THEN TRUE
                    ELSE T.needs_products_refresh
                END
            """
        ).result()

        core_cols = [f.name for f in _CONCEPT_DETAIL_CORE_FIELDS]
        update_cols = [c for c in core_cols if c != "concept_id"]
        update_set = ",\n                ".join(
            [f"{c} = S.{c}" for c in update_cols] + ["updated_at = S.enriched_at"]
        )
        insert_cols = ", ".join(core_cols + ["first_enriched_at", "updated_at"])
        insert_vals = ", ".join([f"S.{c}" for c in core_cols] + ["S.enriched_at", "S.enriched_at"])

        self.client.query(
            f"""
            MERGE `{self.table_id("ps_concept_details")}` T
            USING `{self.table_id("ps_concept_details_staging")}` S
            ON T.concept_id = S.concept_id
            WHEN MATCHED THEN UPDATE SET
                {update_set}
            WHEN NOT MATCHED THEN INSERT ({insert_cols})
            VALUES ({insert_vals})
            """
        ).result()

        return inserted, updated

    def get_concept_ids_for_products(
        self,
        *,
        include_addons: bool = False,
        all_concepts: bool = False,
        limit: int | None = None,
    ) -> list[int]:
        limit_clause = f"LIMIT {int(limit)}" if limit is not None else ""
        if all_concepts:
            sql = f"""
            SELECT concept_id
            FROM `{self.table_id("ps_concepts")}`
            ORDER BY concept_id ASC
            {limit_clause}
            """
        elif include_addons:
            sql = f"""
            SELECT C.concept_id
            FROM `{self.table_id("ps_concepts")}` C
            LEFT JOIN `{self.table_id("ps_concept_details")}` D
              ON D.concept_id = C.concept_id
            WHERE C.needs_products_refresh = TRUE
               OR (
                    C.products_synced_at IS NULL
                    AND D.fetch_success = TRUE
                    AND (D.game_product_count > 1 OR D.addon_product_count > 0)
               )
            ORDER BY C.concept_id ASC
            {limit_clause}
            """
        else:
            sql = f"""
            SELECT concept_id
            FROM `{self.table_id("ps_concepts")}`
            WHERE needs_products_refresh = TRUE
            ORDER BY concept_id ASC
            {limit_clause}
            """
        return [int(row["concept_id"]) for row in self.client.query(sql).result()]

    def merge_products(
        self,
        rows: list[dict[str, Any]],
        *,
        synced_concept_ids: list[int],
        synced_at: datetime,
    ) -> tuple[int, int]:
        inserted = 0
        updated = 0

        if rows:
            deduped = list({str(row["product_id"]): row for row in rows}.values())
            self._load_staging("ps_products_staging", deduped, PS_PRODUCTS_STAGING_SCHEMA)

            counts_row = next(
                iter(
                    self.client.query(
                        f"""
                        SELECT
                            COUNTIF(T.product_id IS NULL) AS inserted_count,
                            COUNTIF(T.product_id IS NOT NULL AND T.content_hash != S.content_hash) AS updated_count
                        FROM `{self.table_id("ps_products_staging")}` S
                        LEFT JOIN `{self.table_id("ps_products")}` T
                          ON T.product_id = S.product_id
                        """
                    ).result()
                )
            )
            inserted = int(counts_row["inserted_count"])
            updated = int(counts_row["updated_count"])

            self.client.query(
                f"""
                INSERT INTO `{self.table_id("ps_products_history")}` (
                    product_id, concept_id, snapshot_at, content_hash, name,
                    top_category, store_display_classification, is_free,
                    original_price_cents, final_price_cents, discount_pct,
                    plus_final_price_cents, plus_discount_pct, promo_start_at,
                    promo_end_at, subscription_brands, subscription_collection_ids,
                    entitlement_full_game_concept_ids
                )
                SELECT
                    S.product_id, S.concept_id, S.enriched_at, S.content_hash, S.name,
                    S.top_category, S.store_display_classification, S.is_free,
                    S.original_price_cents, S.final_price_cents, S.discount_pct,
                    S.plus_final_price_cents, S.plus_discount_pct, S.promo_start_at,
                    S.promo_end_at, S.subscription_brands, S.subscription_collection_ids,
                    S.entitlement_full_game_concept_ids
                FROM `{self.table_id("ps_products_staging")}` S
                LEFT JOIN `{self.table_id("ps_products")}` T
                  ON T.product_id = S.product_id
                WHERE T.product_id IS NULL OR T.content_hash != S.content_hash
                """
            ).result()

            core_cols = [f.name for f in _PRODUCT_CORE_FIELDS]
            update_cols = [c for c in core_cols if c != "product_id"]
            update_set = ",\n                ".join(
                [f"{c} = S.{c}" for c in update_cols] + ["updated_at = S.enriched_at"]
            )
            insert_cols = ", ".join(core_cols + ["first_enriched_at", "updated_at"])
            insert_vals = ", ".join([f"S.{c}" for c in core_cols] + ["S.enriched_at", "S.enriched_at"])

            self.client.query(
                f"""
                MERGE `{self.table_id("ps_products")}` T
                USING `{self.table_id("ps_products_staging")}` S
                ON T.product_id = S.product_id
                WHEN MATCHED THEN UPDATE SET
                    {update_set}
                WHEN NOT MATCHED THEN INSERT ({insert_cols})
                VALUES ({insert_vals})
                """
            ).result()

        if synced_concept_ids:
            job_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("synced_at", "TIMESTAMP", synced_at),
                    bigquery.ArrayQueryParameter("concept_ids", "INT64", synced_concept_ids),
                ]
            )
            self.client.query(
                f"""
                UPDATE `{self.table_id("ps_concepts")}`
                SET needs_products_refresh = FALSE,
                    products_synced_at = @synced_at
                WHERE concept_id IN UNNEST(@concept_ids)
                """,
                job_config=job_config,
            ).result()

        return inserted, updated

    def fetch_legacy_concepts(self) -> dict[int, str | None]:
        legacy_prefix = f"{self.config.legacy_gcp_project}.{self.config.legacy_bq_dataset}"
        concepts: dict[int, str | None] = {}
        for table_name, has_name in (("concept_metadata", True), ("concept_discovery", False)):
            full_id = f"{legacy_prefix}.{table_name}"
            try:
                if has_name:
                    sql = f"SELECT SAFE_CAST(concept_id AS INT64) AS cid, ANY_VALUE(name) AS name FROM `{full_id}` GROUP BY cid HAVING cid IS NOT NULL"
                else:
                    sql = f"SELECT DISTINCT SAFE_CAST(concept_id AS INT64) AS cid, CAST(NULL AS STRING) AS name FROM `{full_id}` WHERE SAFE_CAST(concept_id AS INT64) IS NOT NULL"
                for row in self.client.query(sql).result():
                    cid = int(row["cid"])
                    name = row["name"]
                    if cid not in concepts or (name and not concepts[cid]):
                        concepts[cid] = name
            except Exception as exc:
                logger.warning("Skipping legacy table %s: %s", full_id, exc)
        return concepts

    def record_pipeline_run(
        self,
        *,
        pipeline_name: str,
        sync_mode: str,
        started_at: datetime,
        finished_at: datetime,
        status: str,
        items_fetched: int,
        items_inserted: int,
        items_updated: int,
        error_message: str | None = None,
    ) -> str:
        run_id = str(uuid.uuid4())
        row = {
            "run_id": run_id,
            "pipeline_name": pipeline_name,
            "sync_mode": sync_mode,
            "started_at": _utc_iso(started_at),
            "finished_at": _utc_iso(finished_at),
            "status": status,
            "items_fetched": items_fetched,
            "items_inserted": items_inserted,
            "items_updated": items_updated,
            "error_message": error_message,
        }
        job_config = bigquery.LoadJobConfig(
            schema=PIPELINE_RUNS_SCHEMA,
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        )
        self.client.load_table_from_json(
            [row],
            self.table_id("pipeline_runs"),
            job_config=job_config,
        ).result()
        return run_id
