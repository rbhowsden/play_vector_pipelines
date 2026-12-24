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

_PS_GAMES_CORE_FIELDS = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("fetch_success", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("error_code", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("name_en", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("publisher_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("short_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("long_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("is_coming_soon", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("ps4", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("ps5", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("vr_supported", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("psvr2_supported", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("online_play", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("remote_play", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("ps5_pro_enhanced", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("max_offline_players", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("max_online_players", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("download_size_bytes", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("spoken_languages_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("screen_languages_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("content_rating", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("content_descriptors", "STRING", mode="REPEATED"),
    bigquery.SchemaField("interactive_elements", "STRING", mode="REPEATED"),
    bigquery.SchemaField("genres", "STRING", mode="REPEATED"),
    bigquery.SchemaField("sub_genres", "STRING", mode="REPEATED"),
    bigquery.SchemaField("synonyms", "STRING", mode="REPEATED"),
    bigquery.SchemaField("acronyms", "STRING", mode="REPEATED"),
    bigquery.SchemaField("title_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("default_product_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("default_title_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("game_product_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("addon_product_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("game_product_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("addon_product_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("first_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("first_price_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("raw_json", "STRING", mode="REQUIRED"),
]

PS_GAMES_SCHEMA = [
    *_PS_GAMES_CORE_FIELDS,
    bigquery.SchemaField("first_enriched_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

PS_GAMES_STAGING_SCHEMA = [
    *_PS_GAMES_CORE_FIELDS,
    bigquery.SchemaField("enriched_at", "TIMESTAMP", mode="REQUIRED"),
]

PS_MEDIA_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("master_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("cover_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("background_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("logo_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("screenshot_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_hls_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

_PS_PRICING_FIELDS = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("default_sku_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("plus_final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("plus_discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("promo_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("is_best_selling", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_trending", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("pricing_hash", "STRING", mode="REQUIRED"),
]

PS_PRICING_SCHEMA = [
    *_PS_PRICING_FIELDS,
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

PS_PRICING_HISTORY_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("pricing_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("default_sku_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("plus_final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("plus_discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("promo_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("is_best_selling", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_trending", "BOOL", mode="NULLABLE"),
]

_PS_SUBSCRIPTIONS_FIELDS = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("subscription_brands", "STRING", mode="REPEATED"),
    bigquery.SchemaField("subscription_collection_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("subscriptions_hash", "STRING", mode="REQUIRED"),
]

PS_SUBSCRIPTIONS_SCHEMA = [
    *_PS_SUBSCRIPTIONS_FIELDS,
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

PS_SUBSCRIPTIONS_HISTORY_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("subscriptions_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("subscription_brands", "STRING", mode="REPEATED"),
    bigquery.SchemaField("subscription_collection_ids", "STRING", mode="REPEATED"),
]

_PS_RATINGS_FIELDS = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("star_rating_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("star_rating_total", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_5_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_4_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_3_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_2_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_1_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("ratings_hash", "STRING", mode="REQUIRED"),
]

PS_RATINGS_SCHEMA = [
    *_PS_RATINGS_FIELDS,
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

PS_RATINGS_HISTORY_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("ratings_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("star_rating_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("star_rating_total", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_5_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_4_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_3_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_2_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("star_1_count", "INT64", mode="NULLABLE"),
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

        day_snapshot = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="snapshot_at",
        )

        specs = [
            ("pipeline_runs", PIPELINE_RUNS_SCHEMA, None, None),
            ("ps_concepts", PS_CONCEPTS_SCHEMA, None, ["concept_id"]),
            ("ps_concepts_staging", PS_CONCEPTS_STAGING_SCHEMA, None, None),
            ("ps_games", PS_GAMES_SCHEMA, None, ["concept_id"]),
            ("ps_games_staging", PS_GAMES_STAGING_SCHEMA, None, None),
            ("ps_media", PS_MEDIA_SCHEMA, None, ["concept_id"]),
            ("ps_media_staging", PS_MEDIA_SCHEMA, None, None),
            ("ps_pricing", PS_PRICING_SCHEMA, None, ["concept_id"]),
            ("ps_pricing_staging", PS_PRICING_SCHEMA, None, None),
            ("ps_pricing_history", PS_PRICING_HISTORY_SCHEMA, day_snapshot, ["concept_id"]),
            ("ps_subscriptions", PS_SUBSCRIPTIONS_SCHEMA, None, ["concept_id"]),
            ("ps_subscriptions_staging", PS_SUBSCRIPTIONS_SCHEMA, None, None),
            ("ps_subscriptions_history", PS_SUBSCRIPTIONS_HISTORY_SCHEMA, day_snapshot, ["concept_id"]),
            ("ps_ratings", PS_RATINGS_SCHEMA, None, ["concept_id"]),
            ("ps_ratings_staging", PS_RATINGS_SCHEMA, None, None),
            ("ps_ratings_history", PS_RATINGS_HISTORY_SCHEMA, day_snapshot, ["concept_id"]),
            ("ps_products", PS_PRODUCTS_SCHEMA, None, ["concept_id", "product_id"]),
            ("ps_products_staging", PS_PRODUCTS_STAGING_SCHEMA, None, None),
            ("ps_products_history", PS_PRODUCTS_HISTORY_SCHEMA, day_snapshot, ["concept_id", "product_id"]),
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
        FROM `{self.table_id("ps_games")}`,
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

    def merge_concept_slices(
        self,
        slices: list[dict[str, dict[str, Any]]],
    ) -> dict[str, int]:
        if not slices:
            return {
                "games_inserted": 0,
                "pricing_changes": 0,
                "subscriptions_changes": 0,
                "ratings_changes": 0,
            }

        games_deduped = list({int(s["game"]["concept_id"]): s["game"] for s in slices}.values())
        media_deduped = list({int(s["media"]["concept_id"]): s["media"] for s in slices}.values())
        pricing_deduped = list({int(s["pricing"]["concept_id"]): s["pricing"] for s in slices}.values())
        subs_deduped = list({int(s["subscriptions"]["concept_id"]): s["subscriptions"] for s in slices}.values())
        ratings_deduped = list({int(s["ratings"]["concept_id"]): s["ratings"] for s in slices}.values())

        self._load_staging("ps_games_staging", games_deduped, PS_GAMES_STAGING_SCHEMA)
        self._load_staging("ps_media_staging", media_deduped, PS_MEDIA_SCHEMA)
        self._load_staging("ps_pricing_staging", pricing_deduped, PS_PRICING_SCHEMA)
        self._load_staging("ps_subscriptions_staging", subs_deduped, PS_SUBSCRIPTIONS_SCHEMA)
        self._load_staging("ps_ratings_staging", ratings_deduped, PS_RATINGS_SCHEMA)

        counts = next(
            iter(
                self.client.query(
                    f"""
                    SELECT
                        (SELECT COUNTIF(T.concept_id IS NULL)
                         FROM `{self.table_id("ps_games_staging")}` S
                         LEFT JOIN `{self.table_id("ps_games")}` T USING (concept_id)) AS games_inserted,
                        (SELECT COUNTIF(T.concept_id IS NULL OR T.pricing_hash != S.pricing_hash)
                         FROM `{self.table_id("ps_pricing_staging")}` S
                         LEFT JOIN `{self.table_id("ps_pricing")}` T USING (concept_id)) AS pricing_changes,
                        (SELECT COUNTIF(
                            (T.concept_id IS NULL AND ARRAY_LENGTH(S.subscription_brands) > 0)
                            OR (T.concept_id IS NOT NULL AND T.subscriptions_hash != S.subscriptions_hash)
                         )
                         FROM `{self.table_id("ps_subscriptions_staging")}` S
                         LEFT JOIN `{self.table_id("ps_subscriptions")}` T USING (concept_id)) AS subscriptions_changes,
                        (SELECT COUNTIF(T.concept_id IS NULL OR T.ratings_hash != S.ratings_hash)
                         FROM `{self.table_id("ps_ratings_staging")}` S
                         LEFT JOIN `{self.table_id("ps_ratings")}` T USING (concept_id)) AS ratings_changes
                    """
                ).result()
            )
        )

        # 1. Update ps_concepts sync flags before overwriting ps_games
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
                        G.concept_id IS NULL
                        OR TO_JSON_STRING(S.game_product_ids) != TO_JSON_STRING(G.game_product_ids)
                    ) AS game_products_changed
                FROM `{self.table_id("ps_games_staging")}` S
                LEFT JOIN `{self.table_id("ps_games")}` G
                  ON G.concept_id = S.concept_id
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

        # 2. Merge ps_games (static/slow-changing core metadata)
        game_core_cols = [f.name for f in _PS_GAMES_CORE_FIELDS]
        game_update_set = ",\n                ".join(
            [f"{c} = S.{c}" for c in game_core_cols if c != "concept_id"]
            + ["updated_at = S.enriched_at"]
        )
        game_insert_cols = ", ".join(game_core_cols + ["first_enriched_at", "updated_at"])
        game_insert_vals = ", ".join(
            [f"S.{c}" for c in game_core_cols] + ["S.enriched_at", "S.enriched_at"]
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("ps_games")}` T
            USING `{self.table_id("ps_games_staging")}` S
            ON T.concept_id = S.concept_id
            WHEN MATCHED THEN UPDATE SET
                {game_update_set}
            WHEN NOT MATCHED THEN INSERT ({game_insert_cols})
            VALUES ({game_insert_vals})
            """
        ).result()

        # 3. Merge ps_media (static visual URLs)
        media_cols = [f.name for f in PS_MEDIA_SCHEMA]
        media_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in media_cols if c != "concept_id"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("ps_media")}` T
            USING `{self.table_id("ps_media_staging")}` S
            ON T.concept_id = S.concept_id
            WHEN MATCHED THEN UPDATE SET
                {media_update_set}
            WHEN NOT MATCHED THEN INSERT ({", ".join(media_cols)})
            VALUES ({", ".join(f"S.{c}" for c in media_cols)})
            """
        ).result()

        # 4. Append changed rows to ps_pricing_history, then merge ps_pricing
        self.client.query(
            f"""
            INSERT INTO `{self.table_id("ps_pricing_history")}` (
                concept_id, snapshot_at, pricing_hash, default_sku_id, is_free,
                original_price_cents, final_price_cents, discount_pct,
                plus_final_price_cents, plus_discount_pct, promo_id,
                promo_start_at, promo_end_at, is_best_selling, is_trending
            )
            SELECT
                S.concept_id, S.updated_at, S.pricing_hash, S.default_sku_id, S.is_free,
                S.original_price_cents, S.final_price_cents, S.discount_pct,
                S.plus_final_price_cents, S.plus_discount_pct, S.promo_id,
                S.promo_start_at, S.promo_end_at, S.is_best_selling, S.is_trending
            FROM `{self.table_id("ps_pricing_staging")}` S
            LEFT JOIN `{self.table_id("ps_pricing")}` T
              ON T.concept_id = S.concept_id
            WHERE T.concept_id IS NULL OR T.pricing_hash != S.pricing_hash
            """
        ).result()

        pricing_cols = [f.name for f in PS_PRICING_SCHEMA]
        pricing_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in pricing_cols if c != "concept_id"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("ps_pricing")}` T
            USING `{self.table_id("ps_pricing_staging")}` S
            ON T.concept_id = S.concept_id
            WHEN MATCHED THEN UPDATE SET
                {pricing_update_set}
            WHEN NOT MATCHED THEN INSERT ({", ".join(pricing_cols)})
            VALUES ({", ".join(f"S.{c}" for c in pricing_cols)})
            """
        ).result()

        # 5. Append changed rows to ps_subscriptions_history, then merge ps_subscriptions
        self.client.query(
            f"""
            INSERT INTO `{self.table_id("ps_subscriptions_history")}` (
                concept_id, snapshot_at, subscriptions_hash,
                subscription_brands, subscription_collection_ids
            )
            SELECT
                S.concept_id, S.updated_at, S.subscriptions_hash,
                S.subscription_brands, S.subscription_collection_ids
            FROM `{self.table_id("ps_subscriptions_staging")}` S
            LEFT JOIN `{self.table_id("ps_subscriptions")}` T
              ON T.concept_id = S.concept_id
            WHERE (T.concept_id IS NULL AND ARRAY_LENGTH(S.subscription_brands) > 0)
               OR (T.concept_id IS NOT NULL AND T.subscriptions_hash != S.subscriptions_hash)
            """
        ).result()

        subs_cols = [f.name for f in PS_SUBSCRIPTIONS_SCHEMA]
        subs_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in subs_cols if c != "concept_id"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("ps_subscriptions")}` T
            USING `{self.table_id("ps_subscriptions_staging")}` S
            ON T.concept_id = S.concept_id
            WHEN MATCHED THEN UPDATE SET
                {subs_update_set}
            WHEN NOT MATCHED THEN INSERT ({", ".join(subs_cols)})
            VALUES ({", ".join(f"S.{c}" for c in subs_cols)})
            """
        ).result()

        # 6. Append changed rows to ps_ratings_history, then merge ps_ratings
        self.client.query(
            f"""
            INSERT INTO `{self.table_id("ps_ratings_history")}` (
                concept_id, snapshot_at, ratings_hash, star_rating_score,
                star_rating_total, star_5_count, star_4_count, star_3_count,
                star_2_count, star_1_count
            )
            SELECT
                S.concept_id, S.updated_at, S.ratings_hash, S.star_rating_score,
                S.star_rating_total, S.star_5_count, S.star_4_count, S.star_3_count,
                S.star_2_count, S.star_1_count
            FROM `{self.table_id("ps_ratings_staging")}` S
            LEFT JOIN `{self.table_id("ps_ratings")}` T
              ON T.concept_id = S.concept_id
            WHERE T.concept_id IS NULL OR T.ratings_hash != S.ratings_hash
            """
        ).result()

        ratings_cols = [f.name for f in PS_RATINGS_SCHEMA]
        ratings_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in ratings_cols if c != "concept_id"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("ps_ratings")}` T
            USING `{self.table_id("ps_ratings_staging")}` S
            ON T.concept_id = S.concept_id
            WHEN MATCHED THEN UPDATE SET
                {ratings_update_set}
            WHEN NOT MATCHED THEN INSERT ({", ".join(ratings_cols)})
            VALUES ({", ".join(f"S.{c}" for c in ratings_cols)})
            """
        ).result()

        return {
            "games_inserted": int(counts["games_inserted"]),
            "pricing_changes": int(counts["pricing_changes"]),
            "subscriptions_changes": int(counts["subscriptions_changes"]),
            "ratings_changes": int(counts["ratings_changes"]),
        }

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
            LEFT JOIN `{self.table_id("ps_games")}` G
              ON G.concept_id = C.concept_id
            WHERE C.needs_products_refresh = TRUE
               OR (
                    C.products_synced_at IS NULL
                    AND G.fetch_success = TRUE
                    AND (G.game_product_count > 1 OR G.addon_product_count > 0)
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
