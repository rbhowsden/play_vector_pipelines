from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from google.cloud import bigquery

from nintendo_scraper.config import Config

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

NINTENDO_PRODUCTS_SCHEMA = [
    bigquery.SchemaField("sku", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("nsuid", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("url_key", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("title", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("platform", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("first_source", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("sources", "STRING", mode="REPEATED"),
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("last_synced_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("needs_detail_refresh", "BOOL", mode="REQUIRED"),
]

NINTENDO_PRODUCTS_STAGING_SCHEMA = [
    bigquery.SchemaField("sku", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("nsuid", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("url_key", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("title", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("platform", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("source", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
]

_NINTENDO_GAMES_CATALOG_FIELDS = [
    bigquery.SchemaField("sku", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("nsuid", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("url_key", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("store_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("title", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("platform", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("platform_code", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("core_platforms", "STRING", mode="REPEATED"),
    bigquery.SchemaField("is_switch", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_switch2", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("release_date_display", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_coming_soon", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_preorder", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("availability", "STRING", mode="REPEATED"),
    bigquery.SchemaField("editions", "STRING", mode="REPEATED"),
    bigquery.SchemaField("is_digital", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_physical", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_dlc", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_only_dlc", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("has_dlc", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_bundle", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_upgrade", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("has_demo", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("demo_nsuid", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("dlc_type", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("developer_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("publisher_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("short_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("franchises", "STRING", mode="REPEATED"),
    bigquery.SchemaField("genres", "STRING", mode="REPEATED"),
    bigquery.SchemaField("features", "STRING", mode="REPEATED"),
    bigquery.SchemaField("ways_to_play", "STRING", mode="REPEATED"),
    bigquery.SchemaField("accessibility_tags", "STRING", mode="REPEATED"),
    bigquery.SchemaField("play_modes", "STRING", mode="REPEATED"),
    bigquery.SchemaField("player_count_label", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("nso_features", "STRING", mode="REPEATED"),
    bigquery.SchemaField("nso_save_data_cloud", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("nso_online_play", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("nso_voucher_eligible", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("content_rating", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("content_rating_code", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("content_descriptors", "STRING", mode="REPEATED"),
    bigquery.SchemaField("interactive_elements", "STRING", mode="REPEATED"),
    bigquery.SchemaField("stock_status", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_salable", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_exclusive", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("top_level_category", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("top_level_filters", "STRING", mode="REPEATED"),
    bigquery.SchemaField("collections", "STRING", mode="REPEATED"),
    bigquery.SchemaField("algolia_raw_json", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("catalog_updated_at", "TIMESTAMP", mode="NULLABLE"),
]

_NINTENDO_GAMES_DETAIL_FIELDS = [
    bigquery.SchemaField("detail_fetch_success", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("headline", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("long_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("long_description_html", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("application_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("title_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("product_code", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("edition_label", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("download_size_bytes", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("download_size_switch_bytes", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("download_size_switch2_bytes", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("supported_languages", "STRING", mode="REPEATED"),
    bigquery.SchemaField("supported_languages_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("max_system_players", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("max_local_players", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("max_online_players", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("is_virtual_game_card_lendable", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("switch2_compatibility_status", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("switch2_compatibility_caption", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("free_with_ex_nso", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("requires_subscription", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("voucher_nsuid", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("misc_network_descriptions", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("dlc_skus", "STRING", mode="REPEATED"),
    bigquery.SchemaField("base_software_skus", "STRING", mode="REPEATED"),
    bigquery.SchemaField("bundled_skus", "STRING", mode="REPEATED"),
    bigquery.SchemaField("variation_skus", "STRING", mode="REPEATED"),
    bigquery.SchemaField("detail_raw_json", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("detail_enriched_at", "TIMESTAMP", mode="NULLABLE"),
]

NINTENDO_GAMES_SCHEMA = [
    *_NINTENDO_GAMES_CATALOG_FIELDS,
    *_NINTENDO_GAMES_DETAIL_FIELDS,
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

NINTENDO_GAMES_CATALOG_STAGING_SCHEMA = list(_NINTENDO_GAMES_CATALOG_FIELDS)

NINTENDO_GAMES_DETAIL_STAGING_SCHEMA = [
    bigquery.SchemaField("sku", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("nsuid", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("developer_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("publisher_name", "STRING", mode="NULLABLE"),
    *_NINTENDO_GAMES_DETAIL_FIELDS,
]

NINTENDO_MEDIA_SCHEMA = [
    bigquery.SchemaField("sku", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("hero_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("square_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("screenshot_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_mp4_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_hls_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

_NINTENDO_PRICING_FIELDS = [
    bigquery.SchemaField("sku", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("nsuid", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("currency_code", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_purchasable", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_preorderable", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_discounted", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("sale_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("amount_off_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("price_range", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("promo_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("pricing_hash", "STRING", mode="REQUIRED"),
]

NINTENDO_PRICING_SCHEMA = [
    *_NINTENDO_PRICING_FIELDS,
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

NINTENDO_PRICING_HISTORY_SCHEMA = [
    bigquery.SchemaField("sku", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("pricing_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("nsuid", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("currency_code", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_purchasable", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_preorderable", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_discounted", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("sale_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("amount_off_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("price_range", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("promo_end_at", "TIMESTAMP", mode="NULLABLE"),
]

_NINTENDO_RANKINGS_FIELDS = [
    bigquery.SchemaField("sku", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("popularity_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("trending_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("not_bad_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("featured_product", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("rankings_hash", "STRING", mode="REQUIRED"),
]

NINTENDO_RANKINGS_SCHEMA = [
    *_NINTENDO_RANKINGS_FIELDS,
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

NINTENDO_RANKINGS_HISTORY_SCHEMA = [
    bigquery.SchemaField("sku", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("rankings_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("popularity_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("trending_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("not_bad_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("featured_product", "BOOL", mode="REQUIRED"),
]


def _utc_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


class BigQueryStore:
    def __init__(self, config: Config) -> None:
        self.config = config
        self.client = bigquery.Client(project=config.gcp_project)
        self.dataset_ref = config.bq_dataset_id

    def table_id(self, name: str) -> str:
        return f"{self.dataset_ref}.{name}"

    def ensure_tables(self) -> None:
        dataset = bigquery.Dataset(self.dataset_ref)
        dataset.location = self.config.bq_location
        self.client.create_dataset(dataset, exists_ok=True)

        day_snapshot = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="snapshot_at",
        )

        specs = [
            ("pipeline_runs", PIPELINE_RUNS_SCHEMA, None, None),
            ("nintendo_products", NINTENDO_PRODUCTS_SCHEMA, None, ["sku"]),
            ("nintendo_products_staging", NINTENDO_PRODUCTS_STAGING_SCHEMA, None, None),
            ("nintendo_games", NINTENDO_GAMES_SCHEMA, None, ["sku"]),
            ("nintendo_games_catalog_staging", NINTENDO_GAMES_CATALOG_STAGING_SCHEMA, None, None),
            ("nintendo_games_detail_staging", NINTENDO_GAMES_DETAIL_STAGING_SCHEMA, None, None),
            ("nintendo_media", NINTENDO_MEDIA_SCHEMA, None, ["sku"]),
            ("nintendo_media_staging", NINTENDO_MEDIA_SCHEMA, None, None),
            ("nintendo_pricing", NINTENDO_PRICING_SCHEMA, None, ["sku"]),
            ("nintendo_pricing_staging", NINTENDO_PRICING_SCHEMA, None, None),
            ("nintendo_pricing_history", NINTENDO_PRICING_HISTORY_SCHEMA, day_snapshot, ["sku"]),
            ("nintendo_rankings", NINTENDO_RANKINGS_SCHEMA, None, ["sku"]),
            ("nintendo_rankings_staging", NINTENDO_RANKINGS_SCHEMA, None, None),
            ("nintendo_rankings_history", NINTENDO_RANKINGS_HISTORY_SCHEMA, day_snapshot, ["sku"]),
        ]

        for name, schema, partitioning, clustering in specs:
            table = bigquery.Table(self.table_id(name), schema=schema)
            if partitioning is not None:
                table.time_partitioning = partitioning
            if clustering is not None:
                table.clustering_fields = clustering
            self.client.create_table(table, exists_ok=True)

        # Bridge view mapping Switch/Switch 2 Title IDs -> Store SKU & NSUID (mirrors xbox_title_product_map)
        view_sql = f"""
        CREATE OR REPLACE VIEW `{self.table_id("nintendo_title_sku_map")}` AS
        SELECT
            title_id,
            sku,
            nsuid,
            product_code,
            title,
            platform,
            updated_at
        FROM `{self.table_id("nintendo_games")}`,
        UNNEST(title_ids) AS title_id
        WHERE detail_fetch_success = TRUE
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

    def merge_catalog_slices(
        self,
        slices: list[dict[str, dict[str, Any]]],
        *,
        source: str,
    ) -> dict[str, int]:
        if not slices:
            return {
                "products_inserted": 0,
                "products_updated": 0,
                "pricing_changes": 0,
                "rankings_changes": 0,
            }

        products_deduped = list(
            {
                str(s["product"]["sku"]): {**s["product"], "source": source}
                for s in slices
            }.values()
        )
        games_deduped = list({str(s["game"]["sku"]): s["game"] for s in slices}.values())
        media_deduped = list({str(s["media"]["sku"]): s["media"] for s in slices}.values())
        pricing_deduped = list({str(s["pricing"]["sku"]): s["pricing"] for s in slices}.values())
        rankings_deduped = list({str(s["rankings"]["sku"]): s["rankings"] for s in slices}.values())

        self._load_staging("nintendo_products_staging", products_deduped, NINTENDO_PRODUCTS_STAGING_SCHEMA)
        self._load_staging("nintendo_games_catalog_staging", games_deduped, NINTENDO_GAMES_CATALOG_STAGING_SCHEMA)
        self._load_staging("nintendo_media_staging", media_deduped, NINTENDO_MEDIA_SCHEMA)
        self._load_staging("nintendo_pricing_staging", pricing_deduped, NINTENDO_PRICING_SCHEMA)
        self._load_staging("nintendo_rankings_staging", rankings_deduped, NINTENDO_RANKINGS_SCHEMA)

        counts = next(
            iter(
                self.client.query(
                    f"""
                    SELECT
                        (SELECT COUNTIF(T.sku IS NULL)
                         FROM `{self.table_id("nintendo_products_staging")}` S
                         LEFT JOIN `{self.table_id("nintendo_products")}` T USING (sku)) AS products_inserted,
                        (SELECT COUNTIF(T.sku IS NOT NULL)
                         FROM `{self.table_id("nintendo_products_staging")}` S
                         LEFT JOIN `{self.table_id("nintendo_products")}` T USING (sku)) AS products_updated,
                        (SELECT COUNTIF(T.sku IS NULL OR T.pricing_hash != S.pricing_hash)
                         FROM `{self.table_id("nintendo_pricing_staging")}` S
                         LEFT JOIN `{self.table_id("nintendo_pricing")}` T USING (sku)) AS pricing_changes,
                        (SELECT COUNTIF(T.sku IS NULL OR T.rankings_hash != S.rankings_hash)
                         FROM `{self.table_id("nintendo_rankings_staging")}` S
                         LEFT JOIN `{self.table_id("nintendo_rankings")}` T USING (sku)) AS rankings_changes
                    """
                ).result()
            )
        )

        # 1. Merge nintendo_products registry (marks new items or changed url_key as needs_detail_refresh = TRUE)
        self.client.query(
            f"""
            MERGE `{self.table_id("nintendo_products")}` T
            USING (
                SELECT
                    S.sku,
                    S.nsuid,
                    S.url_key,
                    S.title,
                    S.platform,
                    S.source,
                    S.synced_at,
                    ARRAY(
                        SELECT DISTINCT src
                        FROM UNNEST(ARRAY_CONCAT(COALESCE(EXISTING.sources, []), [S.source])) AS src
                    ) AS merged_sources
                FROM `{self.table_id("nintendo_products_staging")}` S
                LEFT JOIN `{self.table_id("nintendo_products")}` EXISTING
                  ON EXISTING.sku = S.sku
            ) S
            ON T.sku = S.sku
            WHEN MATCHED THEN UPDATE SET
                nsuid = COALESCE(S.nsuid, T.nsuid),
                url_key = COALESCE(S.url_key, T.url_key),
                title = COALESCE(S.title, T.title),
                platform = COALESCE(S.platform, T.platform),
                sources = S.merged_sources,
                last_synced_at = S.synced_at,
                needs_detail_refresh = IF(
                    S.url_key IS NOT NULL AND T.url_key IS NOT NULL AND S.url_key != T.url_key,
                    TRUE,
                    T.needs_detail_refresh
                )
            WHEN NOT MATCHED THEN INSERT (
                sku,
                nsuid,
                url_key,
                title,
                platform,
                first_source,
                sources,
                first_seen_at,
                last_synced_at,
                needs_detail_refresh
            ) VALUES (
                S.sku,
                S.nsuid,
                S.url_key,
                S.title,
                S.platform,
                S.source,
                [S.source],
                S.synced_at,
                S.synced_at,
                TRUE
            )
            """
        ).result()

        # 2. Merge Algolia catalog fields into nintendo_games (preserving existing detail columns)
        cat_cols = [f.name for f in _NINTENDO_GAMES_CATALOG_FIELDS]
        coalesce_preserve = {"nsuid", "developer_name", "publisher_name"}
        update_parts = []
        for col in cat_cols:
            if col == "sku":
                continue
            if col in coalesce_preserve:
                update_parts.append(f"{col} = COALESCE(S.{col}, T.{col})")
            else:
                update_parts.append(f"{col} = S.{col}")
        update_parts.append("updated_at = S.catalog_updated_at")

        insert_cols = cat_cols + ["first_seen_at", "updated_at"]
        insert_vals = [f"S.{c}" for c in cat_cols] + ["S.catalog_updated_at", "S.catalog_updated_at"]
        self.client.query(
            f"""
            MERGE `{self.table_id("nintendo_games")}` T
            USING `{self.table_id("nintendo_games_catalog_staging")}` S
            ON T.sku = S.sku
            WHEN MATCHED THEN UPDATE SET
                {",\n                ".join(update_parts)}
            WHEN NOT MATCHED THEN INSERT ({", ".join(insert_cols)})
            VALUES ({", ".join(insert_vals)})
            """
        ).result()

        # 3. Merge nintendo_media
        media_cols = [f.name for f in NINTENDO_MEDIA_SCHEMA]
        media_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in media_cols if c != "sku"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("nintendo_media")}` T
            USING `{self.table_id("nintendo_media_staging")}` S
            ON T.sku = S.sku
            WHEN MATCHED THEN UPDATE SET
                {media_update_set}
            WHEN NOT MATCHED THEN INSERT ({", ".join(media_cols)})
            VALUES ({", ".join(f"S.{c}" for c in media_cols)})
            """
        ).result()

        # 4. Append changed rows to nintendo_pricing_history, then merge nintendo_pricing
        self.client.query(
            f"""
            INSERT INTO `{self.table_id("nintendo_pricing_history")}` (
                sku, snapshot_at, pricing_hash, nsuid, currency_code,
                is_free, is_purchasable, is_preorderable, is_discounted,
                original_price_cents, final_price_cents, sale_price_cents,
                amount_off_cents, discount_pct, price_range,
                promo_start_at, promo_end_at
            )
            SELECT
                S.sku, S.updated_at, S.pricing_hash, S.nsuid, S.currency_code,
                S.is_free, S.is_purchasable, S.is_preorderable, S.is_discounted,
                S.original_price_cents, S.final_price_cents, S.sale_price_cents,
                S.amount_off_cents, S.discount_pct, S.price_range,
                S.promo_start_at, S.promo_end_at
            FROM `{self.table_id("nintendo_pricing_staging")}` S
            LEFT JOIN `{self.table_id("nintendo_pricing")}` T
              ON T.sku = S.sku
            WHERE T.sku IS NULL OR T.pricing_hash != S.pricing_hash
            """
        ).result()

        pricing_cols = [f.name for f in NINTENDO_PRICING_SCHEMA]
        pricing_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in pricing_cols if c != "sku"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("nintendo_pricing")}` T
            USING `{self.table_id("nintendo_pricing_staging")}` S
            ON T.sku = S.sku
            WHEN MATCHED THEN UPDATE SET
                {pricing_update_set}
            WHEN NOT MATCHED THEN INSERT ({", ".join(pricing_cols)})
            VALUES ({", ".join(f"S.{c}" for c in pricing_cols)})
            """
        ).result()

        # 5. Append changed rows to nintendo_rankings_history, then merge nintendo_rankings
        self.client.query(
            f"""
            INSERT INTO `{self.table_id("nintendo_rankings_history")}` (
                sku, snapshot_at, rankings_hash,
                popularity_rank, trending_rank, not_bad_score, featured_product
            )
            SELECT
                S.sku, S.updated_at, S.rankings_hash,
                S.popularity_rank, S.trending_rank, S.not_bad_score, S.featured_product
            FROM `{self.table_id("nintendo_rankings_staging")}` S
            LEFT JOIN `{self.table_id("nintendo_rankings")}` T
              ON T.sku = S.sku
            WHERE T.sku IS NULL OR T.rankings_hash != S.rankings_hash
            """
        ).result()

        rankings_cols = [f.name for f in NINTENDO_RANKINGS_SCHEMA]
        rankings_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in rankings_cols if c != "sku"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("nintendo_rankings")}` T
            USING `{self.table_id("nintendo_rankings_staging")}` S
            ON T.sku = S.sku
            WHEN MATCHED THEN UPDATE SET
                {rankings_update_set}
            WHEN NOT MATCHED THEN INSERT ({", ".join(rankings_cols)})
            VALUES ({", ".join(f"S.{c}" for c in rankings_cols)})
            """
        ).result()

        return {
            "products_inserted": int(counts["products_inserted"]),
            "products_updated": int(counts["products_updated"]),
            "pricing_changes": int(counts["pricing_changes"]),
            "rankings_changes": int(counts["rankings_changes"]),
        }

    def get_products_for_details(
        self,
        *,
        only_dirty: bool = True,
        refresh_stale_days: int | None = None,
        limit: int | None = None,
    ) -> list[tuple[str, str]]:
        """Returns list of (sku, url_key) targets to enrich via _next/data."""
        limit_clause = f"LIMIT {int(limit)}" if limit is not None else ""
        if only_dirty and refresh_stale_days is not None and refresh_stale_days > 0:
            sql = f"""
            SELECT P.sku, P.url_key
            FROM `{self.table_id("nintendo_products")}` P
            LEFT JOIN `{self.table_id("nintendo_games")}` G
              ON G.sku = P.sku
            WHERE P.url_key IS NOT NULL
              AND (
                P.needs_detail_refresh = TRUE
                OR G.detail_enriched_at IS NULL
                OR G.detail_enriched_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {int(refresh_stale_days)} DAY)
              )
            ORDER BY P.needs_detail_refresh DESC, G.detail_enriched_at ASC NULLS FIRST, P.sku ASC
            {limit_clause}
            """
        elif only_dirty:
            sql = f"""
            SELECT P.sku, P.url_key
            FROM `{self.table_id("nintendo_products")}` P
            LEFT JOIN `{self.table_id("nintendo_games")}` G
              ON G.sku = P.sku
            WHERE P.url_key IS NOT NULL
              AND (P.needs_detail_refresh = TRUE OR G.detail_enriched_at IS NULL)
            ORDER BY P.needs_detail_refresh DESC, P.first_seen_at DESC, P.sku ASC
            {limit_clause}
            """
        else:
            sql = f"""
            SELECT P.sku, P.url_key
            FROM `{self.table_id("nintendo_products")}` P
            LEFT JOIN `{self.table_id("nintendo_games")}` G
              ON G.sku = P.sku
            WHERE P.url_key IS NOT NULL
            ORDER BY P.needs_detail_refresh DESC, G.detail_enriched_at ASC NULLS FIRST, P.sku ASC
            {limit_clause}
            """
        return [
            (str(row["sku"]), str(row["url_key"]))
            for row in self.client.query(sql).result()
            if row["sku"] and row["url_key"]
        ]

    def merge_detail_rows(self, detail_rows: list[dict[str, Any]]) -> dict[str, int]:
        if not detail_rows:
            return {"details_updated": 0, "details_succeeded": 0, "details_missing": 0}

        deduped = list({str(r["sku"]): r for r in detail_rows}.values())
        self._load_staging(
            "nintendo_games_detail_staging",
            deduped,
            NINTENDO_GAMES_DETAIL_STAGING_SCHEMA,
        )

        # 1. Clear needs_detail_refresh on nintendo_products
        self.client.query(
            f"""
            MERGE `{self.table_id("nintendo_products")}` T
            USING `{self.table_id("nintendo_games_detail_staging")}` S
            ON T.sku = S.sku
            WHEN MATCHED THEN UPDATE SET
                nsuid = COALESCE(S.nsuid, T.nsuid),
                needs_detail_refresh = FALSE
            """
        ).result()

        # 2. Merge deep detail fields into nintendo_games
        detail_cols = [f.name for f in _NINTENDO_GAMES_DETAIL_FIELDS]
        update_parts = [
            "nsuid = COALESCE(S.nsuid, T.nsuid)",
            "developer_name = COALESCE(S.developer_name, T.developer_name)",
            "publisher_name = COALESCE(S.publisher_name, T.publisher_name)",
        ] + [f"{c} = S.{c}" for c in detail_cols] + ["updated_at = S.detail_enriched_at"]

        self.client.query(
            f"""
            MERGE `{self.table_id("nintendo_games")}` T
            USING `{self.table_id("nintendo_games_detail_staging")}` S
            ON T.sku = S.sku
            WHEN MATCHED THEN UPDATE SET
                {",\n                ".join(update_parts)}
            WHEN NOT MATCHED THEN INSERT (
                sku, nsuid, developer_name, publisher_name,
                is_switch, is_switch2, is_coming_soon, is_preorder,
                is_digital, is_physical, is_dlc, is_only_dlc, has_dlc,
                is_bundle, is_upgrade, has_demo,
                nso_save_data_cloud, nso_online_play, nso_voucher_eligible,
                is_salable, is_exclusive,
                {", ".join(detail_cols)},
                first_seen_at, updated_at
            )
            VALUES (
                S.sku, S.nsuid, S.developer_name, S.publisher_name,
                FALSE, FALSE, FALSE, FALSE,
                FALSE, FALSE, FALSE, FALSE, FALSE,
                FALSE, FALSE, FALSE,
                FALSE, FALSE, FALSE,
                FALSE, FALSE,
                {", ".join(f"S.{c}" for c in detail_cols)},
                S.detail_enriched_at, S.detail_enriched_at
            )
            """
        ).result()

        succeeded = sum(1 for r in deduped if r.get("detail_fetch_success"))
        missing = len(deduped) - succeeded
        return {
            "details_updated": len(deduped),
            "details_succeeded": succeeded,
            "details_missing": missing,
        }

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
            "items_fetched": int(items_fetched),
            "items_inserted": int(items_inserted),
            "items_updated": int(items_updated),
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
