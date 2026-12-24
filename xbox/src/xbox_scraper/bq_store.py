from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from google.cloud import bigquery

from xbox_scraper.config import Config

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

XBOX_PRODUCTS_SCHEMA = [
    bigquery.SchemaField("product_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("first_source", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("sources", "STRING", mode="REPEATED"),
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("last_synced_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("needs_detail_refresh", "BOOL", mode="REQUIRED"),
]

XBOX_PRODUCTS_STAGING_SCHEMA = [
    bigquery.SchemaField("product_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("source", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
]

_XBOX_GAMES_CORE_FIELDS = [
    bigquery.SchemaField("product_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("fetch_success", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("short_title", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("developer_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("publisher_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("short_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("long_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("is_coming_soon", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("product_type", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("product_kind", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("product_family", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("product_group_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("product_group_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_bundle", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_demo", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_preorder", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("has_addons", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_microsoft_product", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("xbox_one", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("xbox_series_xs", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("pc", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("xbox_play_anywhere", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("series_xs_optimized", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("xbox_one_x_enhanced", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("smart_delivery", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("supports_4k", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("supports_hdr", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("supports_60fps", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("supports_120fps", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("supports_ray_tracing", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("vr_supported", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("single_player", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("online_multiplayer", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("local_multiplayer", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("online_coop", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("local_coop", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("cross_platform_multiplayer", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("cross_platform_coop", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("max_offline_players", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("max_online_players", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("xbox_live_achievements", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("xbox_live_cloud_saves", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("xbox_live_gold_required", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("download_size_bytes", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("supported_languages", "STRING", mode="REPEATED"),
    bigquery.SchemaField("supported_languages_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("content_rating", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("minimum_user_age", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("content_descriptors", "STRING", mode="REPEATED"),
    bigquery.SchemaField("interactive_elements", "STRING", mode="REPEATED"),
    bigquery.SchemaField("primary_category", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("categories", "STRING", mode="REPEATED"),
    bigquery.SchemaField("subcategory", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("franchises", "STRING", mode="REPEATED"),
    bigquery.SchemaField("capabilities", "STRING", mode="REPEATED"),
    bigquery.SchemaField("xbox_title_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("default_xbox_title_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("legacy_xbox_product_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("package_family_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("bundled_product_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("bundle_product_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("addon_product_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("parent_product_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("revision_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("last_modified_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("raw_json", "STRING", mode="REQUIRED"),
]

XBOX_GAMES_SCHEMA = [
    *_XBOX_GAMES_CORE_FIELDS,
    bigquery.SchemaField("first_enriched_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

XBOX_GAMES_STAGING_SCHEMA = [
    *_XBOX_GAMES_CORE_FIELDS,
    bigquery.SchemaField("enriched_at", "TIMESTAMP", mode="REQUIRED"),
]

XBOX_MEDIA_SCHEMA = [
    bigquery.SchemaField("product_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("box_art_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("poster_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("branded_key_art_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("super_hero_art_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("titled_hero_art_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("promo_square_art_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("logo_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("screenshot_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_hls_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_dash_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

_XBOX_PRICING_FIELDS = [
    bigquery.SchemaField("product_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("preferred_sku_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("primary_sku_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("primary_availability_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("currency_code", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("member_final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("member_discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("member_discount_brands", "STRING", mode="REPEATED"),
    bigquery.SchemaField("promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("promo_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("pricing_hash", "STRING", mode="REQUIRED"),
]

XBOX_PRICING_SCHEMA = [
    *_XBOX_PRICING_FIELDS,
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

XBOX_PRICING_HISTORY_SCHEMA = [
    bigquery.SchemaField("product_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("pricing_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("preferred_sku_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("primary_sku_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("primary_availability_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("currency_code", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("member_final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("member_discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("member_discount_brands", "STRING", mode="REPEATED"),
    bigquery.SchemaField("promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("promo_end_at", "TIMESTAMP", mode="NULLABLE"),
]

_XBOX_SUBSCRIPTIONS_FIELDS = [
    bigquery.SchemaField("product_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("subscription_brands", "STRING", mode="REPEATED"),
    bigquery.SchemaField("subscription_pass_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("in_game_pass", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("in_ea_play", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("in_ubisoft_plus", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("subscriptions_hash", "STRING", mode="REQUIRED"),
]

XBOX_SUBSCRIPTIONS_SCHEMA = [
    *_XBOX_SUBSCRIPTIONS_FIELDS,
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

XBOX_SUBSCRIPTIONS_HISTORY_SCHEMA = [
    bigquery.SchemaField("product_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("subscriptions_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("subscription_brands", "STRING", mode="REPEATED"),
    bigquery.SchemaField("subscription_pass_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("in_game_pass", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("in_ea_play", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("in_ubisoft_plus", "BOOL", mode="REQUIRED"),
]

_XBOX_RATINGS_FIELDS = [
    bigquery.SchemaField("product_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("star_rating_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("star_rating_total", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("rating_30d_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("rating_30d_total", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("rating_7d_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("rating_7d_total", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("ratings_hash", "STRING", mode="REQUIRED"),
]

XBOX_RATINGS_SCHEMA = [
    *_XBOX_RATINGS_FIELDS,
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

XBOX_RATINGS_HISTORY_SCHEMA = [
    bigquery.SchemaField("product_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("ratings_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("star_rating_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("star_rating_total", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("rating_30d_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("rating_30d_total", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("rating_7d_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("rating_7d_total", "INT64", mode="NULLABLE"),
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
            ("xbox_products", XBOX_PRODUCTS_SCHEMA, None, ["product_id"]),
            ("xbox_products_staging", XBOX_PRODUCTS_STAGING_SCHEMA, None, None),
            ("xbox_games", XBOX_GAMES_SCHEMA, None, ["product_id"]),
            ("xbox_games_staging", XBOX_GAMES_STAGING_SCHEMA, None, None),
            ("xbox_media", XBOX_MEDIA_SCHEMA, None, ["product_id"]),
            ("xbox_media_staging", XBOX_MEDIA_SCHEMA, None, None),
            ("xbox_pricing", XBOX_PRICING_SCHEMA, None, ["product_id"]),
            ("xbox_pricing_staging", XBOX_PRICING_SCHEMA, None, None),
            ("xbox_pricing_history", XBOX_PRICING_HISTORY_SCHEMA, day_snapshot, ["product_id"]),
            ("xbox_subscriptions", XBOX_SUBSCRIPTIONS_SCHEMA, None, ["product_id"]),
            ("xbox_subscriptions_staging", XBOX_SUBSCRIPTIONS_SCHEMA, None, None),
            (
                "xbox_subscriptions_history",
                XBOX_SUBSCRIPTIONS_HISTORY_SCHEMA,
                day_snapshot,
                ["product_id"],
            ),
            ("xbox_ratings", XBOX_RATINGS_SCHEMA, None, ["product_id"]),
            ("xbox_ratings_staging", XBOX_RATINGS_SCHEMA, None, None),
            ("xbox_ratings_history", XBOX_RATINGS_HISTORY_SCHEMA, day_snapshot, ["product_id"]),
        ]

        for name, schema, partitioning, clustering in specs:
            table = bigquery.Table(self.table_id(name), schema=schema)
            if partitioning is not None:
                table.time_partitioning = partitioning
            if clustering is not None:
                table.clustering_fields = clustering
            self.client.create_table(table, exists_ok=True)

        # Bridge view mapping Xbox Live TitleIds -> Store ProductIds (mirrors ps_title_concept_map)
        view_sql = f"""
        CREATE OR REPLACE VIEW `{self.table_id("xbox_title_product_map")}` AS
        SELECT
            xbox_title_id,
            product_id,
            name,
            product_group_id,
            updated_at
        FROM `{self.table_id("xbox_games")}`,
        UNNEST(xbox_title_ids) AS xbox_title_id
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

    def merge_products(
        self,
        products: dict[str, str | None],
        *,
        source: str,
        synced_at: datetime,
    ) -> tuple[int, int]:
        if not products:
            return 0, 0
        synced_iso = _utc_iso(synced_at)
        rows = [
            {
                "product_id": str(pid).strip().upper(),
                "name": name,
                "source": source,
                "synced_at": synced_iso,
            }
            for pid, name in products.items()
            if str(pid).strip()
        ]
        self._load_staging("xbox_products_staging", rows, XBOX_PRODUCTS_STAGING_SCHEMA)

        counts_row = next(
            iter(
                self.client.query(
                    f"""
                    SELECT
                        COUNTIF(T.product_id IS NULL) AS inserted_count,
                        COUNTIF(T.product_id IS NOT NULL) AS updated_count
                    FROM `{self.table_id("xbox_products_staging")}` S
                    LEFT JOIN `{self.table_id("xbox_products")}` T
                      ON T.product_id = S.product_id
                    """
                ).result()
            )
        )
        inserted = int(counts_row["inserted_count"])
        updated = int(counts_row["updated_count"])

        self.client.query(
            f"""
            MERGE `{self.table_id("xbox_products")}` T
            USING (
                SELECT
                    S.product_id,
                    S.name,
                    S.source,
                    S.synced_at,
                    ARRAY(
                        SELECT DISTINCT src
                        FROM UNNEST(ARRAY_CONCAT(COALESCE(EXISTING.sources, []), [S.source])) AS src
                    ) AS merged_sources
                FROM `{self.table_id("xbox_products_staging")}` S
                LEFT JOIN `{self.table_id("xbox_products")}` EXISTING
                  ON EXISTING.product_id = S.product_id
            ) S
            ON T.product_id = S.product_id
            WHEN MATCHED THEN UPDATE SET
                name = COALESCE(S.name, T.name),
                sources = S.merged_sources,
                last_synced_at = S.synced_at
            WHEN NOT MATCHED THEN INSERT (
                product_id,
                name,
                first_source,
                sources,
                first_seen_at,
                last_synced_at,
                needs_detail_refresh
            ) VALUES (
                S.product_id,
                S.name,
                S.source,
                [S.source],
                S.synced_at,
                S.synced_at,
                TRUE
            )
            """
        ).result()
        return inserted, updated

    def get_product_ids_for_details(
        self,
        *,
        only_dirty: bool = False,
        refresh_stale_days: int | None = None,
        limit: int | None = None,
    ) -> list[str]:
        limit_clause = f"LIMIT {int(limit)}" if limit is not None else ""
        if only_dirty and refresh_stale_days is not None and refresh_stale_days > 0:
            sql = f"""
            SELECT P.product_id
            FROM `{self.table_id("xbox_products")}` P
            LEFT JOIN `{self.table_id("xbox_games")}` G
              ON G.product_id = P.product_id
            WHERE P.needs_detail_refresh = TRUE
               OR G.product_id IS NULL
               OR G.updated_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {int(refresh_stale_days)} DAY)
            ORDER BY P.needs_detail_refresh DESC, G.updated_at ASC NULLS FIRST, P.product_id ASC
            {limit_clause}
            """
        elif only_dirty:
            sql = f"""
            SELECT product_id
            FROM `{self.table_id("xbox_products")}`
            WHERE needs_detail_refresh = TRUE
            ORDER BY product_id ASC
            {limit_clause}
            """
        else:
            sql = f"""
            SELECT P.product_id
            FROM `{self.table_id("xbox_products")}` P
            LEFT JOIN `{self.table_id("xbox_games")}` G
              ON G.product_id = P.product_id
            ORDER BY P.needs_detail_refresh DESC, G.updated_at ASC NULLS FIRST, P.product_id ASC
            {limit_clause}
            """
        return [str(row["product_id"]) for row in self.client.query(sql).result()]

    def merge_product_slices(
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

        games_deduped = list({str(s["game"]["product_id"]): s["game"] for s in slices}.values())
        media_deduped = list({str(s["media"]["product_id"]): s["media"] for s in slices}.values())
        pricing_deduped = list({str(s["pricing"]["product_id"]): s["pricing"] for s in slices}.values())
        subs_deduped = list({str(s["subscriptions"]["product_id"]): s["subscriptions"] for s in slices}.values())
        ratings_deduped = list({str(s["ratings"]["product_id"]): s["ratings"] for s in slices}.values())

        self._load_staging("xbox_games_staging", games_deduped, XBOX_GAMES_STAGING_SCHEMA)
        self._load_staging("xbox_media_staging", media_deduped, XBOX_MEDIA_SCHEMA)
        self._load_staging("xbox_pricing_staging", pricing_deduped, XBOX_PRICING_SCHEMA)
        self._load_staging("xbox_subscriptions_staging", subs_deduped, XBOX_SUBSCRIPTIONS_SCHEMA)
        self._load_staging("xbox_ratings_staging", ratings_deduped, XBOX_RATINGS_SCHEMA)

        counts = next(
            iter(
                self.client.query(
                    f"""
                    SELECT
                        (SELECT COUNTIF(T.product_id IS NULL)
                         FROM `{self.table_id("xbox_games_staging")}` S
                         LEFT JOIN `{self.table_id("xbox_games")}` T USING (product_id)) AS games_inserted,
                        (SELECT COUNTIF(T.product_id IS NULL OR T.pricing_hash != S.pricing_hash)
                         FROM `{self.table_id("xbox_pricing_staging")}` S
                         LEFT JOIN `{self.table_id("xbox_pricing")}` T USING (product_id)) AS pricing_changes,
                        (SELECT COUNTIF(
                            (T.product_id IS NULL AND ARRAY_LENGTH(S.subscription_brands) > 0)
                            OR (T.product_id IS NOT NULL AND T.subscriptions_hash != S.subscriptions_hash)
                         )
                         FROM `{self.table_id("xbox_subscriptions_staging")}` S
                         LEFT JOIN `{self.table_id("xbox_subscriptions")}` T USING (product_id)) AS subscriptions_changes,
                        (SELECT COUNTIF(T.product_id IS NULL OR T.ratings_hash != S.ratings_hash)
                         FROM `{self.table_id("xbox_ratings_staging")}` S
                         LEFT JOIN `{self.table_id("xbox_ratings")}` T USING (product_id)) AS ratings_changes
                    """
                ).result()
            )
        )

        # 1. Clear needs_detail_refresh and backfill name on xbox_products
        self.client.query(
            f"""
            MERGE `{self.table_id("xbox_products")}` T
            USING `{self.table_id("xbox_games_staging")}` S
            ON T.product_id = S.product_id
            WHEN MATCHED THEN UPDATE SET
                name = COALESCE(S.name, T.name),
                needs_detail_refresh = FALSE
            """
        ).result()

        # 2. Merge xbox_games (static/slow-changing core metadata)
        game_core_cols = [f.name for f in _XBOX_GAMES_CORE_FIELDS]
        game_update_set = ",\n                ".join(
            [f"{c} = S.{c}" for c in game_core_cols if c != "product_id"]
            + ["updated_at = S.enriched_at"]
        )
        game_insert_cols = ", ".join(game_core_cols + ["first_enriched_at", "updated_at"])
        game_insert_vals = ", ".join(
            [f"S.{c}" for c in game_core_cols] + ["S.enriched_at", "S.enriched_at"]
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("xbox_games")}` T
            USING `{self.table_id("xbox_games_staging")}` S
            ON T.product_id = S.product_id
            WHEN MATCHED THEN UPDATE SET
                {game_update_set}
            WHEN NOT MATCHED THEN INSERT ({game_insert_cols})
            VALUES ({game_insert_vals})
            """
        ).result()

        # 3. Merge xbox_media (visual URLs)
        media_cols = [f.name for f in XBOX_MEDIA_SCHEMA]
        media_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in media_cols if c != "product_id"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("xbox_media")}` T
            USING `{self.table_id("xbox_media_staging")}` S
            ON T.product_id = S.product_id
            WHEN MATCHED THEN UPDATE SET
                {media_update_set}
            WHEN NOT MATCHED THEN INSERT ({", ".join(media_cols)})
            VALUES ({", ".join(f"S.{c}" for c in media_cols)})
            """
        ).result()

        # 4. Append changed rows to xbox_pricing_history, then merge xbox_pricing
        self.client.query(
            f"""
            INSERT INTO `{self.table_id("xbox_pricing_history")}` (
                product_id, snapshot_at, pricing_hash, preferred_sku_id,
                primary_sku_id, primary_availability_id, currency_code, is_free,
                original_price_cents, final_price_cents, discount_pct,
                member_final_price_cents, member_discount_pct, member_discount_brands,
                promo_start_at, promo_end_at
            )
            SELECT
                S.product_id, S.updated_at, S.pricing_hash, S.preferred_sku_id,
                S.primary_sku_id, S.primary_availability_id, S.currency_code, S.is_free,
                S.original_price_cents, S.final_price_cents, S.discount_pct,
                S.member_final_price_cents, S.member_discount_pct, S.member_discount_brands,
                S.promo_start_at, S.promo_end_at
            FROM `{self.table_id("xbox_pricing_staging")}` S
            LEFT JOIN `{self.table_id("xbox_pricing")}` T
              ON T.product_id = S.product_id
            WHERE T.product_id IS NULL OR T.pricing_hash != S.pricing_hash
            """
        ).result()

        pricing_cols = [f.name for f in XBOX_PRICING_SCHEMA]
        pricing_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in pricing_cols if c != "product_id"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("xbox_pricing")}` T
            USING `{self.table_id("xbox_pricing_staging")}` S
            ON T.product_id = S.product_id
            WHEN MATCHED THEN UPDATE SET
                {pricing_update_set}
            WHEN NOT MATCHED THEN INSERT ({", ".join(pricing_cols)})
            VALUES ({", ".join(f"S.{c}" for c in pricing_cols)})
            """
        ).result()

        # 5. Append changed rows to xbox_subscriptions_history, then merge xbox_subscriptions
        self.client.query(
            f"""
            INSERT INTO `{self.table_id("xbox_subscriptions_history")}` (
                product_id, snapshot_at, subscriptions_hash,
                subscription_brands, subscription_pass_ids,
                in_game_pass, in_ea_play, in_ubisoft_plus
            )
            SELECT
                S.product_id, S.updated_at, S.subscriptions_hash,
                S.subscription_brands, S.subscription_pass_ids,
                S.in_game_pass, S.in_ea_play, S.in_ubisoft_plus
            FROM `{self.table_id("xbox_subscriptions_staging")}` S
            LEFT JOIN `{self.table_id("xbox_subscriptions")}` T
              ON T.product_id = S.product_id
            WHERE (T.product_id IS NULL AND ARRAY_LENGTH(S.subscription_brands) > 0)
               OR (T.product_id IS NOT NULL AND T.subscriptions_hash != S.subscriptions_hash)
            """
        ).result()

        subs_cols = [f.name for f in XBOX_SUBSCRIPTIONS_SCHEMA]
        subs_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in subs_cols if c != "product_id"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("xbox_subscriptions")}` T
            USING `{self.table_id("xbox_subscriptions_staging")}` S
            ON T.product_id = S.product_id
            WHEN MATCHED THEN UPDATE SET
                {subs_update_set}
            WHEN NOT MATCHED THEN INSERT ({", ".join(subs_cols)})
            VALUES ({", ".join(f"S.{c}" for c in subs_cols)})
            """
        ).result()

        # 6. Append changed rows to xbox_ratings_history, then merge xbox_ratings
        self.client.query(
            f"""
            INSERT INTO `{self.table_id("xbox_ratings_history")}` (
                product_id, snapshot_at, ratings_hash,
                star_rating_score, star_rating_total,
                rating_30d_score, rating_30d_total,
                rating_7d_score, rating_7d_total
            )
            SELECT
                S.product_id, S.updated_at, S.ratings_hash,
                S.star_rating_score, S.star_rating_total,
                S.rating_30d_score, S.rating_30d_total,
                S.rating_7d_score, S.rating_7d_total
            FROM `{self.table_id("xbox_ratings_staging")}` S
            LEFT JOIN `{self.table_id("xbox_ratings")}` T
              ON T.product_id = S.product_id
            WHERE T.product_id IS NULL OR T.ratings_hash != S.ratings_hash
            """
        ).result()

        ratings_cols = [f.name for f in XBOX_RATINGS_SCHEMA]
        ratings_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in ratings_cols if c != "product_id"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("xbox_ratings")}` T
            USING `{self.table_id("xbox_ratings_staging")}` S
            ON T.product_id = S.product_id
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
