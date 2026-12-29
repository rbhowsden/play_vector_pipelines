from __future__ import annotations

import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from google.cloud import bigquery

from epic_scraper.config import Config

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

EPIC_TAGS_SCHEMA = [
    bigquery.SchemaField("tag_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("group_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("status", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

EPIC_OFFERS_SCHEMA = [
    bigquery.SchemaField("offer_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("namespace", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("title", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("offer_type", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("product_slug", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("url_slug", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("last_modified_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("first_source", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("sources", "STRING", mode="REPEATED"),
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("last_synced_at", "TIMESTAMP", mode="REQUIRED"),
]

EPIC_OFFERS_STAGING_SCHEMA = [
    bigquery.SchemaField("offer_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("namespace", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("title", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("offer_type", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("product_slug", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("url_slug", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("last_modified_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("source", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
]

_EPIC_GAMES_CORE_FIELDS = [
    bigquery.SchemaField("offer_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("namespace", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("title", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("offer_type", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("status", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("product_slug", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("url_slug", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("store_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("short_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("long_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("long_description_text", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("developer_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("publisher_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("seller_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("seller_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("pc_release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("effective_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("viewable_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("creation_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("last_modified_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("expiry_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("is_coming_soon", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_preorder", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_base_game", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_edition", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_dlc", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_bundle", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_demo", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_code_redemption_only", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("allow_purchase_for_partial_owned", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("refund_type", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_early_access", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_free_to_play", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_blockchain", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("in_ea_play", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_windows", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_macos", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_android", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_ios", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_single_player", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_multiplayer", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_coop", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_cross_platform", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("has_controller_support", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("has_achievements", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("has_cloud_saves", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_vr", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("categories", "STRING", mode="REPEATED"),
    bigquery.SchemaField("tag_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("tag_names", "STRING", mode="REPEATED"),
    bigquery.SchemaField("genres", "STRING", mode="REPEATED"),
    bigquery.SchemaField("features", "STRING", mode="REPEATED"),
    bigquery.SchemaField("epic_features", "STRING", mode="REPEATED"),
    bigquery.SchemaField("platforms", "STRING", mode="REPEATED"),
    bigquery.SchemaField("events", "STRING", mode="REPEATED"),
    bigquery.SchemaField("subscriptions", "STRING", mode="REPEATED"),
    bigquery.SchemaField("usersay_tags", "STRING", mode="REPEATED"),
    bigquery.SchemaField("content_rating", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("minimum_user_age", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("content_descriptors", "STRING", mode="REPEATED"),
    bigquery.SchemaField("interactive_elements", "STRING", mode="REPEATED"),
    bigquery.SchemaField("age_ratings_json", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("countries_blacklist", "STRING", mode="REPEATED"),
    bigquery.SchemaField("catalog_item_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("linked_offer_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("dependent_offer_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("raw_json", "STRING", mode="REQUIRED"),
]

EPIC_GAMES_SCHEMA = [
    *_EPIC_GAMES_CORE_FIELDS,
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

EPIC_GAMES_STAGING_SCHEMA = [
    *_EPIC_GAMES_CORE_FIELDS,
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

EPIC_MEDIA_SCHEMA = [
    bigquery.SchemaField("offer_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("namespace", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("tall_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("wide_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("thumbnail_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("logo_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("screenshot_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("video_ids", "STRING", mode="REPEATED"),
    bigquery.SchemaField("video_cover_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

_EPIC_PRICING_FIELDS = [
    bigquery.SchemaField("offer_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("namespace", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("currency_code", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_discounted", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("voucher_discount_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("promo_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("upcoming_promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("upcoming_promo_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("is_free_giveaway_active", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("free_giveaway_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("free_giveaway_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("upcoming_free_giveaway_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("upcoming_free_giveaway_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("pricing_hash", "STRING", mode="REQUIRED"),
]

EPIC_PRICING_SCHEMA = [
    *_EPIC_PRICING_FIELDS,
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

EPIC_PRICING_HISTORY_SCHEMA = [
    bigquery.SchemaField("offer_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("namespace", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("pricing_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("currency_code", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_discounted", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("voucher_discount_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("promo_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("upcoming_promo_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("upcoming_promo_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("is_free_giveaway_active", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("free_giveaway_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("free_giveaway_end_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("upcoming_free_giveaway_start_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("upcoming_free_giveaway_end_at", "TIMESTAMP", mode="NULLABLE"),
]

_EPIC_RANKINGS_FIELDS = [
    bigquery.SchemaField("offer_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("namespace", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("top_sellers_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("most_played_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("top_wishlisted_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("top_player_rated_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("top_new_releases_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("top_free_to_play_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("most_popular_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("trending_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("top_addons_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("top_demos_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("is_featured_discount", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_epic_first_run", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_recently_updated", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_free_giveaway_active", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("storefront_collections", "STRING", mode="REPEATED"),
    bigquery.SchemaField("rankings_hash", "STRING", mode="REQUIRED"),
]

EPIC_RANKINGS_SCHEMA = [
    *_EPIC_RANKINGS_FIELDS,
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

EPIC_RANKINGS_HISTORY_SCHEMA = [
    bigquery.SchemaField("offer_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("namespace", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("rankings_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("top_sellers_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("most_played_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("top_wishlisted_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("top_player_rated_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("top_new_releases_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("top_free_to_play_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("most_popular_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("trending_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("top_addons_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("top_demos_rank", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("is_featured_discount", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_epic_first_run", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_recently_updated", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_free_giveaway_active", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("storefront_collections", "STRING", mode="REPEATED"),
]

_EPIC_SANDBOX_ENRICHMENT_FIELDS = [
    bigquery.SchemaField("namespace", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("fetch_success", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("eos_product_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("supported_audio_languages", "STRING", mode="REPEATED"),
    bigquery.SchemaField("supported_text_languages", "STRING", mode="REPEATED"),
    bigquery.SchemaField("supported_languages_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("has_open_critic", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("homepage_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("social_links_json", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("windows_requirements_json", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("macos_requirements_json", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("total_achievements", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("total_xp", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("base_achievements", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("base_xp", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("dlc_achievements", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("dlc_xp", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("achievement_sets_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("raw_json", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("enriched_at", "TIMESTAMP", mode="NULLABLE"),
]

EPIC_SANDBOXES_SCHEMA = [
    *_EPIC_SANDBOX_ENRICHMENT_FIELDS,
    bigquery.SchemaField("needs_enrichment", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

EPIC_SANDBOXES_STAGING_SCHEMA = list(_EPIC_SANDBOX_ENRICHMENT_FIELDS)

_EPIC_RATINGS_FIELDS = [
    bigquery.SchemaField("namespace", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("average_rating", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("poll_total_votes", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("poll_max_votes", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("poll_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("top_poll_tags", "STRING", mode="REPEATED"),
    bigquery.SchemaField("poll_results_json", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("ratings_hash", "STRING", mode="REQUIRED"),
]

EPIC_RATINGS_SCHEMA = [
    *_EPIC_RATINGS_FIELDS,
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

EPIC_RATINGS_HISTORY_SCHEMA = [
    bigquery.SchemaField("namespace", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("ratings_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("average_rating", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("poll_total_votes", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("poll_max_votes", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("poll_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("top_poll_tags", "STRING", mode="REPEATED"),
    bigquery.SchemaField("poll_results_json", "STRING", mode="NULLABLE"),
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
            ("epic_tags", EPIC_TAGS_SCHEMA, None, None),
            ("epic_offers", EPIC_OFFERS_SCHEMA, None, ["offer_id", "namespace"]),
            ("epic_offers_staging", EPIC_OFFERS_STAGING_SCHEMA, None, None),
            ("epic_games", EPIC_GAMES_SCHEMA, None, ["offer_id", "namespace"]),
            ("epic_games_staging", EPIC_GAMES_STAGING_SCHEMA, None, None),
            ("epic_media", EPIC_MEDIA_SCHEMA, None, ["offer_id"]),
            ("epic_media_staging", EPIC_MEDIA_SCHEMA, None, None),
            ("epic_pricing", EPIC_PRICING_SCHEMA, None, ["offer_id"]),
            ("epic_pricing_staging", EPIC_PRICING_SCHEMA, None, None),
            ("epic_pricing_history", EPIC_PRICING_HISTORY_SCHEMA, day_snapshot, ["offer_id"]),
            ("epic_rankings", EPIC_RANKINGS_SCHEMA, None, ["offer_id"]),
            ("epic_rankings_staging", EPIC_RANKINGS_SCHEMA, None, None),
            ("epic_rankings_history", EPIC_RANKINGS_HISTORY_SCHEMA, day_snapshot, ["offer_id"]),
            ("epic_sandboxes", EPIC_SANDBOXES_SCHEMA, None, ["namespace"]),
            ("epic_sandboxes_staging", EPIC_SANDBOXES_STAGING_SCHEMA, None, None),
            ("epic_ratings", EPIC_RATINGS_SCHEMA, None, ["namespace"]),
            ("epic_ratings_staging", EPIC_RATINGS_SCHEMA, None, None),
            ("epic_ratings_history", EPIC_RATINGS_HISTORY_SCHEMA, day_snapshot, ["namespace"]),
        ]

        for name, schema, partitioning, clustering in specs:
            table = bigquery.Table(self.table_id(name), schema=schema)
            if partitioning is not None:
                table.time_partitioning = partitioning
            if clustering is not None:
                table.clustering_fields = clustering
            self.client.create_table(table, exists_ok=True)

        # Bridge view mapping sandbox/namespace + EOS product_id + catalog_item_id -> offer_id
        view_sql = f"""
        CREATE OR REPLACE VIEW `{self.table_id("epic_sandbox_offer_map")}` AS
        SELECT
            G.namespace,
            S.eos_product_id,
            catalog_item_id,
            G.offer_id,
            G.title,
            G.offer_type,
            G.product_slug,
            G.updated_at
        FROM `{self.table_id("epic_games")}` G
        LEFT JOIN `{self.table_id("epic_sandboxes")}` S
          ON S.namespace = G.namespace
        LEFT JOIN UNNEST(G.catalog_item_ids) AS catalog_item_id
        """
        self.client.query(view_sql).result()

    def _load_staging(
        self,
        table_name: str,
        rows: list[dict[str, Any]],
        schema: list[bigquery.SchemaField],
    ) -> None:
        job_config = bigquery.LoadJobConfig(
            schema=schema,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        self.client.load_table_from_json(
            rows,
            self.table_id(table_name),
            job_config=job_config,
        ).result()

    def replace_tags(self, tag_rows: list[dict[str, Any]]) -> int:
        if not tag_rows:
            return 0
        deduped = list({str(r["tag_id"]): r for r in tag_rows}.values())
        self._load_staging("epic_tags", deduped, EPIC_TAGS_SCHEMA)
        return len(deduped)

    def merge_catalog_slices(
        self,
        slices: list[dict[str, dict[str, Any]]],
        *,
        source: str,
    ) -> dict[str, int]:
        if not slices:
            return {
                "offers_inserted": 0,
                "offers_updated": 0,
                "pricing_changes": 0,
                "rankings_changes": 0,
                "sandboxes_discovered": 0,
            }

        offers_deduped = list(
            {
                str(s["offer"]["offer_id"]): {**s["offer"], "source": source}
                for s in slices
            }.values()
        )
        games_deduped = list({str(s["game"]["offer_id"]): s["game"] for s in slices}.values())
        media_deduped = list({str(s["media"]["offer_id"]): s["media"] for s in slices}.values())
        pricing_deduped = list({str(s["pricing"]["offer_id"]): s["pricing"] for s in slices}.values())
        rankings_deduped = list({str(s["rankings"]["offer_id"]): s["rankings"] for s in slices}.values())

        self._load_staging("epic_offers_staging", offers_deduped, EPIC_OFFERS_STAGING_SCHEMA)
        self._load_staging("epic_games_staging", games_deduped, EPIC_GAMES_STAGING_SCHEMA)
        self._load_staging("epic_media_staging", media_deduped, EPIC_MEDIA_SCHEMA)
        self._load_staging("epic_pricing_staging", pricing_deduped, EPIC_PRICING_SCHEMA)
        self._load_staging("epic_rankings_staging", rankings_deduped, EPIC_RANKINGS_SCHEMA)

        counts = next(
            iter(
                self.client.query(
                    f"""
                    SELECT
                        (SELECT COUNTIF(T.offer_id IS NULL)
                         FROM `{self.table_id("epic_offers_staging")}` S
                         LEFT JOIN `{self.table_id("epic_offers")}` T USING (offer_id)) AS offers_inserted,
                        (SELECT COUNTIF(T.offer_id IS NOT NULL)
                         FROM `{self.table_id("epic_offers_staging")}` S
                         LEFT JOIN `{self.table_id("epic_offers")}` T USING (offer_id)) AS offers_updated,
                        (SELECT COUNTIF(T.offer_id IS NULL OR T.pricing_hash != S.pricing_hash)
                         FROM `{self.table_id("epic_pricing_staging")}` S
                         LEFT JOIN `{self.table_id("epic_pricing")}` T USING (offer_id)) AS pricing_changes,
                        (SELECT COUNTIF(
                            (T.offer_id IS NULL AND (
                                ARRAY_LENGTH(S.storefront_collections) > 0
                                OR S.is_free_giveaway_active = TRUE
                                OR S.top_sellers_rank IS NOT NULL
                                OR S.most_played_rank IS NOT NULL
                                OR S.top_wishlisted_rank IS NOT NULL
                                OR S.top_player_rated_rank IS NOT NULL
                                OR S.trending_rank IS NOT NULL
                            ))
                            OR (T.offer_id IS NOT NULL AND T.rankings_hash != S.rankings_hash)
                         )
                         FROM `{self.table_id("epic_rankings_staging")}` S
                         LEFT JOIN `{self.table_id("epic_rankings")}` T USING (offer_id)) AS rankings_changes,
                        (SELECT COUNTIF(T.namespace IS NULL)
                         FROM (SELECT DISTINCT namespace FROM `{self.table_id("epic_offers_staging")}` WHERE namespace != '') S
                         LEFT JOIN `{self.table_id("epic_sandboxes")}` T USING (namespace)) AS sandboxes_discovered
                    """
                ).result()
            )
        )

        # 1. Seed new sandboxes & flag sandboxes whose offers had last_modified_date advance
        self.client.query(
            f"""
            MERGE `{self.table_id("epic_sandboxes")}` T
            USING (
                SELECT
                    S.namespace,
                    MAX(S.synced_at) AS synced_at,
                    LOGICAL_OR(
                        E.offer_id IS NULL
                        OR (S.last_modified_date IS NOT NULL
                            AND (E.last_modified_date IS NULL OR S.last_modified_date > E.last_modified_date))
                    ) AS has_offer_update
                FROM `{self.table_id("epic_offers_staging")}` S
                LEFT JOIN `{self.table_id("epic_offers")}` E
                  ON E.offer_id = S.offer_id
                WHERE S.namespace != ''
                GROUP BY S.namespace
            ) S
            ON T.namespace = S.namespace
            WHEN MATCHED AND S.has_offer_update THEN UPDATE SET
                needs_enrichment = TRUE,
                updated_at = S.synced_at
            WHEN NOT MATCHED THEN INSERT (
                namespace,
                supported_audio_languages,
                supported_text_languages,
                needs_enrichment,
                first_seen_at,
                updated_at
            ) VALUES (
                S.namespace,
                [],
                [],
                TRUE,
                S.synced_at,
                S.synced_at
            )
            """
        ).result()

        # 2. Merge epic_offers
        self.client.query(
            f"""
            MERGE `{self.table_id("epic_offers")}` T
            USING (
                SELECT
                    S.offer_id,
                    S.namespace,
                    S.title,
                    S.offer_type,
                    S.product_slug,
                    S.url_slug,
                    S.last_modified_date,
                    S.source,
                    S.synced_at,
                    ARRAY(
                        SELECT DISTINCT src
                        FROM UNNEST(ARRAY_CONCAT(COALESCE(EXISTING.sources, []), [S.source])) AS src
                    ) AS merged_sources
                FROM `{self.table_id("epic_offers_staging")}` S
                LEFT JOIN `{self.table_id("epic_offers")}` EXISTING
                  ON EXISTING.offer_id = S.offer_id
            ) S
            ON T.offer_id = S.offer_id
            WHEN MATCHED THEN UPDATE SET
                namespace = S.namespace,
                title = COALESCE(S.title, T.title),
                offer_type = COALESCE(S.offer_type, T.offer_type),
                product_slug = COALESCE(S.product_slug, T.product_slug),
                url_slug = COALESCE(S.url_slug, T.url_slug),
                last_modified_date = COALESCE(S.last_modified_date, T.last_modified_date),
                sources = S.merged_sources,
                last_synced_at = S.synced_at
            WHEN NOT MATCHED THEN INSERT (
                offer_id,
                namespace,
                title,
                offer_type,
                product_slug,
                url_slug,
                last_modified_date,
                first_source,
                sources,
                first_seen_at,
                last_synced_at
            ) VALUES (
                S.offer_id,
                S.namespace,
                S.title,
                S.offer_type,
                S.product_slug,
                S.url_slug,
                S.last_modified_date,
                S.source,
                [S.source],
                S.synced_at,
                S.synced_at
            )
            """
        ).result()

        # 3. Merge epic_games
        game_core_cols = [f.name for f in _EPIC_GAMES_CORE_FIELDS]
        game_update_set = ",\n                ".join(
            [f"{c} = S.{c}" for c in game_core_cols if c != "offer_id"]
            + ["updated_at = S.updated_at"]
        )
        game_insert_cols = ", ".join(game_core_cols + ["first_seen_at", "updated_at"])
        game_insert_vals = ", ".join(
            [f"S.{c}" for c in game_core_cols] + ["S.updated_at", "S.updated_at"]
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("epic_games")}` T
            USING `{self.table_id("epic_games_staging")}` S
            ON T.offer_id = S.offer_id
            WHEN MATCHED THEN UPDATE SET
                {game_update_set}
            WHEN NOT MATCHED THEN INSERT ({game_insert_cols})
            VALUES ({game_insert_vals})
            """
        ).result()

        # 4. Merge epic_media
        media_cols = [f.name for f in EPIC_MEDIA_SCHEMA]
        media_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in media_cols if c != "offer_id"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("epic_media")}` T
            USING `{self.table_id("epic_media_staging")}` S
            ON T.offer_id = S.offer_id
            WHEN MATCHED THEN UPDATE SET
                {media_update_set}
            WHEN NOT MATCHED THEN INSERT ({", ".join(media_cols)})
            VALUES ({", ".join(f"S.{c}" for c in media_cols)})
            """
        ).result()

        # 5. Append changed pricing rows to epic_pricing_history, then merge epic_pricing
        self.client.query(
            f"""
            INSERT INTO `{self.table_id("epic_pricing_history")}` (
                offer_id, namespace, snapshot_at, pricing_hash, currency_code,
                is_free, is_discounted, original_price_cents, final_price_cents,
                discount_cents, discount_pct, voucher_discount_cents,
                promo_start_at, promo_end_at, upcoming_promo_start_at, upcoming_promo_end_at,
                is_free_giveaway_active, free_giveaway_start_at, free_giveaway_end_at,
                upcoming_free_giveaway_start_at, upcoming_free_giveaway_end_at
            )
            SELECT
                S.offer_id, S.namespace, S.updated_at, S.pricing_hash, S.currency_code,
                S.is_free, S.is_discounted, S.original_price_cents, S.final_price_cents,
                S.discount_cents, S.discount_pct, S.voucher_discount_cents,
                S.promo_start_at, S.promo_end_at, S.upcoming_promo_start_at, S.upcoming_promo_end_at,
                S.is_free_giveaway_active, S.free_giveaway_start_at, S.free_giveaway_end_at,
                S.upcoming_free_giveaway_start_at, S.upcoming_free_giveaway_end_at
            FROM `{self.table_id("epic_pricing_staging")}` S
            LEFT JOIN `{self.table_id("epic_pricing")}` T
              ON T.offer_id = S.offer_id
            WHERE T.offer_id IS NULL OR T.pricing_hash != S.pricing_hash
            """
        ).result()

        pricing_cols = [f.name for f in EPIC_PRICING_SCHEMA]
        pricing_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in pricing_cols if c != "offer_id"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("epic_pricing")}` T
            USING `{self.table_id("epic_pricing_staging")}` S
            ON T.offer_id = S.offer_id
            WHEN MATCHED THEN UPDATE SET
                {pricing_update_set}
            WHEN NOT MATCHED THEN INSERT ({", ".join(pricing_cols)})
            VALUES ({", ".join(f"S.{c}" for c in pricing_cols)})
            """
        ).result()

        # 6. Append ranked/changed rows to epic_rankings_history, then merge epic_rankings
        self.client.query(
            f"""
            INSERT INTO `{self.table_id("epic_rankings_history")}` (
                offer_id, namespace, snapshot_at, rankings_hash,
                top_sellers_rank, most_played_rank, top_wishlisted_rank,
                top_player_rated_rank, top_new_releases_rank, top_free_to_play_rank,
                most_popular_rank, trending_rank, top_addons_rank, top_demos_rank,
                is_featured_discount, is_epic_first_run, is_recently_updated,
                is_free_giveaway_active, storefront_collections
            )
            SELECT
                S.offer_id, S.namespace, S.updated_at, S.rankings_hash,
                S.top_sellers_rank, S.most_played_rank, S.top_wishlisted_rank,
                S.top_player_rated_rank, S.top_new_releases_rank, S.top_free_to_play_rank,
                S.most_popular_rank, S.trending_rank, S.top_addons_rank, S.top_demos_rank,
                S.is_featured_discount, S.is_epic_first_run, S.is_recently_updated,
                S.is_free_giveaway_active, S.storefront_collections
            FROM `{self.table_id("epic_rankings_staging")}` S
            LEFT JOIN `{self.table_id("epic_rankings")}` T
              ON T.offer_id = S.offer_id
            WHERE (T.offer_id IS NULL AND (
                      ARRAY_LENGTH(S.storefront_collections) > 0
                      OR S.is_free_giveaway_active = TRUE
                      OR S.top_sellers_rank IS NOT NULL
                      OR S.most_played_rank IS NOT NULL
                      OR S.top_wishlisted_rank IS NOT NULL
                      OR S.top_player_rated_rank IS NOT NULL
                      OR S.trending_rank IS NOT NULL
                  ))
               OR (T.offer_id IS NOT NULL AND T.rankings_hash != S.rankings_hash)
            """
        ).result()

        rankings_cols = [f.name for f in EPIC_RANKINGS_SCHEMA]
        rankings_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in rankings_cols if c != "offer_id"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("epic_rankings")}` T
            USING `{self.table_id("epic_rankings_staging")}` S
            ON T.offer_id = S.offer_id
            WHEN MATCHED THEN UPDATE SET
                {rankings_update_set}
            WHEN NOT MATCHED THEN INSERT ({", ".join(rankings_cols)})
            VALUES ({", ".join(f"S.{c}" for c in rankings_cols)})
            """
        ).result()

        return {
            "offers_inserted": int(counts["offers_inserted"]),
            "offers_updated": int(counts["offers_updated"]),
            "pricing_changes": int(counts["pricing_changes"]),
            "rankings_changes": int(counts["rankings_changes"]),
            "sandboxes_discovered": int(counts["sandboxes_discovered"]),
        }

    def get_sandboxes_for_enrichment(
        self,
        *,
        only_dirty: bool = True,
        refresh_stale_days: int | None = None,
        limit: int | None = None,
    ) -> list[str]:
        limit_clause = f"LIMIT {int(limit)}" if limit is not None else ""
        if only_dirty and refresh_stale_days is not None and refresh_stale_days > 0:
            sql = f"""
            SELECT namespace
            FROM `{self.table_id("epic_sandboxes")}`
            WHERE needs_enrichment = TRUE
               OR enriched_at IS NULL
               OR enriched_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {int(refresh_stale_days)} DAY)
            ORDER BY needs_enrichment DESC, enriched_at ASC NULLS FIRST, namespace ASC
            {limit_clause}
            """
        elif only_dirty:
            sql = f"""
            SELECT namespace
            FROM `{self.table_id("epic_sandboxes")}`
            WHERE needs_enrichment = TRUE OR enriched_at IS NULL
            ORDER BY enriched_at ASC NULLS FIRST, namespace ASC
            {limit_clause}
            """
        else:
            sql = f"""
            SELECT namespace
            FROM `{self.table_id("epic_sandboxes")}`
            ORDER BY needs_enrichment DESC, enriched_at ASC NULLS FIRST, namespace ASC
            {limit_clause}
            """
        return [str(row["namespace"]) for row in self.client.query(sql).result()]

    def merge_sandbox_slices(
        self,
        slices: list[dict[str, dict[str, Any]]],
    ) -> dict[str, int]:
        if not slices:
            return {
                "sandboxes_succeeded": 0,
                "sandboxes_empty": 0,
                "ratings_changes": 0,
            }

        sb_deduped = list({str(s["sandbox"]["namespace"]): s["sandbox"] for s in slices}.values())
        rt_deduped = list({str(s["ratings"]["namespace"]): s["ratings"] for s in slices}.values())

        self._load_staging("epic_sandboxes_staging", sb_deduped, EPIC_SANDBOXES_STAGING_SCHEMA)
        self._load_staging("epic_ratings_staging", rt_deduped, EPIC_RATINGS_SCHEMA)

        counts = next(
            iter(
                self.client.query(
                    f"""
                    SELECT
                        (SELECT COUNTIF(fetch_success = TRUE) FROM `{self.table_id("epic_sandboxes_staging")}`) AS sandboxes_succeeded,
                        (SELECT COUNTIF(fetch_success IS NULL OR fetch_success = FALSE) FROM `{self.table_id("epic_sandboxes_staging")}`) AS sandboxes_empty,
                        (SELECT COUNTIF(
                            (T.namespace IS NULL AND (S.average_rating IS NOT NULL OR S.poll_count > 0))
                            OR (T.namespace IS NOT NULL AND T.ratings_hash != S.ratings_hash)
                         )
                         FROM `{self.table_id("epic_ratings_staging")}` S
                         LEFT JOIN `{self.table_id("epic_ratings")}` T USING (namespace)) AS ratings_changes
                    """
                ).result()
            )
        )

        # 1. Merge epic_sandboxes and clear needs_enrichment
        sb_cols = [f.name for f in _EPIC_SANDBOX_ENRICHMENT_FIELDS]
        sb_update_set = ",\n                ".join(
            [f"{c} = S.{c}" for c in sb_cols if c != "namespace"]
            + ["needs_enrichment = FALSE", "updated_at = S.enriched_at"]
        )
        sb_insert_cols = ", ".join(sb_cols + ["needs_enrichment", "first_seen_at", "updated_at"])
        sb_insert_vals = ", ".join(
            [f"S.{c}" for c in sb_cols] + ["FALSE", "S.enriched_at", "S.enriched_at"]
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("epic_sandboxes")}` T
            USING `{self.table_id("epic_sandboxes_staging")}` S
            ON T.namespace = S.namespace
            WHEN MATCHED THEN UPDATE SET
                {sb_update_set}
            WHEN NOT MATCHED THEN INSERT ({sb_insert_cols})
            VALUES ({sb_insert_vals})
            """
        ).result()

        # 2. Append changed ratings to epic_ratings_history, then merge epic_ratings
        self.client.query(
            f"""
            INSERT INTO `{self.table_id("epic_ratings_history")}` (
                namespace, snapshot_at, ratings_hash,
                average_rating, poll_total_votes, poll_max_votes,
                poll_count, top_poll_tags, poll_results_json
            )
            SELECT
                S.namespace, S.updated_at, S.ratings_hash,
                S.average_rating, S.poll_total_votes, S.poll_max_votes,
                S.poll_count, S.top_poll_tags, S.poll_results_json
            FROM `{self.table_id("epic_ratings_staging")}` S
            LEFT JOIN `{self.table_id("epic_ratings")}` T
              ON T.namespace = S.namespace
            WHERE (T.namespace IS NULL AND (S.average_rating IS NOT NULL OR S.poll_count > 0))
               OR (T.namespace IS NOT NULL AND T.ratings_hash != S.ratings_hash)
            """
        ).result()

        ratings_cols = [f.name for f in EPIC_RATINGS_SCHEMA]
        ratings_update_set = ",\n                ".join(
            f"{c} = S.{c}" for c in ratings_cols if c != "namespace"
        )
        self.client.query(
            f"""
            MERGE `{self.table_id("epic_ratings")}` T
            USING `{self.table_id("epic_ratings_staging")}` S
            ON T.namespace = S.namespace
            WHEN MATCHED THEN UPDATE SET
                {ratings_update_set}
            WHEN NOT MATCHED THEN INSERT ({", ".join(ratings_cols)})
            VALUES ({", ".join(f"S.{c}" for c in ratings_cols)})
            """
        ).result()

        return {
            "sandboxes_succeeded": int(counts["sandboxes_succeeded"]),
            "sandboxes_empty": int(counts["sandboxes_empty"]),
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
