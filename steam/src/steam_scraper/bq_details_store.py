"""BigQuery storage layer for Steam reference tables, game details, and change history.

Tables managed inside `{project}.{dataset}`:
  - `steam_tags`                — Tag ID -> name lookup (WRITE_TRUNCATE)
  - `steam_categories`          — Store category ID -> display name lookup (WRITE_TRUNCATE)
  - `steam_app_details`         — Latest full metadata per appid (clustered by appid)
  - `steam_app_details_staging` — Ephemeral Parquet batch load staging table
  - `steam_app_details_history` — Append-only change history (partitioned by DATE(snapshot_at),
                                  clustered by appid); only appends when content_hash changes.
"""

from __future__ import annotations

import io
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Sequence

import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import bigquery

from .bq_store import APPS_TABLE_NAME
from .details import AppDetailRecord
from .reference import CategoryRecord, TagRecord

logger = logging.getLogger(__name__)

TAGS_TABLE_NAME = "steam_tags"
CATEGORIES_TABLE_NAME = "steam_categories"
DETAILS_TABLE_NAME = "steam_app_details"
DETAILS_STAGING_TABLE_NAME = "steam_app_details_staging"
DETAILS_HISTORY_TABLE_NAME = "steam_app_details_history"

_TAGS_ARROW_SCHEMA = pa.schema(
    [
        pa.field("tag_id", pa.int64(), nullable=False),
        pa.field("name", pa.string(), nullable=False),
        pa.field("updated_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

_CATEGORIES_ARROW_SCHEMA = pa.schema(
    [
        pa.field("category_id", pa.int64(), nullable=False),
        pa.field("category_type", pa.int64(), nullable=False),
        pa.field("internal_name", pa.string(), nullable=False),
        pa.field("display_name", pa.string(), nullable=False),
        pa.field("updated_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

_DETAILS_STAGING_ARROW_SCHEMA = pa.schema(
    [
        pa.field("appid", pa.int64(), nullable=False),
        pa.field("fetch_success_code", pa.int64(), nullable=False),
        pa.field("visible", pa.bool_(), nullable=False),
        pa.field("name", pa.string(), nullable=True),
        pa.field("item_type", pa.int64(), nullable=True),
        pa.field("app_type_code", pa.int64(), nullable=True),
        pa.field("store_url_path", pa.string(), nullable=True),
        pa.field("short_description", pa.string(), nullable=True),
        pa.field("full_description_bbcode", pa.string(), nullable=True),
        pa.field("is_free", pa.bool_(), nullable=False),
        pa.field("final_price_cents", pa.int64(), nullable=True),
        pa.field("original_price_cents", pa.int64(), nullable=True),
        pa.field("discount_pct", pa.int64(), nullable=True),
        pa.field("formatted_final_price", pa.string(), nullable=True),
        pa.field("release_date", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("original_steam_release_date", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("original_release_date", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("is_coming_soon", pa.bool_(), nullable=False),
        pa.field("is_early_access", pa.bool_(), nullable=False),
        pa.field("custom_release_date_message", pa.string(), nullable=True),
        pa.field("review_count", pa.int64(), nullable=True),
        pa.field("review_pct", pa.int64(), nullable=True),
        pa.field("review_score", pa.int64(), nullable=True),
        pa.field("review_score_label", pa.string(), nullable=True),
        pa.field("english_review_count", pa.int64(), nullable=True),
        pa.field("english_review_pct", pa.int64(), nullable=True),
        pa.field("developers", pa.list_(pa.string())),
        pa.field("publishers", pa.list_(pa.string())),
        pa.field("franchises", pa.list_(pa.string())),
        pa.field("tag_ids", pa.list_(pa.int64())),
        pa.field("tag_weights_json", pa.string(), nullable=False),
        pa.field("player_category_ids", pa.list_(pa.int64())),
        pa.field("feature_category_ids", pa.list_(pa.int64())),
        pa.field("controller_category_ids", pa.list_(pa.int64())),
        pa.field("windows", pa.bool_(), nullable=False),
        pa.field("mac", pa.bool_(), nullable=False),
        pa.field("linux", pa.bool_(), nullable=False),
        pa.field("vr_supported", pa.bool_(), nullable=False),
        pa.field("steam_deck_compat", pa.int64(), nullable=True),
        pa.field("steam_os_compat", pa.int64(), nullable=True),
        pa.field("content_rating", pa.string(), nullable=True),
        pa.field("content_descriptors", pa.list_(pa.string())),
        pa.field("required_age", pa.int64(), nullable=True),
        pa.field("supported_languages_count", pa.int64(), nullable=False),
        pa.field("full_audio_languages_count", pa.int64(), nullable=False),
        pa.field("header_image_url", pa.string(), nullable=True),
        pa.field("cover_image_url", pa.string(), nullable=True),
        pa.field("cover_image_2x_url", pa.string(), nullable=True),
        pa.field("main_capsule_url", pa.string(), nullable=True),
        pa.field("library_hero_url", pa.string(), nullable=True),
        pa.field("assets_last_modified_unix", pa.int64(), nullable=True),
        pa.field("screenshot_urls", pa.list_(pa.string())),
        pa.field("screenshot_thumb_urls", pa.list_(pa.string())),
        pa.field("trailer_micro_urls", pa.list_(pa.string())),
        pa.field("trailer_hls_urls", pa.list_(pa.string())),
        pa.field("links_json", pa.string(), nullable=False),
        pa.field("content_hash", pa.string(), nullable=False),
        pa.field("raw_json", pa.string(), nullable=False),
        pa.field("enriched_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

_TAGS_BQ_SCHEMA = [
    bigquery.SchemaField("tag_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

_CATEGORIES_BQ_SCHEMA = [
    bigquery.SchemaField("category_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("category_type", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("internal_name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("display_name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

_DETAILS_PAYLOAD_BQ_FIELDS = [
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("fetch_success_code", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("visible", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("item_type", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("app_type_code", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("store_url_path", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("short_description", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("full_description_bbcode", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("formatted_final_price", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("original_steam_release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("original_release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("is_coming_soon", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_early_access", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("custom_release_date_message", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("review_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("review_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("review_score", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("review_score_label", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("english_review_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("english_review_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("developers", "STRING", mode="REPEATED"),
    bigquery.SchemaField("publishers", "STRING", mode="REPEATED"),
    bigquery.SchemaField("franchises", "STRING", mode="REPEATED"),
    bigquery.SchemaField("tag_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("tag_weights_json", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("player_category_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("feature_category_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("controller_category_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("windows", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("mac", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("linux", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("vr_supported", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("steam_deck_compat", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("steam_os_compat", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("content_rating", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("content_descriptors", "STRING", mode="REPEATED"),
    bigquery.SchemaField("required_age", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("supported_languages_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("full_audio_languages_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("header_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("cover_image_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("cover_image_2x_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("main_capsule_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("library_hero_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("assets_last_modified_unix", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("screenshot_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("screenshot_thumb_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_micro_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("trailer_hls_urls", "STRING", mode="REPEATED"),
    bigquery.SchemaField("links_json", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("content_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("raw_json", "STRING", mode="REQUIRED"),
]

_DETAILS_STAGING_BQ_SCHEMA = [
    *_DETAILS_PAYLOAD_BQ_FIELDS,
    bigquery.SchemaField("enriched_at", "TIMESTAMP", mode="REQUIRED"),
]

_DETAILS_BQ_SCHEMA = [
    *_DETAILS_PAYLOAD_BQ_FIELDS,
    bigquery.SchemaField("first_enriched_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

_DETAILS_HISTORY_BQ_SCHEMA = [
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("content_hash", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("fetch_success_code", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("visible", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("is_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("final_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("original_price_cents", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("discount_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("release_date", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("is_coming_soon", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("is_early_access", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("review_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("review_pct", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("review_score", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("tag_ids", "INT64", mode="REPEATED"),
    bigquery.SchemaField("tag_weights_json", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("steam_deck_compat", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("assets_last_modified_unix", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("short_description", "STRING", mode="NULLABLE"),
]

_NON_PK_DETAIL_COLUMNS = [f.name for f in _DETAILS_PAYLOAD_BQ_FIELDS if f.name != "appid"]


@dataclass(frozen=True)
class DetailsFlushStats:
    """Counts produced by flushing one chunk of enriched details into BigQuery."""

    history_inserted: int
    details_inserted: int
    details_updated: int
    flags_cleared: int


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _unix_to_utc(ts: int | None) -> datetime | None:
    if ts is None or ts <= 0:
        return None
    return datetime.fromtimestamp(ts, tz=timezone.utc)


def _to_parquet_buffer(table: pa.Table) -> io.BytesIO:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    return buf


def tags_to_arrow_table(tags: Sequence[TagRecord], updated_at: datetime) -> pa.Table:
    ts = _ensure_utc(updated_at)
    return pa.table(
        {
            "tag_id": [t.tag_id for t in tags],
            "name": [t.name for t in tags],
            "updated_at": [ts] * len(tags),
        },
        schema=_TAGS_ARROW_SCHEMA,
    )


def categories_to_arrow_table(categories: Sequence[CategoryRecord], updated_at: datetime) -> pa.Table:
    ts = _ensure_utc(updated_at)
    return pa.table(
        {
            "category_id": [c.category_id for c in categories],
            "category_type": [c.category_type for c in categories],
            "internal_name": [c.internal_name for c in categories],
            "display_name": [c.display_name for c in categories],
            "updated_at": [ts] * len(categories),
        },
        schema=_CATEGORIES_ARROW_SCHEMA,
    )


def details_to_arrow_table(records: Sequence[AppDetailRecord], enriched_at: datetime) -> pa.Table:
    """Convert normalized AppDetailRecords into an explicitly typed PyArrow table."""
    ts = _ensure_utc(enriched_at)
    return pa.table(
        {
            "appid": [r.appid for r in records],
            "fetch_success_code": [r.fetch_success_code for r in records],
            "visible": [r.visible for r in records],
            "name": [r.name for r in records],
            "item_type": [r.item_type for r in records],
            "app_type_code": [r.app_type_code for r in records],
            "store_url_path": [r.store_url_path for r in records],
            "short_description": [r.short_description for r in records],
            "full_description_bbcode": [r.full_description_bbcode for r in records],
            "is_free": [r.is_free for r in records],
            "final_price_cents": [r.final_price_cents for r in records],
            "original_price_cents": [r.original_price_cents for r in records],
            "discount_pct": [r.discount_pct for r in records],
            "formatted_final_price": [r.formatted_final_price for r in records],
            "release_date": [_unix_to_utc(r.release_date_unix) for r in records],
            "original_steam_release_date": [
                _unix_to_utc(r.original_steam_release_date_unix) for r in records
            ],
            "original_release_date": [_unix_to_utc(r.original_release_date_unix) for r in records],
            "is_coming_soon": [r.is_coming_soon for r in records],
            "is_early_access": [r.is_early_access for r in records],
            "custom_release_date_message": [r.custom_release_date_message for r in records],
            "review_count": [r.review_count for r in records],
            "review_pct": [r.review_pct for r in records],
            "review_score": [r.review_score for r in records],
            "review_score_label": [r.review_score_label for r in records],
            "english_review_count": [r.english_review_count for r in records],
            "english_review_pct": [r.english_review_pct for r in records],
            "developers": [r.developers for r in records],
            "publishers": [r.publishers for r in records],
            "franchises": [r.franchises for r in records],
            "tag_ids": [r.tag_ids for r in records],
            "tag_weights_json": [r.tag_weights_json for r in records],
            "player_category_ids": [r.player_category_ids for r in records],
            "feature_category_ids": [r.feature_category_ids for r in records],
            "controller_category_ids": [r.controller_category_ids for r in records],
            "windows": [r.windows for r in records],
            "mac": [r.mac for r in records],
            "linux": [r.linux for r in records],
            "vr_supported": [r.vr_supported for r in records],
            "steam_deck_compat": [r.steam_deck_compat for r in records],
            "steam_os_compat": [r.steam_os_compat for r in records],
            "content_rating": [r.content_rating for r in records],
            "content_descriptors": [r.content_descriptors for r in records],
            "required_age": [r.required_age for r in records],
            "supported_languages_count": [r.supported_languages_count for r in records],
            "full_audio_languages_count": [r.full_audio_languages_count for r in records],
            "header_image_url": [r.header_image_url for r in records],
            "cover_image_url": [r.cover_image_url for r in records],
            "cover_image_2x_url": [r.cover_image_2x_url for r in records],
            "main_capsule_url": [r.main_capsule_url for r in records],
            "library_hero_url": [r.library_hero_url for r in records],
            "assets_last_modified_unix": [r.assets_last_modified_unix for r in records],
            "screenshot_urls": [r.screenshot_urls for r in records],
            "screenshot_thumb_urls": [r.screenshot_thumb_urls for r in records],
            "trailer_micro_urls": [r.trailer_micro_urls for r in records],
            "trailer_hls_urls": [r.trailer_hls_urls for r in records],
            "links_json": [r.links_json for r in records],
            "content_hash": [r.content_hash for r in records],
            "raw_json": [r.raw_json for r in records],
            "enriched_at": [ts] * len(records),
        },
        schema=_DETAILS_STAGING_ARROW_SCHEMA,
    )


def build_history_insert_sql(
    history_table_id: str,
    details_table_id: str,
    staging_table_id: str,
) -> str:
    """Append history rows ONLY for new apps or apps whose content_hash changed."""
    return f"""
    INSERT INTO `{history_table_id}` (
        appid,
        snapshot_at,
        content_hash,
        fetch_success_code,
        visible,
        name,
        is_free,
        final_price_cents,
        original_price_cents,
        discount_pct,
        release_date,
        is_coming_soon,
        is_early_access,
        review_count,
        review_pct,
        review_score,
        tag_ids,
        tag_weights_json,
        steam_deck_compat,
        assets_last_modified_unix,
        short_description
    )
    SELECT
        S.appid,
        S.enriched_at AS snapshot_at,
        S.content_hash,
        S.fetch_success_code,
        S.visible,
        S.name,
        S.is_free,
        S.final_price_cents,
        S.original_price_cents,
        S.discount_pct,
        S.release_date,
        S.is_coming_soon,
        S.is_early_access,
        S.review_count,
        S.review_pct,
        S.review_score,
        S.tag_ids,
        S.tag_weights_json,
        S.steam_deck_compat,
        S.assets_last_modified_unix,
        S.short_description
    FROM `{staging_table_id}` AS S
    LEFT JOIN `{details_table_id}` AS T
      ON T.appid = S.appid
    WHERE T.appid IS NULL
       OR T.content_hash IS DISTINCT FROM S.content_hash
    """


def build_details_merge_sql(details_table_id: str, staging_table_id: str) -> str:
    """Build idempotent MERGE SQL into steam_app_details."""
    update_assignments = ",\n            ".join(
        [f"{col} = S.{col}" for col in _NON_PK_DETAIL_COLUMNS] + ["updated_at = S.enriched_at"]
    )
    insert_cols = ",\n            ".join(
        ["appid", *_NON_PK_DETAIL_COLUMNS, "first_enriched_at", "updated_at"]
    )
    insert_vals = ",\n            ".join(
        ["S.appid", *[f"S.{col}" for col in _NON_PK_DETAIL_COLUMNS], "S.enriched_at", "S.enriched_at"]
    )
    return f"""
    MERGE `{details_table_id}` AS T
    USING `{staging_table_id}` AS S
    ON T.appid = S.appid
    WHEN MATCHED THEN
        UPDATE SET
            {update_assignments}
    WHEN NOT MATCHED THEN
        INSERT (
            {insert_cols}
        )
        VALUES (
            {insert_vals}
        )
    """


def build_clear_refresh_flags_sql(apps_table_id: str, staging_table_id: str) -> str:
    """Mark enriched apps as no longer needing a detail refresh."""
    return f"""
    UPDATE `{apps_table_id}`
    SET needs_detail_refresh = FALSE
    WHERE needs_detail_refresh = TRUE
      AND appid IN (SELECT appid FROM `{staging_table_id}`)
    """


class BigQueryDetailsStore:
    """Manages BigQuery reference tables, game detail upserts, and change history snapshots."""

    def __init__(
        self,
        *,
        project_id: str,
        dataset: str,
        staging_dataset: str = "steam_staging",
        location: str = "US",
        client: bigquery.Client | None = None,
    ) -> None:
        self._project_id = project_id
        self._dataset = dataset
        self._staging_dataset = staging_dataset
        self._location = location
        self._client = client or bigquery.Client(project=project_id, location=location)

    @property
    def dataset_id(self) -> str:
        return f"{self._project_id}.{self._dataset}"

    @property
    def staging_dataset_id(self) -> str:
        return f"{self._project_id}.{self._staging_dataset}"

    @property
    def apps_table_id(self) -> str:
        return f"{self.dataset_id}.{APPS_TABLE_NAME}"

    @property
    def tags_table_id(self) -> str:
        return f"{self.dataset_id}.{TAGS_TABLE_NAME}"

    @property
    def categories_table_id(self) -> str:
        return f"{self.dataset_id}.{CATEGORIES_TABLE_NAME}"

    @property
    def details_table_id(self) -> str:
        return f"{self.dataset_id}.{DETAILS_TABLE_NAME}"

    @property
    def details_staging_table_id(self) -> str:
        return f"{self.staging_dataset_id}.{DETAILS_STAGING_TABLE_NAME}"

    @property
    def details_history_table_id(self) -> str:
        return f"{self.dataset_id}.{DETAILS_HISTORY_TABLE_NAME}"

    def ensure_tables(self) -> None:
        """Create reference, details, staging, and partitioned history tables if missing."""
        dataset_ref = bigquery.Dataset(self.dataset_id)
        dataset_ref.location = self._location
        self._client.create_dataset(dataset_ref, exists_ok=True)
        if self.staging_dataset_id != self.dataset_id:
            staging_dataset_ref = bigquery.Dataset(self.staging_dataset_id)
            staging_dataset_ref.location = self._location
            self._client.create_dataset(staging_dataset_ref, exists_ok=True)

        self._client.create_table(
            bigquery.Table(self.tags_table_id, schema=_TAGS_BQ_SCHEMA),
            exists_ok=True,
        )
        self._client.create_table(
            bigquery.Table(self.categories_table_id, schema=_CATEGORIES_BQ_SCHEMA),
            exists_ok=True,
        )

        details_table = bigquery.Table(self.details_table_id, schema=_DETAILS_BQ_SCHEMA)
        details_table.clustering_fields = ["appid"]
        self._client.create_table(details_table, exists_ok=True)

        self._client.create_table(
            bigquery.Table(self.details_staging_table_id, schema=_DETAILS_STAGING_BQ_SCHEMA),
            exists_ok=True,
        )

        history_table = bigquery.Table(self.details_history_table_id, schema=_DETAILS_HISTORY_BQ_SCHEMA)
        history_table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="snapshot_at",
        )
        history_table.clustering_fields = ["appid"]
        self._client.create_table(history_table, exists_ok=True)

        logger.info("Verified BigQuery details & history tables in %s", self.dataset_id)

    def replace_tags(self, tags: Sequence[TagRecord], updated_at: datetime) -> int:
        if not tags:
            return 0
        buf = _to_parquet_buffer(tags_to_arrow_table(tags, updated_at))
        job = self._client.load_table_from_file(
            buf,
            self.tags_table_id,
            job_config=bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.PARQUET,
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                schema=_TAGS_BQ_SCHEMA,
            ),
            location=self._location,
        )
        job.result()
        logger.info("Loaded %d tags into %s", len(tags), self.tags_table_id)
        return len(tags)

    def replace_categories(self, categories: Sequence[CategoryRecord], updated_at: datetime) -> int:
        if not categories:
            return 0
        buf = _to_parquet_buffer(categories_to_arrow_table(categories, updated_at))
        job = self._client.load_table_from_file(
            buf,
            self.categories_table_id,
            job_config=bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.PARQUET,
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                schema=_CATEGORIES_BQ_SCHEMA,
            ),
            location=self._location,
        )
        job.result()
        logger.info("Loaded %d categories into %s", len(categories), self.categories_table_id)
        return len(categories)

    def get_pending_appids(
        self,
        *,
        limit: int | None = None,
        refresh_stale_days: int | None = None,
    ) -> list[int]:
        """Return App IDs that need metadata enrichment (new/changed, plus optional stale refresh)."""
        params: list[bigquery.ScalarQueryParameter] = []
        if refresh_stale_days is not None:
            sql = f"""
            SELECT A.appid
            FROM `{self.apps_table_id}` AS A
            LEFT JOIN `{self.details_table_id}` AS D
              ON D.appid = A.appid
            WHERE A.needs_detail_refresh = TRUE
               OR D.appid IS NULL
               OR D.updated_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @stale_days DAY)
            ORDER BY A.needs_detail_refresh DESC, A.appid ASC
            """
            params.append(bigquery.ScalarQueryParameter("stale_days", "INT64", int(refresh_stale_days)))
        else:
            sql = f"""
            SELECT appid
            FROM `{self.apps_table_id}`
            WHERE needs_detail_refresh = TRUE
            ORDER BY appid ASC
            """

        if limit is not None:
            sql += "\nLIMIT @limit"
            params.append(bigquery.ScalarQueryParameter("limit", "INT64", int(limit)))

        job_config = bigquery.QueryJobConfig(query_parameters=params) if params else None
        rows = self._client.query(sql, job_config=job_config, location=self._location).result()
        return [int(row["appid"]) for row in rows]

    def flush_details(self, records: Sequence[AppDetailRecord], enriched_at: datetime) -> DetailsFlushStats:
        """Load a chunk to staging, append changed rows to history, MERGE details, and clear flags."""
        if not records:
            return DetailsFlushStats(0, 0, 0, 0)

        buf = _to_parquet_buffer(details_to_arrow_table(records, enriched_at))
        logger.info(
            "Flushing %d app details (%.1f KB Parquet) into %s",
            len(records),
            buf.getbuffer().nbytes / 1024,
            self.details_staging_table_id,
        )
        parquet_options = bigquery.ParquetOptions()
        parquet_options.enable_list_inference = True

        load_job = self._client.load_table_from_file(
            buf,
            self.details_staging_table_id,
            job_config=bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.PARQUET,
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                schema=_DETAILS_STAGING_BQ_SCHEMA,
                parquet_options=parquet_options,
            ),
            location=self._location,
        )
        load_job.result()

        # 1. Insert new/changed snapshots into history BEFORE updating steam_app_details.
        history_job = self._client.query(
            build_history_insert_sql(
                self.details_history_table_id,
                self.details_table_id,
                self.details_staging_table_id,
            ),
            location=self._location,
        )
        history_job.result()
        history_stats = getattr(history_job, "dml_stats", None)
        history_inserted = int(getattr(history_stats, "inserted_row_count", 0) or 0)

        # 2. MERGE latest state into steam_app_details.
        merge_job = self._client.query(
            build_details_merge_sql(self.details_table_id, self.details_staging_table_id),
            location=self._location,
        )
        merge_job.result()
        merge_stats = getattr(merge_job, "dml_stats", None)
        details_inserted = int(getattr(merge_stats, "inserted_row_count", 0) or 0)
        details_updated = int(getattr(merge_stats, "updated_row_count", 0) or 0)

        # 3. Clear needs_detail_refresh flags on steam_apps for this flushed chunk.
        clear_job = self._client.query(
            build_clear_refresh_flags_sql(self.apps_table_id, self.details_staging_table_id),
            location=self._location,
        )
        clear_job.result()
        clear_stats = getattr(clear_job, "dml_stats", None)
        flags_cleared = int(getattr(clear_stats, "updated_row_count", 0) or 0)

        logger.info(
            "Flushed chunk: details_inserted=%d details_updated=%d history_inserted=%d flags_cleared=%d",
            details_inserted,
            details_updated,
            history_inserted,
            flags_cleared,
        )
        return DetailsFlushStats(
            history_inserted=history_inserted,
            details_inserted=details_inserted,
            details_updated=details_updated,
            flags_cleared=flags_cleared,
        )
