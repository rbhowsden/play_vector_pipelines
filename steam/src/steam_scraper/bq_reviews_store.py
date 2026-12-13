"""BigQuery storage layer for Steam reviews, disposable query-time metrics, and per-app sync state.

Tables managed inside `{project}.{dataset}`:
  - `steam_reviews`        — Core review table (YEAR-partitioned by `timestamp_created`,
                             clustered by `appid, author_steamid, recommendationid`).
                             Updated on daily incremental MERGEs when authors edit reviews.
  - `steam_review_metrics` — Disposable query-time signals (YEAR-partitioned by `timestamp_created`,
                             clustered by `appid, recommendationid`). Captured once on first
                             insert, never updated, safe to DROP anytime if storage gets tight.
  - `review_sync_state`    — Per-appid two-track watermark & backfill cursor state (clustered by `appid`).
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

from .bq_details_store import DETAILS_TABLE_NAME
from .reviews import ReviewRecord

logger = logging.getLogger(__name__)

REVIEWS_TABLE_NAME = "steam_reviews"
REVIEWS_STAGING_TABLE_NAME = "steam_reviews_staging"
METRICS_TABLE_NAME = "steam_review_metrics"
METRICS_STAGING_TABLE_NAME = "steam_review_metrics_staging"
REVIEW_STATE_TABLE_NAME = "review_sync_state"
REVIEW_STATE_STAGING_TABLE_NAME = "review_sync_state_staging"

# Steam launched in Sept 2003; clamp obviously corrupt/zero timestamps to scraped_at.
_MIN_VALID_STEAM_TS = 1_063_324_800

_REVIEWS_CORE_ARROW_SCHEMA = pa.schema(
    [
        pa.field("recommendationid", pa.string(), nullable=False),
        pa.field("appid", pa.int64(), nullable=False),
        pa.field("author_steamid", pa.string(), nullable=False),
        pa.field("language", pa.string(), nullable=False),
        pa.field("review", pa.string(), nullable=True),
        pa.field("voted_up", pa.bool_(), nullable=False),
        pa.field("timestamp_created", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("timestamp_updated", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("timestamp_updated_unix", pa.int64(), nullable=False),
        pa.field("playtime_at_review", pa.int64(), nullable=True),
        pa.field("steam_purchase", pa.bool_(), nullable=False),
        pa.field("received_for_free", pa.bool_(), nullable=False),
        pa.field("written_during_early_access", pa.bool_(), nullable=False),
        pa.field("refunded", pa.bool_(), nullable=False),
        pa.field("first_scraped_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("updated_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

_METRICS_ARROW_SCHEMA = pa.schema(
    [
        pa.field("recommendationid", pa.string(), nullable=False),
        pa.field("appid", pa.int64(), nullable=False),
        pa.field("timestamp_created", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("scraped_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("votes_up", pa.int64(), nullable=False),
        pa.field("votes_funny", pa.int64(), nullable=False),
        pa.field("weighted_vote_score", pa.float64(), nullable=True),
        pa.field("comment_count", pa.int64(), nullable=False),
        pa.field("primarily_steam_deck", pa.bool_(), nullable=False),
        pa.field("author_num_reviews", pa.int64(), nullable=True),
        pa.field("author_playtime_forever", pa.int64(), nullable=True),
        pa.field("author_playtime_last_two_weeks", pa.int64(), nullable=True),
        pa.field("author_last_played", pa.timestamp("us", tz="UTC"), nullable=True),
    ]
)

_STATE_ARROW_SCHEMA = pa.schema(
    [
        pa.field("appid", pa.int64(), nullable=False),
        pa.field("tier", pa.string(), nullable=False),
        pa.field("catalog_review_count", pa.int64(), nullable=False),
        pa.field("last_synced_catalog_review_count", pa.int64(), nullable=True),
        pa.field("high_watermark_updated_unix", pa.int64(), nullable=True),
        pa.field("backfill_cursor", pa.string(), nullable=True),
        pa.field("backfill_floor_updated_unix", pa.int64(), nullable=True),
        pa.field("backfill_complete", pa.bool_(), nullable=False),
        pa.field("total_pages_fetched", pa.int64(), nullable=False),
        pa.field("total_reviews_fetched", pa.int64(), nullable=False),
        pa.field("last_incremental_at", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("last_backfill_at", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("updated_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

_REVIEWS_CORE_BQ_SCHEMA = [
    bigquery.SchemaField("recommendationid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("author_steamid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("language", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("review", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("voted_up", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("timestamp_created", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("timestamp_updated", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("timestamp_updated_unix", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("playtime_at_review", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("steam_purchase", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("received_for_free", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("written_during_early_access", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("refunded", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("first_scraped_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

_METRICS_BQ_SCHEMA = [
    bigquery.SchemaField("recommendationid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("timestamp_created", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("scraped_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("votes_up", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("votes_funny", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("weighted_vote_score", "FLOAT64", mode="NULLABLE"),
    bigquery.SchemaField("comment_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("primarily_steam_deck", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("author_num_reviews", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("author_playtime_forever", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("author_playtime_last_two_weeks", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("author_last_played", "TIMESTAMP", mode="NULLABLE"),
]

_STATE_BQ_SCHEMA = [
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("tier", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("catalog_review_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("last_synced_catalog_review_count", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("high_watermark_updated_unix", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("backfill_cursor", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("backfill_floor_updated_unix", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("backfill_complete", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("total_pages_fetched", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("total_reviews_fetched", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("last_incremental_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("last_backfill_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]


@dataclass
class AppReviewSyncState:
    """Mutable per-app state tracking both daily incremental watermarks and backfill cursors."""

    appid: int
    tier: str
    catalog_review_count: int
    last_synced_catalog_review_count: int | None
    high_watermark_updated_unix: int | None
    backfill_cursor: str | None
    backfill_floor_updated_unix: int | None
    backfill_complete: bool
    total_pages_fetched: int
    total_reviews_fetched: int
    last_incremental_at: datetime | None
    last_backfill_at: datetime | None


@dataclass(frozen=True)
class ReviewsFlushStats:
    """Row counts written by a review flush operation."""

    reviews_inserted: int
    reviews_updated: int
    metrics_inserted: int
    states_updated: int


@dataclass(frozen=True)
class BatchVerification:
    """Post-batch integrity check results from BigQuery."""

    reviews_before: int
    reviews_after: int
    reviews_delta: int
    expected_reviews_added: int
    metrics_before: int | None
    metrics_after: int | None
    metrics_delta: int | None
    expected_metrics_added: int | None
    duplicate_rows: int
    distinct_apps: int
    min_created_at: datetime | None
    max_created_at: datetime | None


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _safe_review_ts(unix_ts: int, fallback: datetime) -> datetime:
    if unix_ts >= _MIN_VALID_STEAM_TS:
        return datetime.fromtimestamp(unix_ts, tz=timezone.utc)
    return fallback


def _opt_unix_to_utc(unix_ts: int | None) -> datetime | None:
    if unix_ts is None or unix_ts < _MIN_VALID_STEAM_TS:
        return None
    return datetime.fromtimestamp(unix_ts, tz=timezone.utc)


def _to_parquet_buffer(table: pa.Table) -> io.BytesIO:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    return buf


def _month_bounds(timestamps: Sequence[datetime]) -> tuple[datetime, datetime]:
    """Return [min_month_start, max_month_end_exclusive) for partition pruning."""
    min_dt = min(timestamps)
    max_dt = max(timestamps)
    min_start = datetime(min_dt.year, min_dt.month, 1, tzinfo=timezone.utc)
    if max_dt.month == 12:
        max_end = datetime(max_dt.year + 1, 1, 1, tzinfo=timezone.utc)
    else:
        max_end = datetime(max_dt.year, max_dt.month + 1, 1, tzinfo=timezone.utc)
    return min_start, max_end


def dedupe_reviews(records: Sequence[ReviewRecord]) -> list[ReviewRecord]:
    """Deduplicate reviews by recommendationid, keeping the newest timestamp_updated_unix."""
    by_id: dict[str, ReviewRecord] = {}
    for rec in records:
        existing = by_id.get(rec.recommendationid)
        if existing is None or rec.timestamp_updated_unix >= existing.timestamp_updated_unix:
            by_id[rec.recommendationid] = rec
    return list(by_id.values())


def reviews_to_core_arrow_table(records: Sequence[ReviewRecord], scraped_at: datetime) -> pa.Table:
    """Build explicitly typed PyArrow table for core `steam_reviews`."""
    ts = _ensure_utc(scraped_at)
    return pa.table(
        {
            "recommendationid": [r.recommendationid for r in records],
            "appid": [r.appid for r in records],
            "author_steamid": [r.author_steamid for r in records],
            "language": [r.language for r in records],
            "review": [r.review for r in records],
            "voted_up": [r.voted_up for r in records],
            "timestamp_created": [_safe_review_ts(r.timestamp_created_unix, ts) for r in records],
            "timestamp_updated": [_safe_review_ts(r.timestamp_updated_unix, ts) for r in records],
            "timestamp_updated_unix": [r.timestamp_updated_unix for r in records],
            "playtime_at_review": [r.playtime_at_review for r in records],
            "steam_purchase": [r.steam_purchase for r in records],
            "received_for_free": [r.received_for_free for r in records],
            "written_during_early_access": [r.written_during_early_access for r in records],
            "refunded": [r.refunded for r in records],
            "first_scraped_at": [ts] * len(records),
            "updated_at": [ts] * len(records),
        },
        schema=_REVIEWS_CORE_ARROW_SCHEMA,
    )


def reviews_to_metrics_arrow_table(records: Sequence[ReviewRecord], scraped_at: datetime) -> pa.Table:
    """Build explicitly typed PyArrow table for disposable `steam_review_metrics`."""
    ts = _ensure_utc(scraped_at)
    return pa.table(
        {
            "recommendationid": [r.recommendationid for r in records],
            "appid": [r.appid for r in records],
            "timestamp_created": [_safe_review_ts(r.timestamp_created_unix, ts) for r in records],
            "scraped_at": [ts] * len(records),
            "votes_up": [r.votes_up for r in records],
            "votes_funny": [r.votes_funny for r in records],
            "weighted_vote_score": [r.weighted_vote_score for r in records],
            "comment_count": [r.comment_count for r in records],
            "primarily_steam_deck": [r.primarily_steam_deck for r in records],
            "author_num_reviews": [r.author_num_reviews for r in records],
            "author_playtime_forever": [r.author_playtime_forever for r in records],
            "author_playtime_last_two_weeks": [r.author_playtime_last_two_weeks for r in records],
            "author_last_played": [_opt_unix_to_utc(r.author_last_played_unix) for r in records],
        },
        schema=_METRICS_ARROW_SCHEMA,
    )


def states_to_arrow_table(states: Sequence[AppReviewSyncState], updated_at: datetime) -> pa.Table:
    """Build explicitly typed PyArrow table for `review_sync_state`."""
    ts = _ensure_utc(updated_at)
    return pa.table(
        {
            "appid": [s.appid for s in states],
            "tier": [s.tier for s in states],
            "catalog_review_count": [s.catalog_review_count for s in states],
            "last_synced_catalog_review_count": [s.last_synced_catalog_review_count for s in states],
            "high_watermark_updated_unix": [s.high_watermark_updated_unix for s in states],
            "backfill_cursor": [s.backfill_cursor for s in states],
            "backfill_floor_updated_unix": [s.backfill_floor_updated_unix for s in states],
            "backfill_complete": [s.backfill_complete for s in states],
            "total_pages_fetched": [s.total_pages_fetched for s in states],
            "total_reviews_fetched": [s.total_reviews_fetched for s in states],
            "last_incremental_at": [
                _ensure_utc(s.last_incremental_at) if s.last_incremental_at else None
                for s in states
            ],
            "last_backfill_at": [
                _ensure_utc(s.last_backfill_at) if s.last_backfill_at else None
                for s in states
            ],
            "updated_at": [ts] * len(states),
        },
        schema=_STATE_ARROW_SCHEMA,
    )


def build_seed_state_sql(state_table_id: str, details_table_id: str) -> str:
    """Sync reviewed apps from `steam_app_details` into `review_sync_state` with velocity tiers."""
    return f"""
    MERGE `{state_table_id}` AS T
    USING (
        SELECT
            appid,
            review_count AS catalog_review_count,
            CASE
                WHEN review_count >= 10000
                     OR (release_date IS NOT NULL AND release_date >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 90 DAY))
                THEN 'HOT'
                WHEN review_count >= 1000 THEN 'WARM'
                ELSE 'COLD'
            END AS tier
        FROM `{details_table_id}`
        WHERE review_count > 0
    ) AS S
    ON T.appid = S.appid
    WHEN MATCHED AND (
        T.catalog_review_count IS DISTINCT FROM S.catalog_review_count
        OR T.tier IS DISTINCT FROM S.tier
    ) THEN
        UPDATE SET
            catalog_review_count = S.catalog_review_count,
            tier = S.tier,
            updated_at = CURRENT_TIMESTAMP()
    WHEN NOT MATCHED THEN
        INSERT (
            appid,
            tier,
            catalog_review_count,
            last_synced_catalog_review_count,
            high_watermark_updated_unix,
            backfill_cursor,
            backfill_floor_updated_unix,
            backfill_complete,
            total_pages_fetched,
            total_reviews_fetched,
            last_incremental_at,
            last_backfill_at,
            updated_at
        )
        VALUES (
            S.appid,
            S.tier,
            S.catalog_review_count,
            NULL,
            NULL,
            NULL,
            NULL,
            FALSE,
            0,
            0,
            NULL,
            NULL,
            CURRENT_TIMESTAMP()
        )
    """


def build_new_metrics_insert_sql(
    metrics_table_id: str,
    metrics_staging_id: str,
    reviews_table_id: str,
) -> str:
    """Insert query-time metrics ONLY for brand-new reviews not yet present in `steam_reviews`."""
    return f"""
    INSERT INTO `{metrics_table_id}` (
        recommendationid,
        appid,
        timestamp_created,
        scraped_at,
        votes_up,
        votes_funny,
        weighted_vote_score,
        comment_count,
        primarily_steam_deck,
        author_num_reviews,
        author_playtime_forever,
        author_playtime_last_two_weeks,
        author_last_played
    )
    SELECT
        S.recommendationid,
        S.appid,
        S.timestamp_created,
        S.scraped_at,
        S.votes_up,
        S.votes_funny,
        S.weighted_vote_score,
        S.comment_count,
        S.primarily_steam_deck,
        S.author_num_reviews,
        S.author_playtime_forever,
        S.author_playtime_last_two_weeks,
        S.author_last_played
    FROM `{metrics_staging_id}` AS S
    LEFT JOIN `{reviews_table_id}` AS T
      ON T.recommendationid = S.recommendationid
     AND T.appid = S.appid
     AND T.timestamp_created >= @min_month_start
     AND T.timestamp_created < @max_month_end
    WHERE T.recommendationid IS NULL
    """


def build_reviews_merge_sql(reviews_table_id: str, reviews_staging_id: str) -> str:
    """Partition-pruned, cluster-pruned MERGE updating ONLY core `steam_reviews` on author edits."""
    return f"""
    MERGE `{reviews_table_id}` AS T
    USING `{reviews_staging_id}` AS S
    ON T.recommendationid = S.recommendationid
       AND T.appid = S.appid
       AND T.timestamp_created >= @min_month_start
       AND T.timestamp_created < @max_month_end
    WHEN MATCHED AND (
        T.timestamp_updated_unix IS DISTINCT FROM S.timestamp_updated_unix
        OR T.voted_up IS DISTINCT FROM S.voted_up
        OR T.review IS DISTINCT FROM S.review
        OR T.language IS DISTINCT FROM S.language
        OR T.refunded IS DISTINCT FROM S.refunded
    ) THEN
        UPDATE SET
            language = S.language,
            review = S.review,
            voted_up = S.voted_up,
            timestamp_updated = S.timestamp_updated,
            timestamp_updated_unix = S.timestamp_updated_unix,
            refunded = S.refunded,
            updated_at = S.updated_at
    WHEN NOT MATCHED THEN
        INSERT (
            recommendationid,
            appid,
            author_steamid,
            language,
            review,
            voted_up,
            timestamp_created,
            timestamp_updated,
            timestamp_updated_unix,
            playtime_at_review,
            steam_purchase,
            received_for_free,
            written_during_early_access,
            refunded,
            first_scraped_at,
            updated_at
        )
        VALUES (
            S.recommendationid,
            S.appid,
            S.author_steamid,
            S.language,
            S.review,
            S.voted_up,
            S.timestamp_created,
            S.timestamp_updated,
            S.timestamp_updated_unix,
            S.playtime_at_review,
            S.steam_purchase,
            S.received_for_free,
            S.written_during_early_access,
            S.refunded,
            S.first_scraped_at,
            S.updated_at
        )
    """


def build_state_merge_sql(state_table_id: str, state_staging_id: str) -> str:
    """Upsert updated per-app sync cursors and watermarks into `review_sync_state`."""
    return f"""
    MERGE `{state_table_id}` AS T
    USING `{state_staging_id}` AS S
    ON T.appid = S.appid
    WHEN MATCHED THEN
        UPDATE SET
            tier = S.tier,
            catalog_review_count = S.catalog_review_count,
            last_synced_catalog_review_count = S.last_synced_catalog_review_count,
            high_watermark_updated_unix = S.high_watermark_updated_unix,
            backfill_cursor = S.backfill_cursor,
            backfill_floor_updated_unix = S.backfill_floor_updated_unix,
            backfill_complete = S.backfill_complete,
            total_pages_fetched = S.total_pages_fetched,
            total_reviews_fetched = S.total_reviews_fetched,
            last_incremental_at = S.last_incremental_at,
            last_backfill_at = S.last_backfill_at,
            updated_at = S.updated_at
    WHEN NOT MATCHED THEN
        INSERT (
            appid,
            tier,
            catalog_review_count,
            last_synced_catalog_review_count,
            high_watermark_updated_unix,
            backfill_cursor,
            backfill_floor_updated_unix,
            backfill_complete,
            total_pages_fetched,
            total_reviews_fetched,
            last_incremental_at,
            last_backfill_at,
            updated_at
        )
        VALUES (
            S.appid,
            S.tier,
            S.catalog_review_count,
            S.last_synced_catalog_review_count,
            S.high_watermark_updated_unix,
            S.backfill_cursor,
            S.backfill_floor_updated_unix,
            S.backfill_complete,
            S.total_pages_fetched,
            S.total_reviews_fetched,
            S.last_incremental_at,
            S.last_backfill_at,
            S.updated_at
        )
    """


class BigQueryReviewsStore:
    """Manages BigQuery tables and two-track persistence for Steam user reviews."""

    def __init__(
        self,
        *,
        project_id: str,
        dataset: str,
        location: str = "US",
        client: bigquery.Client | None = None,
    ) -> None:
        self._project_id = project_id
        self._dataset = dataset
        self._location = location
        self._client = client or bigquery.Client(project=project_id, location=location)

    @property
    def dataset_id(self) -> str:
        return f"{self._project_id}.{self._dataset}"

    @property
    def details_table_id(self) -> str:
        return f"{self.dataset_id}.{DETAILS_TABLE_NAME}"

    @property
    def reviews_table_id(self) -> str:
        return f"{self.dataset_id}.{REVIEWS_TABLE_NAME}"

    @property
    def reviews_staging_table_id(self) -> str:
        return f"{self.dataset_id}.{REVIEWS_STAGING_TABLE_NAME}"

    @property
    def metrics_table_id(self) -> str:
        return f"{self.dataset_id}.{METRICS_TABLE_NAME}"

    @property
    def metrics_staging_table_id(self) -> str:
        return f"{self.dataset_id}.{METRICS_STAGING_TABLE_NAME}"

    @property
    def state_table_id(self) -> str:
        return f"{self.dataset_id}.{REVIEW_STATE_TABLE_NAME}"

    @property
    def state_staging_table_id(self) -> str:
        return f"{self.dataset_id}.{REVIEW_STATE_STAGING_TABLE_NAME}"

    def ensure_tables(self, *, skip_metrics: bool = False) -> None:
        """Create reviews, metrics, staging, and sync-state tables if missing."""
        dataset_ref = bigquery.Dataset(self.dataset_id)
        dataset_ref.location = self._location
        self._client.create_dataset(dataset_ref, exists_ok=True)

        # YEAR partitioning keeps ~17 partitions across Steam's history (vs ~200 monthly),
        # staying well under BigQuery's 30,000/day column-partition modification quota.
        reviews_tbl = bigquery.Table(self.reviews_table_id, schema=_REVIEWS_CORE_BQ_SCHEMA)
        reviews_tbl.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.YEAR,
            field="timestamp_created",
        )
        reviews_tbl.clustering_fields = ["appid", "author_steamid", "recommendationid"]
        self._client.create_table(reviews_tbl, exists_ok=True)

        self._client.create_table(
            bigquery.Table(self.reviews_staging_table_id, schema=_REVIEWS_CORE_BQ_SCHEMA),
            exists_ok=True,
        )

        if not skip_metrics:
            metrics_tbl = bigquery.Table(self.metrics_table_id, schema=_METRICS_BQ_SCHEMA)
            metrics_tbl.time_partitioning = bigquery.TimePartitioning(
                type_=bigquery.TimePartitioningType.YEAR,
                field="timestamp_created",
            )
            metrics_tbl.clustering_fields = ["appid", "recommendationid"]
            self._client.create_table(metrics_tbl, exists_ok=True)

            self._client.create_table(
                bigquery.Table(self.metrics_staging_table_id, schema=_METRICS_BQ_SCHEMA),
                exists_ok=True,
            )

        state_tbl = bigquery.Table(self.state_table_id, schema=_STATE_BQ_SCHEMA)
        state_tbl.clustering_fields = ["appid"]
        self._client.create_table(state_tbl, exists_ok=True)

        self._client.create_table(
            bigquery.Table(self.state_staging_table_id, schema=_STATE_BQ_SCHEMA),
            exists_ok=True,
        )

        # Guard against leftover Sandbox partition expiration silently deleting historical reviews.
        tables_to_check = [self.reviews_table_id]
        if not skip_metrics:
            tables_to_check.append(self.metrics_table_id)
        for t_id in tables_to_check:
            live_tbl = self._client.get_table(t_id)
            tp = getattr(live_tbl, "time_partitioning", None)
            if tp is not None and getattr(tp, "expiration_ms", None) is not None:
                raise RuntimeError(
                    f"Table {t_id} has partition expiration_ms={tp.expiration_ms}! "
                    f"Run `ALTER TABLE `{t_id}` SET OPTIONS (partition_expiration_days = NULL)` "
                    "before ingesting historical reviews."
                )

        logger.info("Verified BigQuery review tables in %s (skip_metrics=%s)", self.dataset_id, skip_metrics)

    def get_table_row_counts(self, *, skip_metrics: bool = False) -> tuple[int, int | None]:
        """Zero-cost metadata lookup of current row counts in steam_reviews (and steam_review_metrics)."""
        reviews_rows = int(self._client.get_table(self.reviews_table_id).num_rows or 0)
        metrics_rows = (
            None
            if skip_metrics
            else int(self._client.get_table(self.metrics_table_id).num_rows or 0)
        )
        return reviews_rows, metrics_rows

    def verify_batch_integrity(
        self,
        *,
        reviews_before: int,
        metrics_before: int | None,
        expected_reviews_added: int,
        expected_metrics_added: int,
        skip_metrics: bool = False,
    ) -> BatchVerification:
        """Query BigQuery after a batch to verify exact row delta, zero duplicates, and date range."""
        sql = f"""
        SELECT
            COUNT(*) AS total_rows,
            COUNT(DISTINCT recommendationid) AS distinct_recs,
            COUNT(DISTINCT appid) AS distinct_apps,
            MIN(timestamp_created) AS min_created_at,
            MAX(timestamp_created) AS max_created_at
        FROM `{self.reviews_table_id}`
        """
        row = list(self._client.query(sql, location=self._location).result())[0]
        reviews_after = int(row["total_rows"] or 0)
        distinct_recs = int(row["distinct_recs"] or 0)
        duplicate_rows = reviews_after - distinct_recs
        distinct_apps = int(row["distinct_apps"] or 0)
        min_created = row["min_created_at"]
        max_created = row["max_created_at"]
        reviews_delta = reviews_after - reviews_before

        metrics_after: int | None = None
        metrics_delta: int | None = None
        exp_metrics: int | None = None
        if not skip_metrics:
            metrics_after = int(self._client.get_table(self.metrics_table_id).num_rows or 0)
            metrics_delta = metrics_after - (metrics_before or 0)
            exp_metrics = expected_metrics_added

        verification = BatchVerification(
            reviews_before=reviews_before,
            reviews_after=reviews_after,
            reviews_delta=reviews_delta,
            expected_reviews_added=expected_reviews_added,
            metrics_before=metrics_before,
            metrics_after=metrics_after,
            metrics_delta=metrics_delta,
            expected_metrics_added=exp_metrics,
            duplicate_rows=duplicate_rows,
            distinct_apps=distinct_apps,
            min_created_at=min_created,
            max_created_at=max_created,
        )

        problems: list[str] = []
        if reviews_delta != expected_reviews_added:
            problems.append(
                f"steam_reviews row delta mismatch: actual=+{reviews_delta}, expected=+{expected_reviews_added}"
            )
        if not skip_metrics and metrics_delta != expected_metrics_added:
            problems.append(
                f"steam_review_metrics row delta mismatch: actual=+{metrics_delta}, expected=+{expected_metrics_added}"
            )
        if duplicate_rows != 0:
            problems.append(f"steam_reviews has {duplicate_rows} duplicate recommendationid rows")

        min_str = min_created.strftime("%Y-%m-%d") if min_created else "N/A"
        max_str = max_created.strftime("%Y-%m-%d") if max_created else "N/A"
        if problems:
            msg = "; ".join(problems)
            logger.error("[VERIFY] FAILED | %s", msg)
            raise RuntimeError(f"BigQuery batch integrity check failed: {msg}")

        logger.info(
            "[VERIFY] OK | steam_reviews: %d -> %d (delta=+%d, expected=+%d) | "
            "metrics_delta=%s | distinct_apps=%d | date_range=%s..%s | dupes=%d",
            reviews_before,
            reviews_after,
            reviews_delta,
            expected_reviews_added,
            f"+{metrics_delta}" if metrics_delta is not None else "skipped",
            distinct_apps,
            min_str,
            max_str,
            duplicate_rows,
        )
        return verification

    def sync_state_from_catalog(self) -> int:
        """Seed new reviewed games and refresh review counts / tiers from `steam_app_details`."""
        sql = build_seed_state_sql(self.state_table_id, self.details_table_id)
        job = self._client.query(sql, location=self._location)
        job.result()
        affected = int(job.num_dml_affected_rows or 0)
        logger.info("Synced review_sync_state from steam_app_details: affected_rows=%d", affected)
        return affected

    def _rows_to_states(self, rows: Sequence[bigquery.Row]) -> list[AppReviewSyncState]:
        return [
            AppReviewSyncState(
                appid=int(r["appid"]),
                tier=str(r["tier"]),
                catalog_review_count=int(r["catalog_review_count"]),
                last_synced_catalog_review_count=(
                    int(r["last_synced_catalog_review_count"])
                    if r["last_synced_catalog_review_count"] is not None
                    else None
                ),
                high_watermark_updated_unix=(
                    int(r["high_watermark_updated_unix"])
                    if r["high_watermark_updated_unix"] is not None
                    else None
                ),
                backfill_cursor=str(r["backfill_cursor"]) if r["backfill_cursor"] else None,
                backfill_floor_updated_unix=(
                    int(r["backfill_floor_updated_unix"])
                    if r["backfill_floor_updated_unix"] is not None
                    else None
                ),
                backfill_complete=bool(r["backfill_complete"]),
                total_pages_fetched=int(r["total_pages_fetched"] or 0),
                total_reviews_fetched=int(r["total_reviews_fetched"] or 0),
                last_incremental_at=r["last_incremental_at"],
                last_backfill_at=r["last_backfill_at"],
            )
            for r in rows
        ]

    def get_states_for_appids(self, appids: Sequence[int]) -> list[AppReviewSyncState]:
        """Fetch existing sync states for explicit App IDs (creating default in-memory rows for new ones)."""
        unique_ids = list(dict.fromkeys(int(a) for a in appids))
        if not unique_ids:
            return []
        sql = f"""
        SELECT *
        FROM `{self.state_table_id}`
        WHERE appid IN UNNEST(@appids)
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ArrayQueryParameter("appids", "INT64", unique_ids)]
        )
        rows = list(self._client.query(sql, job_config=job_config, location=self._location).result())
        found = {s.appid: s for s in self._rows_to_states(rows)}
        result: list[AppReviewSyncState] = []
        for appid in unique_ids:
            if appid in found:
                result.append(found[appid])
            else:
                result.append(
                    AppReviewSyncState(
                        appid=appid,
                        tier="WARM",
                        catalog_review_count=0,
                        last_synced_catalog_review_count=None,
                        high_watermark_updated_unix=None,
                        backfill_cursor=None,
                        backfill_floor_updated_unix=None,
                        backfill_complete=False,
                        total_pages_fetched=0,
                        total_reviews_fetched=0,
                        last_incremental_at=None,
                        last_backfill_at=None,
                    )
                )
        return result

    def get_due_incremental_apps(self, *, limit: int = 5000) -> list[AppReviewSyncState]:
        """Return initialized apps due for Track A daily incremental updates, prioritized by tier."""
        sql = f"""
        SELECT *
        FROM `{self.state_table_id}`
        WHERE high_watermark_updated_unix IS NOT NULL
          AND (
            (tier = 'HOT' AND (last_incremental_at IS NULL OR last_incremental_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 20 HOUR)))
            OR (tier = 'WARM' AND (last_incremental_at IS NULL OR last_incremental_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 72 HOUR)))
            OR (tier = 'COLD' AND catalog_review_count > IFNULL(last_synced_catalog_review_count, 0))
          )
        ORDER BY
          CASE tier WHEN 'HOT' THEN 1 WHEN 'WARM' THEN 2 ELSE 3 END ASC,
          last_incremental_at ASC NULLS FIRST,
          catalog_review_count DESC
        LIMIT @limit
        """
        job_config = bigquery.QueryJobConfig(
            query_parameters=[bigquery.ScalarQueryParameter("limit", "INT64", int(limit))]
        )
        rows = list(self._client.query(sql, job_config=job_config, location=self._location).result())
        return self._rows_to_states(rows)

    def get_backfill_candidates(
        self,
        *,
        limit: int = 5000,
        min_reviews: int = 1,
        max_reviews: int | None = None,
        max_total_pages: int | None = None,
        order: str = "round_robin",
    ) -> list[AppReviewSyncState]:
        """Return games that still have historical reviews left to backfill."""
        where_clauses = [
            "backfill_complete = FALSE",
            "catalog_review_count >= @min_reviews",
        ]
        params: list[bigquery.ScalarQueryParameter] = [
            bigquery.ScalarQueryParameter("min_reviews", "INT64", int(min_reviews)),
            bigquery.ScalarQueryParameter("limit", "INT64", int(limit)),
        ]
        if max_reviews is not None:
            where_clauses.append("catalog_review_count <= @max_reviews")
            params.append(bigquery.ScalarQueryParameter("max_reviews", "INT64", int(max_reviews)))
        if max_total_pages is not None:
            where_clauses.append("total_pages_fetched < @max_total_pages")
            params.append(bigquery.ScalarQueryParameter("max_total_pages", "INT64", int(max_total_pages)))

        if order == "smallest":
            order_sql = "catalog_review_count ASC, appid ASC"
        elif order == "largest":
            order_sql = "catalog_review_count DESC, appid ASC"
        else:
            # Breadth-first rounds: touch untouched games first (most popular first), then advance evenly.
            order_sql = "total_pages_fetched ASC, catalog_review_count DESC, appid ASC"

        sql = f"""
        SELECT *
        FROM `{self.state_table_id}`
        WHERE {' AND '.join(where_clauses)}
        ORDER BY {order_sql}
        LIMIT @limit
        """
        job_config = bigquery.QueryJobConfig(query_parameters=params)
        rows = list(self._client.query(sql, job_config=job_config, location=self._location).result())
        return self._rows_to_states(rows)

    def upsert_states(self, states: Sequence[AppReviewSyncState], updated_at: datetime) -> int:
        """Persist updated per-app watermarks and backfill cursors into `review_sync_state`."""
        if not states:
            return 0
        deduped = list({s.appid: s for s in states}.values())
        buf = _to_parquet_buffer(states_to_arrow_table(deduped, updated_at))
        load_job = self._client.load_table_from_file(
            buf,
            self.state_staging_table_id,
            job_config=bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.PARQUET,
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                schema=_STATE_BQ_SCHEMA,
            ),
            location=self._location,
        )
        load_job.result()

        merge_job = self._client.query(
            build_state_merge_sql(self.state_table_id, self.state_staging_table_id),
            location=self._location,
        )
        merge_job.result()
        return len(deduped)

    def flush_backfill_chunk(
        self,
        reviews: Sequence[ReviewRecord],
        states: Sequence[AppReviewSyncState],
        scraped_at: datetime,
        *,
        skip_metrics: bool = False,
    ) -> ReviewsFlushStats:
        """Zero-scan WRITE_APPEND flush for strictly historical backfill pages."""
        unique_reviews = dedupe_reviews(reviews)
        reviews_inserted = 0
        metrics_inserted = 0

        if unique_reviews:
            reviews_before, metrics_before = self.get_table_row_counts(skip_metrics=skip_metrics)
            core_buf = _to_parquet_buffer(reviews_to_core_arrow_table(unique_reviews, scraped_at))
            core_job = self._client.load_table_from_file(
                core_buf,
                self.reviews_table_id,
                job_config=bigquery.LoadJobConfig(
                    source_format=bigquery.SourceFormat.PARQUET,
                    write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
                    schema=_REVIEWS_CORE_BQ_SCHEMA,
                ),
                location=self._location,
            )

            metrics_job = None
            metrics_kb = 0.0
            if not skip_metrics:
                metrics_buf = _to_parquet_buffer(reviews_to_metrics_arrow_table(unique_reviews, scraped_at))
                metrics_kb = metrics_buf.getbuffer().nbytes / 1024
                metrics_job = self._client.load_table_from_file(
                    metrics_buf,
                    self.metrics_table_id,
                    job_config=bigquery.LoadJobConfig(
                        source_format=bigquery.SourceFormat.PARQUET,
                        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
                        schema=_METRICS_BQ_SCHEMA,
                    ),
                    location=self._location,
                )

            logger.info(
                "Appending %d backfill reviews (core=%.1f KB, metrics=%.1f KB Parquet) into BigQuery",
                len(unique_reviews),
                core_buf.getbuffer().nbytes / 1024,
                metrics_kb,
            )
            core_job.result()
            if metrics_job is not None:
                metrics_job.result()

            # Zero-cost metadata check on EVERY flush to catch silent partition expiration immediately.
            reviews_after, metrics_after = self.get_table_row_counts(skip_metrics=skip_metrics)
            actual_reviews_added = reviews_after - reviews_before
            if actual_reviews_added != len(unique_reviews):
                raise RuntimeError(
                    f"Backfill flush integrity mismatch on {self.reviews_table_id}: "
                    f"expected +{len(unique_reviews)} rows, BigQuery increased by +{actual_reviews_added} "
                    f"({reviews_before} -> {reviews_after}). Check partition expiration!"
                )
            reviews_inserted = actual_reviews_added

            if not skip_metrics and metrics_after is not None and metrics_before is not None:
                actual_metrics_added = metrics_after - metrics_before
                if actual_metrics_added != len(unique_reviews):
                    raise RuntimeError(
                        f"Backfill flush integrity mismatch on {self.metrics_table_id}: "
                        f"expected +{len(unique_reviews)} rows, BigQuery increased by +{actual_metrics_added}."
                    )
                metrics_inserted = actual_metrics_added

        states_updated = self.upsert_states(states, scraped_at)
        return ReviewsFlushStats(
            reviews_inserted=reviews_inserted,
            reviews_updated=0,
            metrics_inserted=metrics_inserted,
            states_updated=states_updated,
        )

    def flush_incremental_chunk(
        self,
        reviews: Sequence[ReviewRecord],
        states: Sequence[AppReviewSyncState],
        scraped_at: datetime,
        *,
        skip_metrics: bool = False,
    ) -> ReviewsFlushStats:
        """Partition-pruned MERGE into core `steam_reviews`, inserting metrics ONLY for brand-new reviews."""
        unique_reviews = dedupe_reviews(reviews)
        reviews_inserted = 0
        reviews_updated = 0
        metrics_inserted = 0

        if unique_reviews:
            ts_utc = _ensure_utc(scraped_at)
            core_buf = _to_parquet_buffer(reviews_to_core_arrow_table(unique_reviews, ts_utc))
            core_load = self._client.load_table_from_file(
                core_buf,
                self.reviews_staging_table_id,
                job_config=bigquery.LoadJobConfig(
                    source_format=bigquery.SourceFormat.PARQUET,
                    write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                    schema=_REVIEWS_CORE_BQ_SCHEMA,
                ),
                location=self._location,
            )

            metrics_load = None
            metrics_kb = 0.0
            if not skip_metrics:
                metrics_buf = _to_parquet_buffer(reviews_to_metrics_arrow_table(unique_reviews, ts_utc))
                metrics_kb = metrics_buf.getbuffer().nbytes / 1024
                metrics_load = self._client.load_table_from_file(
                    metrics_buf,
                    self.metrics_staging_table_id,
                    job_config=bigquery.LoadJobConfig(
                        source_format=bigquery.SourceFormat.PARQUET,
                        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                        schema=_METRICS_BQ_SCHEMA,
                    ),
                    location=self._location,
                )

            logger.info(
                "Staging %d incremental reviews (core=%.1f KB, metrics=%.1f KB Parquet)",
                len(unique_reviews),
                core_buf.getbuffer().nbytes / 1024,
                metrics_kb,
            )
            core_load.result()
            if metrics_load is not None:
                metrics_load.result()

            created_dts = [_safe_review_ts(r.timestamp_created_unix, ts_utc) for r in unique_reviews]
            min_month_start, max_month_end = _month_bounds(created_dts)
            prune_config = bigquery.QueryJobConfig(
                query_parameters=[
                    bigquery.ScalarQueryParameter("min_month_start", "TIMESTAMP", min_month_start),
                    bigquery.ScalarQueryParameter("max_month_end", "TIMESTAMP", max_month_end),
                ]
            )

            # 1. Insert metrics ONLY for brand-new reviews BEFORE merging into steam_reviews.
            if not skip_metrics:
                metrics_ins_job = self._client.query(
                    build_new_metrics_insert_sql(
                        self.metrics_table_id,
                        self.metrics_staging_table_id,
                        self.reviews_table_id,
                    ),
                    job_config=prune_config,
                    location=self._location,
                )
                metrics_ins_job.result()
                m_stats = getattr(metrics_ins_job, "dml_stats", None)
                metrics_inserted = int(getattr(m_stats, "inserted_row_count", 0) or 0)

            # 2. MERGE into core steam_reviews (updates ONLY on author edits / refunded change).
            merge_job = self._client.query(
                build_reviews_merge_sql(self.reviews_table_id, self.reviews_staging_table_id),
                job_config=prune_config,
                location=self._location,
            )
            merge_job.result()
            r_stats = getattr(merge_job, "dml_stats", None)
            reviews_inserted = int(getattr(r_stats, "inserted_row_count", 0) or 0)
            reviews_updated = int(getattr(r_stats, "updated_row_count", 0) or 0)

            logger.info(
                "Incremental MERGE complete: reviews_inserted=%d reviews_updated=%d metrics_inserted=%d",
                reviews_inserted,
                reviews_updated,
                metrics_inserted,
            )

        states_updated = self.upsert_states(states, scraped_at)
        return ReviewsFlushStats(
            reviews_inserted=reviews_inserted,
            reviews_updated=reviews_updated,
            metrics_inserted=metrics_inserted,
            states_updated=states_updated,
        )
