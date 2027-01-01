"""BigQuery storage layer for Steam player wishlist snapshots and observation logs.

Tables managed inside `{project}.{dataset}`:
  - `steam_player_wishlists_snapshots`     — Append-only dated wishlist snapshots, 1 row per
                                             `(steamid, appid, snapshot_at)` (DAY-partitioned by `dt`,
                                             clustered by `steamid, appid`). Pure `WRITE_APPEND`
                                             (0 query bytes scanned on ingest).
  - `steam_player_wishlists_sync_log`      — Append-only observation header, 1 row per player check
                                             (DAY-partitioned by `dt`, clustered by `steamid`),
                                             explicitly recording `is_public`, `eresult`, and
                                             `item_count` even for 0-item public or private wishlists.
  - `steam_player_wishlists_state_staging` — Ephemeral `WRITE_TRUNCATE` staging table used for a
                                             bucket-pruned `MERGE` into `player_sync_state`.

`player_sync_state` update semantics:
  - Adds `wishlist_synced_at` (TIMESTAMP, NULLABLE) if missing via idempotent `ALTER TABLE`.
  - When `is_public = TRUE` (`X-eresult = 1`, including empty wishlists!): sets
    `found_in_api = TRUE`, `is_profile_public = TRUE`, `owned_games_public = TRUE`,
    and `wishlist_synced_at = snapshot_at` — leaving `owned_games_synced_at` untouched.
  - When `is_public = FALSE` (`X-eresult = 15`): sets `owned_games_public = FALSE` and
    `wishlist_synced_at = snapshot_at` while preserving existing `found_in_api` and
    `is_profile_public` (since a public profile can have private Game Details).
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

from .bq_players_store import (
    NUM_STEAMID_BUCKETS,
    PLAYER_SYNC_STATE_TABLE_NAME,
    _format_bucket_filter,
    compute_steamid_bucket,
)
from .wishlist import WishlistItemRecord, WishlistResult

logger = logging.getLogger(__name__)

WISHLIST_SNAPSHOTS_TABLE_NAME = "steam_player_wishlists_snapshots"
WISHLIST_SYNC_LOG_TABLE_NAME = "steam_player_wishlists_sync_log"
WISHLIST_STATE_STAGING_TABLE_NAME = "steam_player_wishlists_state_staging"

VALID_PROFILE_FILTERS = frozenset(
    {"public_profiles", "confirmed_games_public", "unchecked_all", "all"}
)

_MIN_VALID_UNIX_TS = 946_684_800  # 2000-01-01T00:00:00Z
_MAX_VALID_UNIX_TS = 4_102_444_800  # 2100-01-01T00:00:00Z


@dataclass(frozen=True)
class WishlistObservation:
    """Single player's `GetWishlist` result bundled with its UTC capture timestamp."""

    result: WishlistResult
    snapshot_at: datetime


@dataclass(frozen=True)
class WishlistFlushStats:
    """Summary metrics from one Parquet append + bucket-pruned `player_sync_state` MERGE."""

    players_flushed: int
    public_players: int
    public_empty_players: int
    private_players: int
    item_rows_appended: int
    buckets_touched: int
    sync_state_updated: int


_SNAPSHOTS_ARROW_SCHEMA = pa.schema(
    [
        pa.field("dt", pa.date32(), nullable=False),
        pa.field("snapshot_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("steamid", pa.string(), nullable=False),
        pa.field("steamid_bucket", pa.int64(), nullable=False),
        pa.field("appid", pa.int64(), nullable=False),
        pa.field("priority", pa.int64(), nullable=False),
        pa.field("date_added", pa.timestamp("us", tz="UTC"), nullable=True),
    ]
)

_SYNC_LOG_ARROW_SCHEMA = pa.schema(
    [
        pa.field("dt", pa.date32(), nullable=False),
        pa.field("snapshot_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("steamid", pa.string(), nullable=False),
        pa.field("steamid_bucket", pa.int64(), nullable=False),
        pa.field("is_public", pa.bool_(), nullable=False),
        pa.field("eresult", pa.int64(), nullable=False),
        pa.field("item_count", pa.int64(), nullable=False),
    ]
)

_SNAPSHOTS_BQ_SCHEMA = [
    bigquery.SchemaField("dt", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("steamid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("steamid_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("priority", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("date_added", "TIMESTAMP", mode="NULLABLE"),
]

_SYNC_LOG_BQ_SCHEMA = [
    bigquery.SchemaField("dt", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("steamid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("steamid_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("is_public", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("eresult", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("item_count", "INT64", mode="REQUIRED"),
]


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _opt_unix_to_utc(unix_ts: int | None) -> datetime | None:
    if unix_ts is None or unix_ts < _MIN_VALID_UNIX_TS or unix_ts > _MAX_VALID_UNIX_TS:
        return None
    return datetime.fromtimestamp(unix_ts, tz=timezone.utc)


def _to_parquet_buffer(table: pa.Table) -> io.BytesIO:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    return buf


def _dedupe_observations(observations: Sequence[WishlistObservation]) -> list[WishlistObservation]:
    """Keep the latest observation per `steamid` within a single flush batch."""
    by_id: dict[str, WishlistObservation] = {}
    for obs in observations:
        by_id[obs.result.steamid] = obs
    return list(by_id.values())


def observations_to_wishlist_snapshots_arrow_table(
    observations: Sequence[WishlistObservation],
) -> pa.Table:
    """Build explicitly typed PyArrow table for `steam_player_wishlists_snapshots`."""
    deduped_obs = _dedupe_observations(observations)
    rows: list[tuple[datetime, int, WishlistItemRecord]] = []
    for obs in deduped_obs:
        if not obs.result.is_public or not obs.result.items:
            continue
        snap_utc = _ensure_utc(obs.snapshot_at)
        bucket = compute_steamid_bucket(obs.result.steamid)
        by_appid: dict[int, WishlistItemRecord] = {}
        for item in obs.result.items:
            by_appid[item.appid] = item
        for item in by_appid.values():
            rows.append((snap_utc, bucket, item))

    return pa.table(
        {
            "dt": [snap.date() for snap, _, _ in rows],
            "snapshot_at": [snap for snap, _, _ in rows],
            "steamid": [item.steamid for _, _, item in rows],
            "steamid_bucket": [bucket for _, bucket, _ in rows],
            "appid": [item.appid for _, _, item in rows],
            "priority": [item.priority for _, _, item in rows],
            "date_added": [_opt_unix_to_utc(item.date_added_unix) for _, _, item in rows],
        },
        schema=_SNAPSHOTS_ARROW_SCHEMA,
    )


def observations_to_wishlist_sync_log_arrow_table(
    observations: Sequence[WishlistObservation],
) -> pa.Table:
    """Build explicitly typed PyArrow table for `steam_player_wishlists_sync_log` and state staging."""
    deduped = _dedupe_observations(observations)
    snaps = [_ensure_utc(obs.snapshot_at) for obs in deduped]
    return pa.table(
        {
            "dt": [snap.date() for snap in snaps],
            "snapshot_at": snaps,
            "steamid": [obs.result.steamid for obs in deduped],
            "steamid_bucket": [compute_steamid_bucket(obs.result.steamid) for obs in deduped],
            "is_public": [obs.result.is_public for obs in deduped],
            "eresult": [obs.result.eresult for obs in deduped],
            "item_count": [obs.result.item_count for obs in deduped],
        },
        schema=_SYNC_LOG_ARROW_SCHEMA,
    )


def build_wishlist_state_merge_sql(
    sync_state_table_id: str,
    state_staging_id: str,
    buckets: Sequence[int] | None = None,
) -> str:
    """Bucket-pruned MERGE updating wishlist & Game Details visibility columns in `player_sync_state`.

    - Public (`S.is_public = TRUE`, including empty wishlists with `X-eresult = 1`):
      sets `found_in_api = TRUE`, `is_profile_public = TRUE`, `owned_games_public = TRUE`,
      and `wishlist_synced_at = S.snapshot_at` (never touches `owned_games_synced_at`).
    - Private (`S.is_public = FALSE`, `X-eresult = 15`):
      sets `owned_games_public = FALSE` and `wishlist_synced_at = S.snapshot_at`,
      preserving existing `found_in_api` and `is_profile_public`.
    """
    bucket_filter = _format_bucket_filter("T", buckets)
    return f"""
    MERGE `{sync_state_table_id}` AS T
    USING `{state_staging_id}` AS S
    ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid{bucket_filter}
    WHEN MATCHED THEN
        UPDATE SET
            found_in_api = IF(S.is_public, TRUE, T.found_in_api),
            is_profile_public = IF(S.is_public, TRUE, T.is_profile_public),
            owned_games_public = S.is_public,
            wishlist_synced_at = S.snapshot_at,
            updated_at = S.snapshot_at
    WHEN NOT MATCHED THEN
        INSERT (
            steamid,
            steamid_bucket,
            first_source,
            sources,
            review_count,
            last_review_at,
            found_in_api,
            is_profile_public,
            owned_games_public,
            friends_public,
            last_played_at,
            summary_synced_at,
            owned_games_synced_at,
            friends_synced_at,
            wishlist_synced_at,
            first_seen_at,
            updated_at
        )
        VALUES (
            S.steamid,
            S.steamid_bucket,
            'direct',
            ['direct'],
            0,
            NULL,
            IF(S.is_public, TRUE, NULL),
            IF(S.is_public, TRUE, NULL),
            S.is_public,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            S.snapshot_at,
            S.snapshot_at,
            S.snapshot_at
        )
    """


def _profile_filter_clauses(profile_filter: str) -> list[str]:
    if profile_filter not in VALID_PROFILE_FILTERS:
        raise ValueError(
            f"Unsupported profile_filter={profile_filter!r}; expected one of {sorted(VALID_PROFILE_FILTERS)}"
        )
    if profile_filter == "confirmed_games_public":
        return ["is_profile_public = TRUE", "owned_games_public = TRUE"]
    if profile_filter == "public_profiles":
        return [
            "is_profile_public = TRUE",
            "(owned_games_public IS NULL OR owned_games_public = TRUE)",
        ]
    if profile_filter == "unchecked_all":
        return [
            "(found_in_api IS NULL OR found_in_api = TRUE)",
            "(is_profile_public IS NULL OR is_profile_public = TRUE)",
            "(owned_games_public IS NULL OR owned_games_public = TRUE)",
        ]
    return []


class BigQueryWishlistStore:
    """Manages BigQuery tables and persistence for Steam player wishlist snapshots."""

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
    def sync_state_table_id(self) -> str:
        return f"{self.dataset_id}.{PLAYER_SYNC_STATE_TABLE_NAME}"

    @property
    def snapshots_table_id(self) -> str:
        return f"{self.dataset_id}.{WISHLIST_SNAPSHOTS_TABLE_NAME}"

    @property
    def sync_log_table_id(self) -> str:
        return f"{self.dataset_id}.{WISHLIST_SYNC_LOG_TABLE_NAME}"

    @property
    def state_staging_table_id(self) -> str:
        return f"{self.staging_dataset_id}.{WISHLIST_STATE_STAGING_TABLE_NAME}"

    def ensure_tables(self) -> None:
        """Create wishlist snapshot/log/staging tables and ensure `wishlist_synced_at` exists on `player_sync_state`."""
        dataset_ref = bigquery.Dataset(self.dataset_id)
        dataset_ref.location = self._location
        self._client.create_dataset(dataset_ref, exists_ok=True)
        if self.staging_dataset_id != self.dataset_id:
            staging_dataset_ref = bigquery.Dataset(self.staging_dataset_id)
            staging_dataset_ref.location = self._location
            self._client.create_dataset(staging_dataset_ref, exists_ok=True)

        snapshots_tbl = bigquery.Table(self.snapshots_table_id, schema=_SNAPSHOTS_BQ_SCHEMA)
        snapshots_tbl.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="dt",
        )
        snapshots_tbl.clustering_fields = ["steamid", "appid"]
        self._client.create_table(snapshots_tbl, exists_ok=True)

        sync_log_tbl = bigquery.Table(self.sync_log_table_id, schema=_SYNC_LOG_BQ_SCHEMA)
        sync_log_tbl.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="dt",
        )
        sync_log_tbl.clustering_fields = ["steamid"]
        self._client.create_table(sync_log_tbl, exists_ok=True)

        self._client.create_table(
            bigquery.Table(self.state_staging_table_id, schema=_SYNC_LOG_BQ_SCHEMA),
            exists_ok=True,
        )

        # Guard against leftover partition expiration silently deleting historical snapshots.
        for t_id in (self.snapshots_table_id, self.sync_log_table_id):
            live_tbl = self._client.get_table(t_id)
            tp = getattr(live_tbl, "time_partitioning", None)
            if tp is not None and getattr(tp, "expiration_ms", None) is not None:
                raise RuntimeError(
                    f"Table {t_id} has partition expiration_ms={tp.expiration_ms}! "
                    f"Run `ALTER TABLE `{t_id}` SET OPTIONS (partition_expiration_days = NULL)` "
                    "before ingesting snapshots."
                )

        # Safe, idempotent additive migration on existing `player_sync_state`.
        self._client.query(
            f"ALTER TABLE `{self.sync_state_table_id}` "
            "ADD COLUMN IF NOT EXISTS wishlist_synced_at TIMESTAMP",
            location=self._location,
        ).result()

        logger.info("Verified BigQuery wishlist tables and player_sync_state.wishlist_synced_at in %s", self.dataset_id)

    def fetch_panel_player_ids(
        self,
        *,
        limit: int = 10_000,
        bucket_min: int = 0,
        bucket_max: int = 49,
        active_days: int | None = 90,
        refresh_stale_days: int = 14,
        profile_filter: str = "public_profiles",
    ) -> list[str]:
        """Fetch due panel players in `[bucket_min, bucket_max]`: unsynced first, then stale public."""
        if not (0 <= bucket_min <= bucket_max < NUM_STEAMID_BUCKETS):
            raise ValueError(f"Bucket range must satisfy 0 <= bucket_min <= bucket_max < {NUM_STEAMID_BUCKETS}")
        if refresh_stale_days < 1:
            raise ValueError("refresh_stale_days must be >= 1")

        params: list[bigquery.ScalarQueryParameter] = [
            bigquery.ScalarQueryParameter("bucket_min", "INT64", int(bucket_min)),
            bigquery.ScalarQueryParameter("bucket_max", "INT64", int(bucket_max)),
            bigquery.ScalarQueryParameter("refresh_stale_days", "INT64", int(refresh_stale_days)),
            bigquery.ScalarQueryParameter("limit", "INT64", int(limit)),
        ]
        if active_days is not None and active_days > 0:
            enrollment_clause = (
                "(wishlist_synced_at IS NULL "
                "AND last_review_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @active_days DAY))"
            )
            params.append(bigquery.ScalarQueryParameter("active_days", "INT64", int(active_days)))
        else:
            enrollment_clause = "wishlist_synced_at IS NULL"

        revisit_clause = (
            "(owned_games_public = TRUE "
            "AND wishlist_synced_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @refresh_stale_days DAY))"
        )
        where_clauses = [
            "steamid_bucket BETWEEN @bucket_min AND @bucket_max",
            *_profile_filter_clauses(profile_filter),
            f"({enrollment_clause} OR {revisit_clause})",
        ]

        sql = f"""
        SELECT steamid
        FROM `{self.sync_state_table_id}`
        WHERE {' AND '.join(where_clauses)}
        ORDER BY steamid_bucket ASC, wishlist_synced_at ASC NULLS FIRST, last_review_at DESC NULLS LAST, steamid ASC
        LIMIT @limit
        """
        job_config = bigquery.QueryJobConfig(query_parameters=params)
        rows = self._client.query(sql, job_config=job_config, location=self._location).result()
        return [str(r["steamid"]) for r in rows]

    def fetch_sweep_player_ids(
        self,
        *,
        limit: int = 10_000,
        exclude_bucket_min: int | None = 0,
        exclude_bucket_max: int | None = 49,
        active_days: int | None = 90,
        profile_filter: str = "public_profiles",
    ) -> list[str]:
        """Fetch unsynced players outside the panel for background sweep."""
        where_clauses = [
            *_profile_filter_clauses(profile_filter),
            "wishlist_synced_at IS NULL",
        ]
        params: list[bigquery.ScalarQueryParameter] = [
            bigquery.ScalarQueryParameter("limit", "INT64", int(limit)),
        ]
        if exclude_bucket_min is not None and exclude_bucket_max is not None:
            where_clauses.append("NOT (steamid_bucket BETWEEN @ex_min AND @ex_max)")
            params.append(bigquery.ScalarQueryParameter("ex_min", "INT64", int(exclude_bucket_min)))
            params.append(bigquery.ScalarQueryParameter("ex_max", "INT64", int(exclude_bucket_max)))
        if active_days is not None and active_days > 0:
            where_clauses.append(
                "last_review_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @active_days DAY)"
            )
            params.append(bigquery.ScalarQueryParameter("active_days", "INT64", int(active_days)))

        sql = f"""
        SELECT steamid
        FROM `{self.sync_state_table_id}`
        WHERE {' AND '.join(where_clauses)}
        ORDER BY steamid_bucket ASC, last_review_at DESC NULLS LAST, steamid ASC
        LIMIT @limit
        """
        job_config = bigquery.QueryJobConfig(query_parameters=params)
        rows = self._client.query(sql, job_config=job_config, location=self._location).result()
        return [str(r["steamid"]) for r in rows]

    def flush_wishlist_batch(
        self,
        observations: Sequence[WishlistObservation],
    ) -> WishlistFlushStats:
        """Append wishlist snapshots + sync log (0 bytes scanned), then bucket-pruned MERGE into `player_sync_state`."""
        deduped = _dedupe_observations(observations)
        if not deduped:
            return WishlistFlushStats(0, 0, 0, 0, 0, 0, 0)

        buckets = sorted({compute_steamid_bucket(obs.result.steamid) for obs in deduped})
        public_count = sum(1 for obs in deduped if obs.result.is_public)
        public_empty_count = sum(
            1 for obs in deduped if obs.result.is_public and obs.result.item_count == 0
        )
        private_count = len(deduped) - public_count

        # 1. Zero-scan WRITE_APPEND of wishlisted item rows into `steam_player_wishlists_snapshots`.
        snap_table = observations_to_wishlist_snapshots_arrow_table(deduped)
        item_rows_appended = snap_table.num_rows
        if item_rows_appended > 0:
            snap_buf = _to_parquet_buffer(snap_table)
            snap_job = self._client.load_table_from_file(
                snap_buf,
                self.snapshots_table_id,
                job_config=bigquery.LoadJobConfig(
                    source_format=bigquery.SourceFormat.PARQUET,
                    write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
                    schema=_SNAPSHOTS_BQ_SCHEMA,
                ),
                location=self._location,
            )
            snap_job.result()

        # 2. Zero-scan WRITE_APPEND of player observation headers into `steam_player_wishlists_sync_log`.
        log_table = observations_to_wishlist_sync_log_arrow_table(deduped)
        log_bytes = _to_parquet_buffer(log_table).getvalue()
        log_job = self._client.load_table_from_file(
            io.BytesIO(log_bytes),
            self.sync_log_table_id,
            job_config=bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.PARQUET,
                write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
                schema=_SYNC_LOG_BQ_SCHEMA,
            ),
            location=self._location,
        )
        log_job.result()

        # 3. Stage observation headers and bucket-pruned MERGE into `player_sync_state`.
        stage_job = self._client.load_table_from_file(
            io.BytesIO(log_bytes),
            self.state_staging_table_id,
            job_config=bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.PARQUET,
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                schema=_SYNC_LOG_BQ_SCHEMA,
            ),
            location=self._location,
        )
        stage_job.result()

        merge_job = self._client.query(
            build_wishlist_state_merge_sql(
                self.sync_state_table_id,
                self.state_staging_table_id,
                buckets=buckets,
            ),
            location=self._location,
        )
        merge_job.result()
        sync_state_updated = int(merge_job.num_dml_affected_rows or 0)

        return WishlistFlushStats(
            players_flushed=len(deduped),
            public_players=public_count,
            public_empty_players=public_empty_count,
            private_players=private_count,
            item_rows_appended=item_rows_appended,
            buckets_touched=len(buckets),
            sync_state_updated=sync_state_updated,
        )
