"""BigQuery storage layer for Steam player owned-games snapshots and observation logs.

Tables managed inside `{project}.{dataset}`:
  - `steam_player_games_snapshots`     — Flat append-only dated library snapshots, 1 row per
                                         `(steamid, appid, snapshot_at)` (DAY-partitioned by `dt`,
                                         clustered by `steamid, appid`). Pure `WRITE_APPEND`
                                         (0 query bytes scanned on ingest).
  - `steam_player_games_sync_log`      — Append-only observation header, 1 row per player check
                                         (DAY-partitioned by `dt`, clustered by `steamid`),
                                         capturing exact observation dates even for 0-game or
                                         newly-private libraries.
  - `steam_player_games_state_staging` — Ephemeral `WRITE_TRUNCATE` staging table used to
                                         bucket-pruned `MERGE` `owned_games_public`,
                                         `owned_games_synced_at`, and `last_played_at` back into
                                         `player_sync_state`.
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
from .players import OwnedGameRecord, OwnedGamesResult

logger = logging.getLogger(__name__)

OWNED_GAMES_SNAPSHOTS_TABLE_NAME = "steam_player_games_snapshots"
OWNED_GAMES_SYNC_LOG_TABLE_NAME = "steam_player_games_sync_log"
OWNED_GAMES_STATE_STAGING_TABLE_NAME = "steam_player_games_state_staging"

_MIN_VALID_UNIX_TS = 946_684_800  # 2000-01-01T00:00:00Z
_MAX_VALID_UNIX_TS = 4_102_444_800  # 2100-01-01T00:00:00Z


@dataclass(frozen=True)
class OwnedGamesObservation:
    """Single player's `GetOwnedGames` result bundled with its UTC capture timestamp."""

    result: OwnedGamesResult
    snapshot_at: datetime


@dataclass(frozen=True)
class OwnedGamesFlushStats:
    """Summary metrics from one Parquet append + bucket-pruned `player_sync_state` MERGE."""

    players_flushed: int
    public_players: int
    private_players: int
    game_rows_appended: int
    buckets_touched: int
    sync_state_updated: int


_SNAPSHOTS_ARROW_SCHEMA = pa.schema(
    [
        pa.field("dt", pa.date32(), nullable=False),
        pa.field("snapshot_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("steamid", pa.string(), nullable=False),
        pa.field("steamid_bucket", pa.int64(), nullable=False),
        pa.field("appid", pa.int64(), nullable=False),
        pa.field("playtime_forever", pa.int64(), nullable=False),
        pa.field("playtime_2weeks", pa.int64(), nullable=True),
        pa.field("playtime_windows_forever", pa.int64(), nullable=False),
        pa.field("playtime_mac_forever", pa.int64(), nullable=False),
        pa.field("playtime_linux_forever", pa.int64(), nullable=False),
        pa.field("playtime_deck_forever", pa.int64(), nullable=False),
        pa.field("rtime_last_played", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("playtime_disconnected", pa.int64(), nullable=False),
    ]
)

_SYNC_LOG_ARROW_SCHEMA = pa.schema(
    [
        pa.field("dt", pa.date32(), nullable=False),
        pa.field("snapshot_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("steamid", pa.string(), nullable=False),
        pa.field("steamid_bucket", pa.int64(), nullable=False),
        pa.field("is_public", pa.bool_(), nullable=False),
        pa.field("game_count", pa.int64(), nullable=False),
        pa.field("last_played_at", pa.timestamp("us", tz="UTC"), nullable=True),
    ]
)

_SNAPSHOTS_BQ_SCHEMA = [
    bigquery.SchemaField("dt", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("steamid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("steamid_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("playtime_forever", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("playtime_2weeks", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("playtime_windows_forever", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("playtime_mac_forever", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("playtime_linux_forever", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("playtime_deck_forever", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("rtime_last_played", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("playtime_disconnected", "INT64", mode="REQUIRED"),
]

_SYNC_LOG_BQ_SCHEMA = [
    bigquery.SchemaField("dt", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("steamid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("steamid_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("is_public", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("game_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("last_played_at", "TIMESTAMP", mode="NULLABLE"),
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


def _dedupe_observations(observations: Sequence[OwnedGamesObservation]) -> list[OwnedGamesObservation]:
    """Keep the latest observation per `steamid` within a single flush batch."""
    by_id: dict[str, OwnedGamesObservation] = {}
    for obs in observations:
        by_id[obs.result.steamid] = obs
    return list(by_id.values())


def _max_last_played(games: Sequence[OwnedGameRecord]) -> datetime | None:
    best_unix: int | None = None
    for g in games:
        ts = g.rtime_last_played_unix
        if ts is not None and _MIN_VALID_UNIX_TS <= ts <= _MAX_VALID_UNIX_TS:
            if best_unix is None or ts > best_unix:
                best_unix = ts
    return datetime.fromtimestamp(best_unix, tz=timezone.utc) if best_unix is not None else None


def observations_to_snapshots_arrow_table(observations: Sequence[OwnedGamesObservation]) -> pa.Table:
    """Build explicitly typed PyArrow table for `steam_player_games_snapshots`."""
    deduped_obs = _dedupe_observations(observations)
    # Dedupe (steamid, appid) within a single player's snapshot in case Steam repeats an entry.
    rows: list[tuple[datetime, int, OwnedGameRecord]] = []
    for obs in deduped_obs:
        if not obs.result.is_public or not obs.result.games:
            continue
        snap_utc = _ensure_utc(obs.snapshot_at)
        bucket = compute_steamid_bucket(obs.result.steamid)
        by_appid: dict[int, OwnedGameRecord] = {}
        for g in obs.result.games:
            by_appid[g.appid] = g
        for g in by_appid.values():
            rows.append((snap_utc, bucket, g))

    return pa.table(
        {
            "dt": [snap.date() for snap, _, _ in rows],
            "snapshot_at": [snap for snap, _, _ in rows],
            "steamid": [g.steamid for _, _, g in rows],
            "steamid_bucket": [bucket for _, bucket, _ in rows],
            "appid": [g.appid for _, _, g in rows],
            "playtime_forever": [g.playtime_forever for _, _, g in rows],
            "playtime_2weeks": [g.playtime_2weeks for _, _, g in rows],
            "playtime_windows_forever": [g.playtime_windows_forever for _, _, g in rows],
            "playtime_mac_forever": [g.playtime_mac_forever for _, _, g in rows],
            "playtime_linux_forever": [g.playtime_linux_forever for _, _, g in rows],
            "playtime_deck_forever": [g.playtime_deck_forever for _, _, g in rows],
            "rtime_last_played": [_opt_unix_to_utc(g.rtime_last_played_unix) for _, _, g in rows],
            "playtime_disconnected": [g.playtime_disconnected for _, _, g in rows],
        },
        schema=_SNAPSHOTS_ARROW_SCHEMA,
    )


def observations_to_sync_log_arrow_table(observations: Sequence[OwnedGamesObservation]) -> pa.Table:
    """Build explicitly typed PyArrow table for `steam_player_games_sync_log` and state staging."""
    deduped = _dedupe_observations(observations)
    snaps = [_ensure_utc(obs.snapshot_at) for obs in deduped]
    return pa.table(
        {
            "dt": [snap.date() for snap in snaps],
            "snapshot_at": snaps,
            "steamid": [obs.result.steamid for obs in deduped],
            "steamid_bucket": [compute_steamid_bucket(obs.result.steamid) for obs in deduped],
            "is_public": [obs.result.is_public for obs in deduped],
            "game_count": [obs.result.game_count for obs in deduped],
            "last_played_at": [
                _max_last_played(obs.result.games) if obs.result.is_public else None
                for obs in deduped
            ],
        },
        schema=_SYNC_LOG_ARROW_SCHEMA,
    )


def build_owned_games_state_merge_sql(
    sync_state_table_id: str,
    state_staging_id: str,
    buckets: Sequence[int] | None = None,
) -> str:
    """Bucket-pruned MERGE updating owned-games sync columns in `player_sync_state`."""
    bucket_filter = _format_bucket_filter("T", buckets)
    return f"""
    MERGE `{sync_state_table_id}` AS T
    USING `{state_staging_id}` AS S
    ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid{bucket_filter}
    WHEN MATCHED THEN
        UPDATE SET
            owned_games_public = S.is_public,
            owned_games_synced_at = S.snapshot_at,
            last_played_at = COALESCE(S.last_played_at, T.last_played_at),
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
            TRUE,
            S.is_public,
            S.is_public,
            NULL,
            S.last_played_at,
            NULL,
            S.snapshot_at,
            NULL,
            S.snapshot_at,
            S.snapshot_at
        )
    """


class BigQueryOwnedGamesStore:
    """Manages BigQuery tables and persistence for Steam player owned-games snapshots."""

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
        return f"{self.dataset_id}.{OWNED_GAMES_SNAPSHOTS_TABLE_NAME}"

    @property
    def sync_log_table_id(self) -> str:
        return f"{self.dataset_id}.{OWNED_GAMES_SYNC_LOG_TABLE_NAME}"

    @property
    def state_staging_table_id(self) -> str:
        return f"{self.staging_dataset_id}.{OWNED_GAMES_STATE_STAGING_TABLE_NAME}"

    def ensure_tables(self) -> None:
        """Create owned-games snapshot, sync-log, and state-staging tables if missing."""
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

        logger.info("Verified BigQuery owned-games tables in %s", self.dataset_id)

    def fetch_panel_player_ids(
        self,
        *,
        limit: int = 10_000,
        bucket_min: int = 0,
        bucket_max: int = 49,
        active_days: int | None = 90,
        refresh_stale_days: int = 14,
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
                "(owned_games_synced_at IS NULL "
                "AND last_review_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @active_days DAY))"
            )
            params.append(bigquery.ScalarQueryParameter("active_days", "INT64", int(active_days)))
        else:
            enrollment_clause = "owned_games_synced_at IS NULL"

        revisit_clause = (
            "(owned_games_public = TRUE "
            "AND owned_games_synced_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @refresh_stale_days DAY))"
        )
        where_clauses = [
            "steamid_bucket BETWEEN @bucket_min AND @bucket_max",
            "is_profile_public = TRUE",
            "(owned_games_public IS NULL OR owned_games_public = TRUE)",
            f"({enrollment_clause} OR {revisit_clause})",
        ]

        sql = f"""
        SELECT steamid
        FROM `{self.sync_state_table_id}`
        WHERE {' AND '.join(where_clauses)}
        ORDER BY steamid_bucket ASC, owned_games_synced_at ASC NULLS FIRST, last_review_at DESC NULLS LAST, steamid ASC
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
    ) -> list[str]:
        """Fetch unsynced public players outside the panel for one-time background sweep."""
        where_clauses = [
            "is_profile_public = TRUE",
            "(owned_games_public IS NULL OR owned_games_public = TRUE)",
            "owned_games_synced_at IS NULL",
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

    def flush_owned_games_batch(
        self,
        observations: Sequence[OwnedGamesObservation],
    ) -> OwnedGamesFlushStats:
        """Append snapshots + sync log (0 bytes scanned), then bucket-pruned MERGE into `player_sync_state`."""
        deduped = _dedupe_observations(observations)
        if not deduped:
            return OwnedGamesFlushStats(0, 0, 0, 0, 0, 0)

        buckets = sorted({compute_steamid_bucket(obs.result.steamid) for obs in deduped})
        public_count = sum(1 for obs in deduped if obs.result.is_public)
        private_count = len(deduped) - public_count

        # 1. Zero-scan WRITE_APPEND of all owned-game rows into `steam_player_games_snapshots`.
        snap_table = observations_to_snapshots_arrow_table(deduped)
        game_rows_appended = snap_table.num_rows
        if game_rows_appended > 0:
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

        # 2. Zero-scan WRITE_APPEND of player observation headers into `steam_player_games_sync_log`.
        log_table = observations_to_sync_log_arrow_table(deduped)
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

        # 3. Stage the same observation headers and bucket-pruned MERGE into `player_sync_state`.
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
            build_owned_games_state_merge_sql(
                self.sync_state_table_id,
                self.state_staging_table_id,
                buckets=buckets,
            ),
            location=self._location,
        )
        merge_job.result()
        sync_state_updated = int(merge_job.num_dml_affected_rows or 0)

        return OwnedGamesFlushStats(
            players_flushed=len(deduped),
            public_players=public_count,
            private_players=private_count,
            game_rows_appended=game_rows_appended,
            buckets_touched=len(buckets),
            sync_state_updated=sync_state_updated,
        )
