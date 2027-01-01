"""BigQuery storage layer for Steam player sync state, summaries, history, and friends.

Tables managed inside `{project}.{dataset}`:
  - `player_sync_state`            — Master player discovery registry & per-endpoint sync queue
                                     (integer range-partitioned by `steamid_bucket` 0..999,
                                     clustered by `steamid`). Seeded via BigQuery MERGE from
                                     `steam_reviews` (`first_source='review'`) and
                                     `steam_player_friends` (`first_source='friend'`).
  - `steam_players`                — Latest fetched player profile summary per `steamid`
                                     (range-partitioned by `steamid_bucket` 0..999,
                                     clustered by `steamid`).
  - `steam_players_staging`        — Ephemeral Parquet batch load staging table (`WRITE_TRUNCATE`).
  - `steam_players_history`        — Append-only visibility/profile change log
                                     (DAY-partitioned by `snapshot_at`, clustered by `steamid`).
  - `steam_player_friends`         — Directed friend edges (`steamid -> friend_steamid`,
                                     range-partitioned by `steamid_bucket` 0..999,
                                     clustered by `steamid, friend_steamid`).
  - `steam_player_friends_staging` — Ephemeral Parquet staging table for friend batch merges.
"""

from __future__ import annotations

import hashlib
import io
import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Sequence

import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import bigquery

from .bq_reviews_store import REVIEWS_TABLE_NAME
from .players import FriendListResult, FriendRecord, PlayerSummaryRecord

logger = logging.getLogger(__name__)

PLAYER_SYNC_STATE_TABLE_NAME = "player_sync_state"
PLAYERS_TABLE_NAME = "steam_players"
PLAYERS_STAGING_TABLE_NAME = "steam_players_staging"
PLAYERS_HISTORY_TABLE_NAME = "steam_players_history"
PLAYER_FRIENDS_TABLE_NAME = "steam_player_friends"
PLAYER_FRIENDS_STAGING_TABLE_NAME = "steam_player_friends_staging"
PLAYER_FRIENDS_STATE_STAGING_TABLE_NAME = "steam_player_friends_state_staging"

NUM_STEAMID_BUCKETS = 1000
_MIN_VALID_UNIX_TS = 946_684_800  # 2000-01-01T00:00:00Z
_MAX_VALID_UNIX_TS = 4_102_444_800  # 2100-01-01T00:00:00Z


def _sanitize_utf8(val: str | None) -> str | None:
    """Replace unpaired UTF-16 surrogates so JSON/Parquet UTF-8 encoding never crashes."""
    if val is None:
        return None
    return val.encode("utf-8", errors="replace").decode("utf-8")


def compute_steamid_bucket(steamid: str) -> int:
    """Deterministic partition bucket `0..999` matching BigQuery `MOD(SAFE_CAST(steamid AS INT64), 1000)`."""
    try:
        return abs(int(str(steamid).strip())) % NUM_STEAMID_BUCKETS
    except ValueError:
        return 0


def _bucket_range_partitioning() -> bigquery.RangePartitioning:
    return bigquery.RangePartitioning(
        field="steamid_bucket",
        range_=bigquery.PartitionRange(start=0, end=NUM_STEAMID_BUCKETS, interval=1),
    )


def _format_bucket_filter(alias: str, buckets: Sequence[int] | None) -> str:
    if not buckets:
        return ""
    unique = sorted({int(b) for b in buckets})
    if len(unique) > 200:
        return ""
    if len(unique) == 1:
        return f" AND {alias}.steamid_bucket = {unique[0]}"
    joined = ", ".join(str(b) for b in unique)
    return f" AND {alias}.steamid_bucket IN ({joined})"


@dataclass(frozen=True)
class PlayerSnapshotRow:
    """Normalized row ready for `steam_players_staging` (covers both found and missing Steam IDs)."""

    steamid: str
    steamid_bucket: int
    found_in_api: bool
    community_visibility_state: int | None
    is_profile_public: bool
    profile_state: int | None
    persona_name: str | None
    profile_url: str | None
    avatar_hash: str | None
    persona_state: int | None
    comment_permission: int | None
    real_name: str | None
    primary_clan_id: str | None
    time_created_unix: int | None
    last_logoff_unix: int | None
    loc_country_code: str | None
    loc_state_code: str | None
    loc_city_id: int | None
    profile_hash: str


@dataclass(frozen=True)
class PlayersFlushStats:
    """Summary metrics from one Parquet load -> history append -> MERGE -> sync_state update."""

    staged_rows: int
    buckets_touched: int
    history_rows_inserted: int
    players_merged: int
    sync_state_updated: int


@dataclass(frozen=True)
class FriendsFlushStats:
    """Summary metrics from one friend-edges Parquet load -> MERGE flush."""

    staged_rows: int
    buckets_touched: int
    friends_merged: int


@dataclass(frozen=True)
class FriendsSyncFlushStats:
    """Summary metrics from flushing `GetFriendList` edges + `player_sync_state` updates."""

    players_flushed: int
    public_players: int
    private_players: int
    friend_edges_merged: int
    buckets_touched: int
    sync_state_updated: int


def compute_profile_hash(
    *,
    found_in_api: bool,
    community_visibility_state: int | None,
    is_profile_public: bool,
    persona_name: str | None,
    comment_permission: int | None,
    primary_clan_id: str | None,
    loc_country_code: str | None,
    loc_state_code: str | None,
    loc_city_id: int | None,
) -> str:
    """Hash stable visibility & profile fields (excluding noisy online/logoff status)."""
    payload = {
        "found_in_api": found_in_api,
        "community_visibility_state": community_visibility_state,
        "is_profile_public": is_profile_public,
        "persona_name": _sanitize_utf8(persona_name),
        "comment_permission": comment_permission,
        "primary_clan_id": _sanitize_utf8(primary_clan_id),
        "loc_country_code": _sanitize_utf8(loc_country_code),
        "loc_state_code": _sanitize_utf8(loc_state_code),
        "loc_city_id": loc_city_id,
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def snapshot_from_summary(rec: PlayerSummaryRecord) -> PlayerSnapshotRow:
    """Build a staging row from a `PlayerSummaryRecord` returned by Steam."""
    return PlayerSnapshotRow(
        steamid=rec.steamid,
        steamid_bucket=compute_steamid_bucket(rec.steamid),
        found_in_api=True,
        community_visibility_state=rec.community_visibility_state,
        is_profile_public=rec.is_profile_public,
        profile_state=rec.profile_state,
        persona_name=rec.persona_name,
        profile_url=rec.profile_url,
        avatar_hash=rec.avatar_hash,
        persona_state=rec.persona_state,
        comment_permission=rec.comment_permission,
        real_name=rec.real_name,
        primary_clan_id=rec.primary_clan_id,
        time_created_unix=rec.time_created_unix,
        last_logoff_unix=rec.last_logoff_unix,
        loc_country_code=rec.loc_country_code,
        loc_state_code=rec.loc_state_code,
        loc_city_id=rec.loc_city_id,
        profile_hash=compute_profile_hash(
            found_in_api=True,
            community_visibility_state=rec.community_visibility_state,
            is_profile_public=rec.is_profile_public,
            persona_name=rec.persona_name,
            comment_permission=rec.comment_permission,
            primary_clan_id=rec.primary_clan_id,
            loc_country_code=rec.loc_country_code,
            loc_state_code=rec.loc_state_code,
            loc_city_id=rec.loc_city_id,
        ),
    )


def snapshot_for_missing_player(steamid: str) -> PlayerSnapshotRow:
    """Build a tombstone staging row when Steam omits a requested Steam ID."""
    sid = str(steamid).strip()
    return PlayerSnapshotRow(
        steamid=sid,
        steamid_bucket=compute_steamid_bucket(sid),
        found_in_api=False,
        community_visibility_state=None,
        is_profile_public=False,
        profile_state=None,
        persona_name=None,
        profile_url=None,
        avatar_hash=None,
        persona_state=None,
        comment_permission=None,
        real_name=None,
        primary_clan_id=None,
        time_created_unix=None,
        last_logoff_unix=None,
        loc_country_code=None,
        loc_state_code=None,
        loc_city_id=None,
        profile_hash=compute_profile_hash(
            found_in_api=False,
            community_visibility_state=None,
            is_profile_public=False,
            persona_name=None,
            comment_permission=None,
            primary_clan_id=None,
            loc_country_code=None,
            loc_state_code=None,
            loc_city_id=None,
        ),
    )


_PLAYERS_STAGING_ARROW_SCHEMA = pa.schema(
    [
        pa.field("steamid", pa.string(), nullable=False),
        pa.field("steamid_bucket", pa.int64(), nullable=False),
        pa.field("found_in_api", pa.bool_(), nullable=False),
        pa.field("community_visibility_state", pa.int64(), nullable=True),
        pa.field("is_profile_public", pa.bool_(), nullable=False),
        pa.field("profile_state", pa.int64(), nullable=True),
        pa.field("persona_name", pa.string(), nullable=True),
        pa.field("profile_url", pa.string(), nullable=True),
        pa.field("avatar_hash", pa.string(), nullable=True),
        pa.field("persona_state", pa.int64(), nullable=True),
        pa.field("comment_permission", pa.int64(), nullable=True),
        pa.field("real_name", pa.string(), nullable=True),
        pa.field("primary_clan_id", pa.string(), nullable=True),
        pa.field("time_created", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("last_logoff", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("loc_country_code", pa.string(), nullable=True),
        pa.field("loc_state_code", pa.string(), nullable=True),
        pa.field("loc_city_id", pa.int64(), nullable=True),
        pa.field("profile_hash", pa.string(), nullable=False),
        pa.field("synced_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

_FRIENDS_STAGING_ARROW_SCHEMA = pa.schema(
    [
        pa.field("steamid", pa.string(), nullable=False),
        pa.field("steamid_bucket", pa.int64(), nullable=False),
        pa.field("friend_steamid", pa.string(), nullable=False),
        pa.field("relationship", pa.string(), nullable=False),
        pa.field("friend_since", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("synced_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

_FRIENDS_STATE_STAGING_ARROW_SCHEMA = pa.schema(
    [
        pa.field("steamid", pa.string(), nullable=False),
        pa.field("steamid_bucket", pa.int64(), nullable=False),
        pa.field("friends_public", pa.bool_(), nullable=False),
        pa.field("synced_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

_PLAYER_SYNC_STATE_BQ_SCHEMA = [
    bigquery.SchemaField("steamid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("steamid_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("first_source", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("sources", "STRING", mode="REPEATED"),
    bigquery.SchemaField("review_count", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("last_review_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("found_in_api", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_profile_public", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("owned_games_public", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("friends_public", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("last_played_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("summary_synced_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("owned_games_synced_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("friends_synced_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("wishlist_synced_at", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

_PLAYERS_PAYLOAD_BQ_FIELDS = [
    bigquery.SchemaField("steamid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("steamid_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("found_in_api", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("community_visibility_state", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("is_profile_public", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("profile_state", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("persona_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("profile_url", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("avatar_hash", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("persona_state", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("comment_permission", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("real_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("primary_clan_id", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("time_created", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("last_logoff", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("loc_country_code", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("loc_state_code", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("loc_city_id", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("profile_hash", "STRING", mode="REQUIRED"),
]

_PLAYERS_STAGING_BQ_SCHEMA = [
    *_PLAYERS_PAYLOAD_BQ_FIELDS,
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
]

_PLAYERS_BQ_SCHEMA = [
    *_PLAYERS_PAYLOAD_BQ_FIELDS,
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("last_synced_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]

_PLAYERS_HISTORY_BQ_SCHEMA = [
    bigquery.SchemaField("steamid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("snapshot_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("change_type", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("found_in_api", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("prev_visibility_state", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("community_visibility_state", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("prev_is_profile_public", "BOOL", mode="NULLABLE"),
    bigquery.SchemaField("is_profile_public", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("persona_name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("loc_country_code", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("profile_hash", "STRING", mode="REQUIRED"),
]

_PLAYER_FRIENDS_STAGING_BQ_SCHEMA = [
    bigquery.SchemaField("steamid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("steamid_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("friend_steamid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("relationship", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("friend_since", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
]

_PLAYER_FRIENDS_BQ_SCHEMA = [
    bigquery.SchemaField("steamid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("steamid_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("friend_steamid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("relationship", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("friend_since", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("last_synced_at", "TIMESTAMP", mode="REQUIRED"),
]

_PLAYER_FRIENDS_STATE_STAGING_BQ_SCHEMA = [
    bigquery.SchemaField("steamid", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("steamid_bucket", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("friends_public", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
]

_NON_PK_PLAYER_COLUMNS = [
    f.name for f in _PLAYERS_PAYLOAD_BQ_FIELDS if f.name not in {"steamid", "steamid_bucket"}
]


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _unix_to_utc(ts: int | None) -> datetime | None:
    if ts is None or ts < _MIN_VALID_UNIX_TS or ts > _MAX_VALID_UNIX_TS:
        return None
    try:
        return datetime.fromtimestamp(ts, tz=timezone.utc)
    except (OverflowError, OSError, ValueError):
        return None


def _to_parquet_buffer(table: pa.Table) -> io.BytesIO:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    return buf


def players_to_arrow_table(
    rows: Sequence[PlayerSnapshotRow],
    synced_at: datetime,
) -> pa.Table:
    """Convert PlayerSnapshotRows into a typed PyArrow table (deduped by steamid)."""
    ts = _ensure_utc(synced_at)
    deduped = list({r.steamid: r for r in rows}.values())
    return pa.table(
        {
            "steamid": [r.steamid for r in deduped],
            "steamid_bucket": [r.steamid_bucket for r in deduped],
            "found_in_api": [r.found_in_api for r in deduped],
            "community_visibility_state": [r.community_visibility_state for r in deduped],
            "is_profile_public": [r.is_profile_public for r in deduped],
            "profile_state": [r.profile_state for r in deduped],
            "persona_name": [_sanitize_utf8(r.persona_name) for r in deduped],
            "profile_url": [_sanitize_utf8(r.profile_url) for r in deduped],
            "avatar_hash": [_sanitize_utf8(r.avatar_hash) for r in deduped],
            "persona_state": [r.persona_state for r in deduped],
            "comment_permission": [r.comment_permission for r in deduped],
            "real_name": [_sanitize_utf8(r.real_name) for r in deduped],
            "primary_clan_id": [_sanitize_utf8(r.primary_clan_id) for r in deduped],
            "time_created": [_unix_to_utc(r.time_created_unix) for r in deduped],
            "last_logoff": [_unix_to_utc(r.last_logoff_unix) for r in deduped],
            "loc_country_code": [_sanitize_utf8(r.loc_country_code) for r in deduped],
            "loc_state_code": [_sanitize_utf8(r.loc_state_code) for r in deduped],
            "loc_city_id": [r.loc_city_id for r in deduped],
            "profile_hash": [r.profile_hash for r in deduped],
            "synced_at": [ts] * len(deduped),
        },
        schema=_PLAYERS_STAGING_ARROW_SCHEMA,
    )


def friends_to_arrow_table(
    records: Sequence[FriendRecord],
    synced_at: datetime,
) -> pa.Table:
    """Convert FriendRecords into a typed PyArrow table (deduped by steamid, friend_steamid)."""
    ts = _ensure_utc(synced_at)
    deduped = list({(r.steamid, r.friend_steamid): r for r in records}.values())
    return pa.table(
        {
            "steamid": [r.steamid for r in deduped],
            "steamid_bucket": [compute_steamid_bucket(r.steamid) for r in deduped],
            "friend_steamid": [r.friend_steamid for r in deduped],
            "relationship": [r.relationship for r in deduped],
            "friend_since": [_unix_to_utc(r.friend_since_unix) for r in deduped],
            "synced_at": [ts] * len(deduped),
        },
        schema=_FRIENDS_STAGING_ARROW_SCHEMA,
    )


def friend_results_to_state_arrow_table(
    results: Sequence[FriendListResult],
    synced_at: datetime,
) -> pa.Table:
    """Convert FriendListResults into a typed PyArrow table for `player_sync_state` updates."""
    ts = _ensure_utc(synced_at)
    deduped = list({r.steamid: r for r in results}.values())
    return pa.table(
        {
            "steamid": [r.steamid for r in deduped],
            "steamid_bucket": [compute_steamid_bucket(r.steamid) for r in deduped],
            "friends_public": [r.is_public for r in deduped],
            "synced_at": [ts] * len(deduped),
        },
        schema=_FRIENDS_STATE_STAGING_ARROW_SCHEMA,
    )


def build_seed_from_reviews_sql(sync_state_table_id: str, reviews_table_id: str) -> str:
    """Idempotent MERGE seeding distinct `author_steamid`s, review counts, and `last_review_at`."""
    return f"""
    MERGE `{sync_state_table_id}` AS T
    USING (
        SELECT
            author_steamid AS steamid,
            COALESCE(MOD(ABS(SAFE_CAST(author_steamid AS INT64)), {NUM_STEAMID_BUCKETS}), 0) AS steamid_bucket,
            COUNT(*) AS review_count,
            MAX(timestamp_created) AS last_review_at
        FROM `{reviews_table_id}`
        WHERE author_steamid IS NOT NULL AND author_steamid != ''
        GROUP BY author_steamid
    ) AS S
    ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid
    WHEN MATCHED AND (
        T.review_count != S.review_count
        OR T.last_review_at IS DISTINCT FROM S.last_review_at
        OR NOT ('review' IN UNNEST(T.sources))
    ) THEN
        UPDATE SET
            review_count = S.review_count,
            last_review_at = S.last_review_at,
            sources = IF(
                'review' IN UNNEST(T.sources),
                T.sources,
                ARRAY_CONCAT(T.sources, ['review'])
            ),
            updated_at = CURRENT_TIMESTAMP()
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
            'review',
            ['review'],
            S.review_count,
            S.last_review_at,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            CURRENT_TIMESTAMP(),
            CURRENT_TIMESTAMP()
        )
    """


def build_seed_from_friends_sql(sync_state_table_id: str, friends_table_id: str) -> str:
    """Idempotent MERGE seeding distinct `friend_steamid`s from `steam_player_friends`."""
    return f"""
    MERGE `{sync_state_table_id}` AS T
    USING (
        SELECT DISTINCT
            friend_steamid AS steamid,
            COALESCE(MOD(ABS(SAFE_CAST(friend_steamid AS INT64)), {NUM_STEAMID_BUCKETS}), 0) AS steamid_bucket
        FROM `{friends_table_id}`
        WHERE friend_steamid IS NOT NULL AND friend_steamid != ''
    ) AS S
    ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid
    WHEN MATCHED AND NOT ('friend' IN UNNEST(T.sources)) THEN
        UPDATE SET
            sources = ARRAY_CONCAT(T.sources, ['friend']),
            updated_at = CURRENT_TIMESTAMP()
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
            'friend',
            ['friend'],
            0,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            NULL,
            CURRENT_TIMESTAMP(),
            CURRENT_TIMESTAMP()
        )
    """


def build_sync_state_update_from_staging_sql(
    sync_state_table_id: str,
    staging_table_id: str,
    *,
    buckets: Sequence[int] | None = None,
) -> str:
    """Update `player_sync_state` summary fields with partition pruning on `steamid_bucket`."""
    bucket_filter = _format_bucket_filter("T", buckets)
    return f"""
    MERGE `{sync_state_table_id}` AS T
    USING `{staging_table_id}` AS S
    ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid{bucket_filter}
    WHEN MATCHED THEN
        UPDATE SET
            found_in_api = S.found_in_api,
            is_profile_public = S.is_profile_public,
            summary_synced_at = S.synced_at,
            updated_at = S.synced_at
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
            S.found_in_api,
            S.is_profile_public,
            NULL,
            NULL,
            NULL,
            S.synced_at,
            NULL,
            NULL,
            S.synced_at,
            S.synced_at
        )
    """


def build_backfill_sync_state_from_players_sql(
    sync_state_table_id: str,
    players_table_id: str,
) -> str:
    """Sync already-fetched `steam_players` status/timestamps into `player_sync_state`."""
    return f"""
    MERGE `{sync_state_table_id}` AS T
    USING `{players_table_id}` AS S
    ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid
    WHEN MATCHED AND (
        T.summary_synced_at IS NULL
        OR T.summary_synced_at < S.last_synced_at
    ) THEN
        UPDATE SET
            found_in_api = S.found_in_api,
            is_profile_public = S.is_profile_public,
            summary_synced_at = S.last_synced_at,
            updated_at = CURRENT_TIMESTAMP()
    """


def build_players_history_insert_sql(
    history_table_id: str,
    players_table_id: str,
    staging_table_id: str,
    *,
    buckets: Sequence[int] | None = None,
) -> str:
    """Append history rows ONLY for new players or players whose profile_hash changed."""
    bucket_filter = _format_bucket_filter("T", buckets)
    return f"""
    INSERT INTO `{history_table_id}` (
        steamid,
        snapshot_at,
        change_type,
        found_in_api,
        prev_visibility_state,
        community_visibility_state,
        prev_is_profile_public,
        is_profile_public,
        persona_name,
        loc_country_code,
        profile_hash
    )
    SELECT
        S.steamid,
        S.synced_at AS snapshot_at,
        CASE
            WHEN T.steamid IS NULL THEN 'initial'
            WHEN T.is_profile_public = TRUE AND S.is_profile_public = FALSE THEN 'public_to_private'
            WHEN T.is_profile_public = FALSE AND S.is_profile_public = TRUE THEN 'private_to_public'
            ELSE 'profile_changed'
        END AS change_type,
        S.found_in_api,
        T.community_visibility_state AS prev_visibility_state,
        S.community_visibility_state,
        T.is_profile_public AS prev_is_profile_public,
        S.is_profile_public,
        S.persona_name,
        S.loc_country_code,
        S.profile_hash
    FROM `{staging_table_id}` AS S
    LEFT JOIN `{players_table_id}` AS T
      ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid{bucket_filter}
    WHERE T.steamid IS NULL
       OR T.profile_hash IS DISTINCT FROM S.profile_hash
    """


def build_players_merge_sql(
    players_table_id: str,
    staging_table_id: str,
    *,
    buckets: Sequence[int] | None = None,
) -> str:
    """Build partition-pruned idempotent MERGE SQL into `steam_players`."""
    bucket_filter = _format_bucket_filter("T", buckets)
    update_assignments = ",\n            ".join(
        [f"{col} = S.{col}" for col in _NON_PK_PLAYER_COLUMNS]
        + [
            "last_synced_at = S.synced_at",
            "updated_at = S.synced_at",
        ]
    )
    insert_cols = ",\n            ".join(
        [
            "steamid",
            "steamid_bucket",
            *_NON_PK_PLAYER_COLUMNS,
            "first_seen_at",
            "last_synced_at",
            "updated_at",
        ]
    )
    insert_vals = ",\n            ".join(
        [
            "S.steamid",
            "S.steamid_bucket",
            *[f"S.{col}" for col in _NON_PK_PLAYER_COLUMNS],
            "S.synced_at",
            "S.synced_at",
            "S.synced_at",
        ]
    )
    return f"""
    MERGE `{players_table_id}` AS T
    USING `{staging_table_id}` AS S
    ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid{bucket_filter}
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


def build_friends_merge_sql(
    friends_table_id: str,
    staging_table_id: str,
    *,
    buckets: Sequence[int] | None = None,
) -> str:
    """Build partition-pruned idempotent MERGE SQL into `steam_player_friends`."""
    bucket_filter = _format_bucket_filter("T", buckets)
    return f"""
    MERGE `{friends_table_id}` AS T
    USING `{staging_table_id}` AS S
    ON T.steamid_bucket = S.steamid_bucket
       AND T.steamid = S.steamid
       AND T.friend_steamid = S.friend_steamid{bucket_filter}
    WHEN MATCHED THEN
        UPDATE SET
            relationship = S.relationship,
            friend_since = COALESCE(S.friend_since, T.friend_since),
            last_synced_at = S.synced_at
    WHEN NOT MATCHED THEN
        INSERT (
            steamid,
            steamid_bucket,
            friend_steamid,
            relationship,
            friend_since,
            first_seen_at,
            last_synced_at
        )
        VALUES (
            S.steamid,
            S.steamid_bucket,
            S.friend_steamid,
            S.relationship,
            S.friend_since,
            S.synced_at,
            S.synced_at
        )
    """


def build_friends_sync_state_update_sql(
    sync_state_table_id: str,
    staging_table_id: str,
    *,
    buckets: Sequence[int] | None = None,
) -> str:
    """Build partition-pruned MERGE updating `friends_public` & `friends_synced_at`."""
    bucket_filter = _format_bucket_filter("T", buckets)
    return f"""
    MERGE `{sync_state_table_id}` AS T
    USING `{staging_table_id}` AS S
    ON T.steamid_bucket = S.steamid_bucket AND T.steamid = S.steamid{bucket_filter}
    WHEN MATCHED THEN
        UPDATE SET
            friends_public = S.friends_public,
            friends_synced_at = S.synced_at,
            updated_at = S.synced_at
    """


class BigQueryPlayersStore:
    """Manages BigQuery tables for player sync state, summaries, history, and friends."""

    def __init__(
        self,
        *,
        project_id: str,
        dataset: str,
        staging_dataset: str = "steam_staging",
        location: str = "US",
        client: bigquery.Client | None = None,
    ) -> None:
        self.project_id = project_id
        self.dataset = dataset
        self.staging_dataset = staging_dataset
        self.location = location
        self._client = client or bigquery.Client(project=project_id)

    @property
    def dataset_id(self) -> str:
        return f"{self.project_id}.{self.dataset}"

    @property
    def staging_dataset_id(self) -> str:
        return f"{self.project_id}.{self.staging_dataset}"

    @property
    def sync_state_table_id(self) -> str:
        return f"{self.dataset_id}.{PLAYER_SYNC_STATE_TABLE_NAME}"

    @property
    def players_table_id(self) -> str:
        return f"{self.dataset_id}.{PLAYERS_TABLE_NAME}"

    @property
    def staging_table_id(self) -> str:
        return f"{self.staging_dataset_id}.{PLAYERS_STAGING_TABLE_NAME}"

    @property
    def history_table_id(self) -> str:
        return f"{self.dataset_id}.{PLAYERS_HISTORY_TABLE_NAME}"

    @property
    def friends_table_id(self) -> str:
        return f"{self.dataset_id}.{PLAYER_FRIENDS_TABLE_NAME}"

    @property
    def friends_staging_table_id(self) -> str:
        return f"{self.staging_dataset_id}.{PLAYER_FRIENDS_STAGING_TABLE_NAME}"

    @property
    def friends_state_staging_table_id(self) -> str:
        return f"{self.staging_dataset_id}.{PLAYER_FRIENDS_STATE_STAGING_TABLE_NAME}"

    @property
    def reviews_table_id(self) -> str:
        return f"{self.dataset_id}.{REVIEWS_TABLE_NAME}"

    def ensure_tables(self) -> None:
        """Create dataset and all player-related tables with `steamid_bucket` range partitioning."""
        dataset_ref = bigquery.Dataset(self.dataset_id)
        dataset_ref.location = self.location
        self._client.create_dataset(dataset_ref, exists_ok=True)
        if self.staging_dataset_id != self.dataset_id:
            staging_dataset_ref = bigquery.Dataset(self.staging_dataset_id)
            staging_dataset_ref.location = self.location
            self._client.create_dataset(staging_dataset_ref, exists_ok=True)

        sync_state_table = bigquery.Table(
            self.sync_state_table_id,
            schema=_PLAYER_SYNC_STATE_BQ_SCHEMA,
        )
        sync_state_table.range_partitioning = _bucket_range_partitioning()
        sync_state_table.clustering_fields = ["steamid"]
        self._client.create_table(sync_state_table, exists_ok=True)

        players_table = bigquery.Table(self.players_table_id, schema=_PLAYERS_BQ_SCHEMA)
        players_table.range_partitioning = _bucket_range_partitioning()
        players_table.clustering_fields = ["steamid"]
        self._client.create_table(players_table, exists_ok=True)

        staging_table = bigquery.Table(self.staging_table_id, schema=_PLAYERS_STAGING_BQ_SCHEMA)
        self._client.create_table(staging_table, exists_ok=True)

        history_table = bigquery.Table(self.history_table_id, schema=_PLAYERS_HISTORY_BQ_SCHEMA)
        history_table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="snapshot_at",
        )
        history_table.clustering_fields = ["steamid"]
        self._client.create_table(history_table, exists_ok=True)

        friends_table = bigquery.Table(self.friends_table_id, schema=_PLAYER_FRIENDS_BQ_SCHEMA)
        friends_table.range_partitioning = _bucket_range_partitioning()
        friends_table.clustering_fields = ["steamid", "friend_steamid"]
        self._client.create_table(friends_table, exists_ok=True)

        friends_staging = bigquery.Table(
            self.friends_staging_table_id,
            schema=_PLAYER_FRIENDS_STAGING_BQ_SCHEMA,
        )
        self._client.create_table(friends_staging, exists_ok=True)

        friends_state_staging = bigquery.Table(
            self.friends_state_staging_table_id,
            schema=_PLAYER_FRIENDS_STATE_STAGING_BQ_SCHEMA,
        )
        self._client.create_table(friends_state_staging, exists_ok=True)

    def seed_from_reviews(self) -> int:
        """MERGE distinct review authors from `steam_reviews` into `player_sync_state`."""
        sql = build_seed_from_reviews_sql(self.sync_state_table_id, self.reviews_table_id)
        job = self._client.query(sql, location=self.location)
        job.result()
        affected = int(job.num_dml_affected_rows or 0)
        reconcile_sql = build_backfill_sync_state_from_players_sql(
            self.sync_state_table_id,
            self.players_table_id,
        )
        self._client.query(reconcile_sql, location=self.location).result()
        return affected

    def seed_from_friends(self) -> int:
        """MERGE distinct `friend_steamid`s from `steam_player_friends` into `player_sync_state`."""
        sql = build_seed_from_friends_sql(self.sync_state_table_id, self.friends_table_id)
        job = self._client.query(sql, location=self.location)
        job.result()
        affected = int(job.num_dml_affected_rows or 0)
        reconcile_sql = build_backfill_sync_state_from_players_sql(
            self.sync_state_table_id,
            self.players_table_id,
        )
        self._client.query(reconcile_sql, location=self.location).result()
        return affected

    def fetch_unsynced_player_ids(
        self,
        *,
        limit: int,
        min_reviews: int = 0,
        active_days: int | None = None,
        source: str | None = None,
        bucket: int | None = None,
        group_by_bucket: bool = False,
    ) -> list[str]:
        """Return unsynced players prioritized by most recent review (`last_review_at DESC`).

        Pass `group_by_bucket=True` (ideally paired with `active_days=90`) to cluster
        flushes into 1-2 `steamid_bucket` partitions at very large table sizes.
        """
        where_clauses = ["summary_synced_at IS NULL"]
        params: list[bigquery.ScalarQueryParameter] = [
            bigquery.ScalarQueryParameter("limit", "INT64", limit),
        ]
        if bucket is not None:
            where_clauses.append("steamid_bucket = @bucket")
            params.append(bigquery.ScalarQueryParameter("bucket", "INT64", bucket))
        if min_reviews > 0:
            where_clauses.append("review_count >= @min_reviews")
            params.append(bigquery.ScalarQueryParameter("min_reviews", "INT64", min_reviews))
        if active_days is not None:
            where_clauses.append(
                "last_review_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @active_days DAY)"
            )
            params.append(bigquery.ScalarQueryParameter("active_days", "INT64", active_days))
        if source:
            where_clauses.append("@source IN UNNEST(sources)")
            params.append(bigquery.ScalarQueryParameter("source", "STRING", source))

        order_clause = (
            "steamid_bucket ASC, last_review_at DESC NULLS LAST, steamid ASC"
            if group_by_bucket
            else "last_review_at DESC NULLS LAST, review_count DESC, steamid ASC"
        )
        sql = f"""
        SELECT steamid
        FROM `{self.sync_state_table_id}`
        WHERE {' AND '.join(where_clauses)}
        ORDER BY {order_clause}
        LIMIT @limit
        """
        job_config = bigquery.QueryJobConfig(query_parameters=params)
        rows = self._client.query(sql, job_config=job_config, location=self.location).result()
        return [str(row["steamid"]) for row in rows]

    def fetch_stale_player_ids(
        self,
        *,
        stale_days: int,
        limit: int,
        bucket: int | None = None,
    ) -> list[str]:
        """Return stale players grouped by `steamid_bucket` for partition-pruned refresh MERGEs."""
        where_clauses = [
            "summary_synced_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @stale_days DAY)"
        ]
        params: list[bigquery.ScalarQueryParameter] = [
            bigquery.ScalarQueryParameter("stale_days", "INT64", stale_days),
            bigquery.ScalarQueryParameter("limit", "INT64", limit),
        ]
        if bucket is not None:
            where_clauses.append("steamid_bucket = @bucket")
            params.append(bigquery.ScalarQueryParameter("bucket", "INT64", bucket))

        sql = f"""
        SELECT steamid
        FROM `{self.sync_state_table_id}`
        WHERE {' AND '.join(where_clauses)}
        ORDER BY steamid_bucket ASC, summary_synced_at ASC
        LIMIT @limit
        """
        job_config = bigquery.QueryJobConfig(query_parameters=params)
        rows = self._client.query(sql, job_config=job_config, location=self.location).result()
        return [str(row["steamid"]) for row in rows]

    def flush_players_batch(
        self,
        rows: Sequence[PlayerSnapshotRow],
        *,
        synced_at: datetime,
    ) -> PlayersFlushStats:
        """Load batch into staging, append history, MERGE `steam_players`, and update `player_sync_state`."""
        if not rows:
            return PlayersFlushStats(
                staged_rows=0,
                buckets_touched=0,
                history_rows_inserted=0,
                players_merged=0,
                sync_state_updated=0,
            )

        buckets = sorted({r.steamid_bucket for r in rows})
        arrow_table = players_to_arrow_table(rows, synced_at=synced_at)
        parquet_buf = _to_parquet_buffer(arrow_table)

        load_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            schema=_PLAYERS_STAGING_BQ_SCHEMA,
        )
        load_job = self._client.load_table_from_file(
            parquet_buf,
            self.staging_table_id,
            job_config=load_config,
            location=self.location,
        )
        load_job.result()

        history_sql = build_players_history_insert_sql(
            self.history_table_id,
            self.players_table_id,
            self.staging_table_id,
            buckets=buckets,
        )
        history_job = self._client.query(history_sql, location=self.location)
        history_job.result()
        history_inserted = int(history_job.num_dml_affected_rows or 0)

        merge_sql = build_players_merge_sql(
            self.players_table_id,
            self.staging_table_id,
            buckets=buckets,
        )
        merge_job = self._client.query(merge_sql, location=self.location)
        merge_job.result()
        players_merged = int(merge_job.num_dml_affected_rows or 0)

        sync_state_sql = build_sync_state_update_from_staging_sql(
            self.sync_state_table_id,
            self.staging_table_id,
            buckets=buckets,
        )
        sync_state_job = self._client.query(sync_state_sql, location=self.location)
        sync_state_job.result()
        sync_state_updated = int(sync_state_job.num_dml_affected_rows or 0)

        return PlayersFlushStats(
            staged_rows=arrow_table.num_rows,
            buckets_touched=len(buckets),
            history_rows_inserted=history_inserted,
            players_merged=players_merged,
            sync_state_updated=sync_state_updated,
        )

    def flush_friends_batch(
        self,
        records: Sequence[FriendRecord],
        *,
        synced_at: datetime,
    ) -> FriendsFlushStats:
        """Load friend edges into staging and partition-pruned MERGE into `steam_player_friends`."""
        if not records:
            return FriendsFlushStats(staged_rows=0, buckets_touched=0, friends_merged=0)

        buckets = sorted({compute_steamid_bucket(r.steamid) for r in records})
        arrow_table = friends_to_arrow_table(records, synced_at=synced_at)
        parquet_buf = _to_parquet_buffer(arrow_table)

        load_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            schema=_PLAYER_FRIENDS_STAGING_BQ_SCHEMA,
        )
        load_job = self._client.load_table_from_file(
            parquet_buf,
            self.friends_staging_table_id,
            job_config=load_config,
            location=self.location,
        )
        load_job.result()

        merge_sql = build_friends_merge_sql(
            self.friends_table_id,
            self.friends_staging_table_id,
            buckets=buckets,
        )
        merge_job = self._client.query(merge_sql, location=self.location)
        merge_job.result()
        friends_merged = int(merge_job.num_dml_affected_rows or 0)

        return FriendsFlushStats(
            staged_rows=arrow_table.num_rows,
            buckets_touched=len(buckets),
            friends_merged=friends_merged,
        )

    def fetch_unsynced_friends_player_ids(
        self,
        *,
        limit: int,
        bucket: int | None = None,
        bucket_min: int | None = None,
        bucket_max: int | None = None,
        active_days: int | None = None,
        only_public_profiles: bool = True,
    ) -> list[str]:
        """Return players needing `GetFriendList` sync, ordered by bucket for pruned MERGEs."""
        where_clauses = ["friends_synced_at IS NULL"]
        params: list[bigquery.ScalarQueryParameter] = [
            bigquery.ScalarQueryParameter("limit", "INT64", limit),
        ]
        if only_public_profiles:
            where_clauses.append("is_profile_public = TRUE")
        if bucket is not None:
            where_clauses.append("steamid_bucket = @bucket")
            params.append(bigquery.ScalarQueryParameter("bucket", "INT64", bucket))
        else:
            if bucket_min is not None:
                where_clauses.append("steamid_bucket >= @bucket_min")
                params.append(bigquery.ScalarQueryParameter("bucket_min", "INT64", bucket_min))
            if bucket_max is not None:
                where_clauses.append("steamid_bucket <= @bucket_max")
                params.append(bigquery.ScalarQueryParameter("bucket_max", "INT64", bucket_max))
        if active_days is not None:
            where_clauses.append(
                "last_review_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @active_days DAY)"
            )
            params.append(bigquery.ScalarQueryParameter("active_days", "INT64", active_days))

        sql = f"""
        SELECT steamid
        FROM `{self.sync_state_table_id}`
        WHERE {' AND '.join(where_clauses)}
        ORDER BY steamid_bucket ASC, last_review_at DESC NULLS LAST, steamid ASC
        LIMIT @limit
        """
        job_config = bigquery.QueryJobConfig(query_parameters=params)
        rows = self._client.query(sql, job_config=job_config, location=self.location).result()
        return [str(row["steamid"]) for row in rows]

    def flush_friends_results(
        self,
        results: Sequence[FriendListResult],
        *,
        synced_at: datetime,
    ) -> FriendsSyncFlushStats:
        """Flush friend edges into `steam_player_friends` and update `player_sync_state`."""
        if not results:
            return FriendsSyncFlushStats(
                players_flushed=0,
                public_players=0,
                private_players=0,
                friend_edges_merged=0,
                buckets_touched=0,
                sync_state_updated=0,
            )

        deduped = list({r.steamid: r for r in results}.values())
        public_players = sum(1 for r in deduped if r.is_public)
        private_players = len(deduped) - public_players
        all_edges = [edge for r in deduped if r.is_public for edge in r.friends]

        edges_merged = 0
        if all_edges:
            edge_stats = self.flush_friends_batch(all_edges, synced_at=synced_at)
            edges_merged = edge_stats.friends_merged

        buckets = sorted({compute_steamid_bucket(r.steamid) for r in deduped})
        state_table = friend_results_to_state_arrow_table(deduped, synced_at=synced_at)
        load_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            schema=_PLAYER_FRIENDS_STATE_STAGING_BQ_SCHEMA,
        )
        load_job = self._client.load_table_from_file(
            _to_parquet_buffer(state_table),
            self.friends_state_staging_table_id,
            job_config=load_config,
            location=self.location,
        )
        load_job.result()

        state_sql = build_friends_sync_state_update_sql(
            self.sync_state_table_id,
            self.friends_state_staging_table_id,
            buckets=buckets,
        )
        state_job = self._client.query(state_sql, location=self.location)
        state_job.result()
        sync_state_updated = int(state_job.num_dml_affected_rows or 0)

        return FriendsSyncFlushStats(
            players_flushed=len(deduped),
            public_players=public_players,
            private_players=private_players,
            friend_edges_merged=edges_merged,
            buckets_touched=len(buckets),
            sync_state_updated=sync_state_updated,
        )
