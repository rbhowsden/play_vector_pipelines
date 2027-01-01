"""BigQuery storage layer for `steam.apps` and `steam.apps_history`.

Uses free Parquet batch load jobs into `steam_staging.apps_staging`, logs per-field
changes into `apps_history`, and runs an idempotent SQL MERGE into `apps`.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Sequence

import pyarrow as pa
from google.cloud import bigquery

from .applist import AppRecord
from .bq_runs import ensure_utc, table_to_parquet_buffer

logger = logging.getLogger(__name__)

APPS_TABLE_NAME = "apps"
APPS_HISTORY_TABLE_NAME = "apps_history"
STAGING_TABLE_NAME = "apps_staging"

_STAGING_ARROW_SCHEMA = pa.schema(
    [
        pa.field("appid", pa.int64(), nullable=False),
        pa.field("name", pa.string(), nullable=True),
        pa.field("app_type", pa.string(), nullable=False),
        pa.field("last_modified", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("price_change_number", pa.int64(), nullable=False),
        pa.field("synced_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

_APPS_BQ_SCHEMA = [
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("app_type", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("last_modified", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("price_change_number", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("needs_detail_refresh", "BOOL", mode="REQUIRED"),
]

_APPS_HISTORY_BQ_SCHEMA = [
    bigquery.SchemaField("observed_dt", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("change_type", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("old_value", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("new_value", "STRING", mode="NULLABLE"),
]


@dataclass(frozen=True)
class MergeStats:
    """Row counts reported by an apps history insert + BigQuery MERGE."""

    inserted: int
    updated: int
    history_inserted: int = 0


def apps_to_arrow_table(apps: Sequence[AppRecord], synced_at: datetime) -> pa.Table:
    """Convert normalized AppRecords into an explicitly typed PyArrow table."""
    synced_utc = ensure_utc(synced_at)
    last_modified_ts = [
        datetime.fromtimestamp(a.last_modified_unix, tz=timezone.utc)
        if a.last_modified_unix > 0
        else None
        for a in apps
    ]
    return pa.table(
        {
            "appid": [a.appid for a in apps],
            "name": [a.name for a in apps],
            "app_type": [a.app_type for a in apps],
            "last_modified": last_modified_ts,
            "price_change_number": [a.price_change_number for a in apps],
            "synced_at": [synced_utc] * len(apps),
        },
        schema=_STAGING_ARROW_SCHEMA,
    )


def build_apps_history_insert_sql(
    history_table_id: str,
    target_table_id: str,
    staging_table_id: str,
) -> str:
    """Build SQL that logs 1 row per changed field (or `new_app`) into `apps_history`."""
    return f"""
    INSERT INTO `{history_table_id}` (observed_dt, appid, change_type, old_value, new_value)
    SELECT
        DATE(S.synced_at) AS observed_dt,
        S.appid,
        c.change_type,
        c.old_value,
        c.new_value
    FROM `{staging_table_id}` AS S
    LEFT JOIN `{target_table_id}` AS T ON T.appid = S.appid
    CROSS JOIN UNNEST([
        STRUCT('new_app'             AS change_type, CAST(NULL AS STRING) AS old_value, S.name AS new_value),
        STRUCT('name',                               T.name,                            S.name),
        STRUCT('app_type',                           T.app_type,                        S.app_type),
        STRUCT('last_modified',                      FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', T.last_modified), FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', S.last_modified)),
        STRUCT('price_change_number',                CAST(T.price_change_number AS STRING), CAST(S.price_change_number AS STRING))
    ]) AS c
    WHERE (T.appid IS NULL     AND c.change_type = 'new_app')
       OR (T.appid IS NOT NULL AND c.change_type != 'new_app' AND c.old_value IS DISTINCT FROM c.new_value)
    """


def build_merge_sql(target_table_id: str, staging_table_id: str) -> str:
    """Build the idempotent MERGE SQL that inserts new apps and flags changed apps for detail refresh."""
    return f"""
    MERGE `{target_table_id}` AS T
    USING `{staging_table_id}` AS S
    ON T.appid = S.appid
    WHEN MATCHED AND (
        T.name IS DISTINCT FROM S.name
        OR T.app_type IS DISTINCT FROM S.app_type
        OR T.last_modified IS DISTINCT FROM S.last_modified
        OR T.price_change_number IS DISTINCT FROM S.price_change_number
    ) THEN
        UPDATE SET
            name = S.name,
            app_type = S.app_type,
            last_modified = S.last_modified,
            price_change_number = S.price_change_number,
            updated_at = S.synced_at,
            needs_detail_refresh = TRUE
    WHEN NOT MATCHED THEN
        INSERT (
            appid,
            name,
            app_type,
            last_modified,
            price_change_number,
            first_seen_at,
            updated_at,
            needs_detail_refresh
        )
        VALUES (
            S.appid,
            S.name,
            S.app_type,
            S.last_modified,
            S.price_change_number,
            S.synced_at,
            S.synced_at,
            TRUE
        )
    """


class BigQueryAppStore:
    """Manages `apps`, `apps_history`, and Parquet staging loads into BigQuery."""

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
    def apps_history_table_id(self) -> str:
        return f"{self.dataset_id}.{APPS_HISTORY_TABLE_NAME}"

    @property
    def staging_table_id(self) -> str:
        return f"{self.staging_dataset_id}.{STAGING_TABLE_NAME}"

    def ensure_tables(self) -> None:
        """Create the datasets and `apps` / `apps_history` tables if missing."""
        dataset_ref = bigquery.Dataset(self.dataset_id)
        dataset_ref.location = self._location
        self._client.create_dataset(dataset_ref, exists_ok=True)
        if self.staging_dataset_id != self.dataset_id:
            staging_dataset_ref = bigquery.Dataset(self.staging_dataset_id)
            staging_dataset_ref.location = self._location
            self._client.create_dataset(staging_dataset_ref, exists_ok=True)

        apps_table = bigquery.Table(self.apps_table_id, schema=_APPS_BQ_SCHEMA)
        apps_table.clustering_fields = ["appid"]
        self._client.create_table(apps_table, exists_ok=True)

        apps_history_table = bigquery.Table(self.apps_history_table_id, schema=_APPS_HISTORY_BQ_SCHEMA)
        apps_history_table.time_partitioning = bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="observed_dt",
        )
        apps_history_table.clustering_fields = ["appid", "change_type"]
        self._client.create_table(apps_history_table, exists_ok=True)

        logger.info("Verified BigQuery apps tables in %s", self.dataset_id)

    def upsert_apps(self, apps: Sequence[AppRecord], synced_at: datetime) -> MergeStats:
        """Load apps into staging via free Parquet load, log diffs to `apps_history`, and MERGE into `apps`."""
        if not apps:
            return MergeStats(inserted=0, updated=0, history_inserted=0)

        parquet_buf = table_to_parquet_buffer(apps_to_arrow_table(apps, synced_at=synced_at))
        load_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        logger.info(
            "Loading %d apps (%.1f KB Parquet) into %s",
            len(apps),
            parquet_buf.getbuffer().nbytes / 1024,
            self.staging_table_id,
        )
        load_job = self._client.load_table_from_file(
            parquet_buf,
            self.staging_table_id,
            job_config=load_config,
            location=self._location,
        )
        load_job.result()

        history_sql = build_apps_history_insert_sql(
            self.apps_history_table_id,
            self.apps_table_id,
            self.staging_table_id,
        )
        history_job = self._client.query(history_sql, location=self._location)
        history_job.result()
        history_inserted = int(history_job.num_dml_affected_rows or 0)

        merge_sql = build_merge_sql(self.apps_table_id, self.staging_table_id)
        merge_job = self._client.query(merge_sql, location=self._location)
        merge_job.result()

        dml_stats = getattr(merge_job, "dml_stats", None)
        inserted = int(getattr(dml_stats, "inserted_row_count", 0) or 0)
        updated = int(getattr(dml_stats, "updated_row_count", 0) or 0)
        logger.info(
            "MERGE into %s complete: inserted=%d, updated=%d, history_events=%d",
            self.apps_table_id,
            inserted,
            updated,
            history_inserted,
        )
        return MergeStats(
            inserted=inserted,
            updated=updated,
            history_inserted=history_inserted,
        )
