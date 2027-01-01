"""BigQuery storage layer for Steam App IDs and daily sync watermarks.

Uses free Parquet batch load jobs + SQL MERGE (zero streaming inserts) so daily
syncs stay idempotent, strongly typed, and essentially free at Steam catalog scale.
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

from .applist import AppRecord

logger = logging.getLogger(__name__)

APPS_TABLE_NAME = "apps"
APPS_HISTORY_TABLE_NAME = "apps_history"
STAGING_TABLE_NAME = "apps_staging"
RUNS_TABLE_NAME = "pipeline_runs"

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

_RUNS_ARROW_SCHEMA = pa.schema(
    [
        pa.field("run_id", pa.string(), nullable=False),
        pa.field("pipeline_name", pa.string(), nullable=False),
        pa.field("sync_mode", pa.string(), nullable=False),
        pa.field("started_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("finished_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("if_modified_since_unix", pa.int64(), nullable=True),
        pa.field("watermark_unix", pa.int64(), nullable=True),
        pa.field("apps_fetched", pa.int64(), nullable=False),
        pa.field("apps_inserted", pa.int64(), nullable=False),
        pa.field("apps_updated", pa.int64(), nullable=False),
        pa.field("error_message", pa.string(), nullable=True),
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

_STAGING_BQ_SCHEMA = [
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("app_type", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("last_modified", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("price_change_number", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
]

_RUNS_BQ_SCHEMA = [
    bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("pipeline_name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("sync_mode", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("started_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("finished_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("status", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("if_modified_since_unix", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("watermark_unix", "INT64", mode="NULLABLE"),
    bigquery.SchemaField("apps_fetched", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("apps_inserted", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("apps_updated", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("error_message", "STRING", mode="NULLABLE"),
]


@dataclass(frozen=True)
class MergeStats:
    """Row counts reported by an apps history insert + BigQuery MERGE."""

    inserted: int
    updated: int
    history_inserted: int = 0


@dataclass(frozen=True)
class PipelineRunRecord:
    """Audit and watermark record written after every sync run."""

    run_id: str
    pipeline_name: str
    sync_mode: str
    started_at: datetime
    finished_at: datetime
    status: str
    if_modified_since_unix: int | None
    watermark_unix: int | None
    apps_fetched: int
    apps_inserted: int
    apps_updated: int
    error_message: str | None = None


def apps_to_arrow_table(apps: Sequence[AppRecord], synced_at: datetime) -> pa.Table:
    """Convert normalized AppRecords into an explicitly typed PyArrow table."""
    synced_utc = _ensure_utc(synced_at)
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


def run_record_to_arrow_table(record: PipelineRunRecord) -> pa.Table:
    """Convert a single PipelineRunRecord into an explicitly typed PyArrow table."""
    return pa.table(
        {
            "run_id": [record.run_id],
            "pipeline_name": [record.pipeline_name],
            "sync_mode": [record.sync_mode],
            "started_at": [_ensure_utc(record.started_at)],
            "finished_at": [_ensure_utc(record.finished_at)],
            "status": [record.status],
            "if_modified_since_unix": [record.if_modified_since_unix],
            "watermark_unix": [record.watermark_unix],
            "apps_fetched": [record.apps_fetched],
            "apps_inserted": [record.apps_inserted],
            "apps_updated": [record.apps_updated],
            "error_message": [record.error_message],
        },
        schema=_RUNS_ARROW_SCHEMA,
    )


def _table_to_parquet_buffer(table: pa.Table) -> io.BytesIO:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    return buf


def _ensure_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def build_apps_history_insert_sql(
    history_table_id: str,
    target_table_id: str,
    staging_table_id: str,
) -> str:
    """Build SQL that logs 1 row per changed field (or `new_app`) into `apps_history`."""
    return f"""
    INSERT INTO `{history_table_id}` (
        observed_dt,
        appid,
        change_type,
        old_value,
        new_value
    )
    WITH diffs AS (
        SELECT
            DATE(S.synced_at) AS observed_dt,
            S.appid,
            CASE
                WHEN T.appid IS NULL THEN [
                    STRUCT(
                        'new_app' AS change_type,
                        CAST(NULL AS STRING) AS old_value,
                        S.name AS new_value
                    )
                ]
                ELSE ARRAY(
                    SELECT AS STRUCT change_type, old_value, new_value
                    FROM UNNEST([
                        IF(
                            T.name IS DISTINCT FROM S.name,
                            STRUCT('name' AS change_type, T.name AS old_value, S.name AS new_value),
                            NULL
                        ),
                        IF(
                            T.app_type IS DISTINCT FROM S.app_type,
                            STRUCT('app_type' AS change_type, T.app_type AS old_value, S.app_type AS new_value),
                            NULL
                        ),
                        IF(
                            T.last_modified IS DISTINCT FROM S.last_modified,
                            STRUCT(
                                'last_modified' AS change_type,
                                FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', T.last_modified) AS old_value,
                                FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', S.last_modified) AS new_value
                            ),
                            NULL
                        ),
                        IF(
                            T.price_change_number IS DISTINCT FROM S.price_change_number,
                            STRUCT(
                                'price_change_number' AS change_type,
                                CAST(T.price_change_number AS STRING) AS old_value,
                                CAST(S.price_change_number AS STRING) AS new_value
                            ),
                            NULL
                        )
                    ])
                    WHERE change_type IS NOT NULL
                )
            END AS changes
        FROM `{staging_table_id}` AS S
        LEFT JOIN `{target_table_id}` AS T
          ON T.appid = S.appid
    )
    SELECT
        d.observed_dt,
        d.appid,
        c.change_type,
        c.old_value,
        c.new_value
    FROM diffs AS d, UNNEST(d.changes) AS c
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
    """Manages Steam App ID tables, Parquet batch loading, MERGE upserts, and sync watermarks."""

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

    @property
    def runs_table_id(self) -> str:
        return f"{self.dataset_id}.{RUNS_TABLE_NAME}"

    def ensure_tables(self) -> None:
        """Create the dataset and tables if they do not already exist."""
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

        staging_table = bigquery.Table(self.staging_table_id, schema=_STAGING_BQ_SCHEMA)
        self._client.create_table(staging_table, exists_ok=True)

        runs_table = bigquery.Table(self.runs_table_id, schema=_RUNS_BQ_SCHEMA)
        self._client.create_table(runs_table, exists_ok=True)

        logger.info("Verified BigQuery dataset and tables in %s", self.dataset_id)

    def upsert_apps(self, apps: Sequence[AppRecord], synced_at: datetime) -> MergeStats:
        """Load apps into the staging table via free Parquet batch load, then MERGE into steam_apps."""
        if not apps:
            return MergeStats(inserted=0, updated=0)

        arrow_table = apps_to_arrow_table(apps, synced_at=synced_at)
        parquet_buf = _table_to_parquet_buffer(arrow_table)

        load_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            schema=_STAGING_BQ_SCHEMA,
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

        # Log per-field changes into apps_history BEFORE updating apps.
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

    def record_run(self, record: PipelineRunRecord) -> None:
        """Append a run audit/watermark row via free Parquet batch load (no streaming buffer)."""
        arrow_table = run_record_to_arrow_table(record)
        parquet_buf = _table_to_parquet_buffer(arrow_table)
        load_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
            schema=_RUNS_BQ_SCHEMA,
        )
        load_job = self._client.load_table_from_file(
            parquet_buf,
            self.runs_table_id,
            job_config=load_config,
            location=self._location,
        )
        load_job.result()
