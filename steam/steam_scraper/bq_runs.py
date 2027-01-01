"""Shared BigQuery execution audit log (`pipeline_runs`) and Parquet helpers."""

from __future__ import annotations

import io
import logging
from dataclasses import dataclass
from datetime import datetime, timezone

import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import bigquery

logger = logging.getLogger(__name__)

RUNS_TABLE_NAME = "pipeline_runs"

_RUNS_ARROW_SCHEMA = pa.schema(
    [
        pa.field("run_id", pa.string(), nullable=False),
        pa.field("pipeline_name", pa.string(), nullable=False),
        pa.field("sync_mode", pa.string(), nullable=False),
        pa.field("started_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("finished_at", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("records_fetched", pa.int64(), nullable=False),
        pa.field("records_inserted", pa.int64(), nullable=False),
        pa.field("records_updated", pa.int64(), nullable=False),
        pa.field("error_message", pa.string(), nullable=True),
    ]
)

_RUNS_BQ_SCHEMA = [
    bigquery.SchemaField("run_id", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("pipeline_name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("sync_mode", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("started_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("finished_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("status", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("records_fetched", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("records_inserted", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("records_updated", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("error_message", "STRING", mode="NULLABLE"),
]


@dataclass(frozen=True)
class PipelineRunRecord:
    """Audit record written to `pipeline_runs` after every sync execution."""

    run_id: str
    pipeline_name: str
    sync_mode: str
    started_at: datetime
    finished_at: datetime
    status: str
    records_fetched: int
    records_inserted: int
    records_updated: int
    error_message: str | None = None


def ensure_utc(dt: datetime) -> datetime:
    """Normalize a naive or offset-aware datetime to UTC."""
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def table_to_parquet_buffer(table: pa.Table) -> io.BytesIO:
    """Serialize a PyArrow table into an in-memory Snappy-compressed Parquet buffer."""
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    return buf


def run_record_to_arrow_table(record: PipelineRunRecord) -> pa.Table:
    """Convert a PipelineRunRecord into an explicitly typed 1-row PyArrow table."""
    return pa.table(
        {
            "run_id": [record.run_id],
            "pipeline_name": [record.pipeline_name],
            "sync_mode": [record.sync_mode],
            "started_at": [ensure_utc(record.started_at)],
            "finished_at": [ensure_utc(record.finished_at)],
            "status": [record.status.upper()],
            "records_fetched": [record.records_fetched],
            "records_inserted": [record.records_inserted],
            "records_updated": [record.records_updated],
            "error_message": [record.error_message],
        },
        schema=_RUNS_ARROW_SCHEMA,
    )


class BigQueryRunLog:
    """Writes pipeline execution audit rows to `{project}.{dataset}.pipeline_runs`."""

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
    def runs_table_id(self) -> str:
        return f"{self.dataset_id}.{RUNS_TABLE_NAME}"

    def ensure_table(self) -> None:
        """Create the dataset and `pipeline_runs` table if missing."""
        dataset_ref = bigquery.Dataset(self.dataset_id)
        dataset_ref.location = self._location
        self._client.create_dataset(dataset_ref, exists_ok=True)
        self._client.create_table(
            bigquery.Table(self.runs_table_id, schema=_RUNS_BQ_SCHEMA),
            exists_ok=True,
        )

    def record_run(self, record: PipelineRunRecord) -> None:
        """Append one run audit row via free Parquet batch load (no streaming buffer)."""
        parquet_buf = table_to_parquet_buffer(run_record_to_arrow_table(record))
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
