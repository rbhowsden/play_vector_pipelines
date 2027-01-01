"""Shared BigQuery helpers: env config, schemas, SQL loader, Parquet loads, and audit log."""

from __future__ import annotations

import io
import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from google.cloud import bigquery

from .http_client import redact_secrets

logger = logging.getLogger(__name__)

NUM_STEAMID_BUCKETS = 1000
MIN_VALID_UNIX_TS = 946_684_800  # 2000-01-01T00:00:00Z
MAX_VALID_UNIX_TS = 4_102_444_800  # 2100-01-01T00:00:00Z

_SQL_DIR = Path(__file__).parent / "sql"

PIPELINE_RUNS_BQ_SCHEMA = [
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

PLAYER_SYNC_STATE_BQ_SCHEMA = [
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


_BQ_TO_PA = {
    "STRING": pa.string(),
    "INT64": pa.int64(),
    "FLOAT64": pa.float64(),
    "BOOL": pa.bool_(),
    "TIMESTAMP": pa.timestamp("us", tz="UTC"),
    "DATE": pa.date32(),
}


def bq_to_arrow_schema(bq_schema: list[bigquery.SchemaField]) -> pa.Schema:
    """Derive a PyArrow schema directly from BigQuery SchemaFields (single source of truth)."""
    return pa.schema([
        pa.field(
            f.name,
            pa.list_(_BQ_TO_PA[f.field_type]) if f.mode == "REPEATED" else _BQ_TO_PA[f.field_type],
            nullable=(f.mode != "REQUIRED"),
        )
        for f in bq_schema
    ])


def rows_to_arrow_table(rows: list[dict], bq_schema: list[bigquery.SchemaField]) -> pa.Table:
    """Convert row dicts to a typed PyArrow table; extra dict keys not in `bq_schema` are ignored."""
    return pa.Table.from_pylist(rows, schema=bq_to_arrow_schema(bq_schema))


def load_sql(name: str, **params: object) -> str:
    """Read `steam_scraper/sql/<name>` and format `{key}` placeholders."""
    sql = (_SQL_DIR / name).read_text(encoding="utf-8")
    return sql.format(**params) if params else sql


def bq_env(env_file: Path | str | None = None) -> tuple[str, str, str, str]:
    """Load `.env` and return `(project, dataset, staging_dataset, location)`."""
    load_dotenv(env_file, override=False) if env_file else load_dotenv(override=False)
    project = os.environ["GCP_PROJECT_ID"].strip()
    dataset = os.getenv("BQ_DATASET", "steam").strip() or "steam"
    staging = os.getenv("BQ_STAGING_DATASET", "steam_staging").strip() or "steam_staging"
    location = os.getenv("BQ_LOCATION", "US").strip() or "US"
    return project, dataset, staging, location


def ensure_datasets(bq: bigquery.Client, project: str, dataset: str, staging: str, location: str) -> None:
    for ds_name in (dataset, staging):
        ds = bigquery.Dataset(f"{project}.{ds_name}")
        ds.location = location
        bq.create_dataset(ds, exists_ok=True)


def bucket_range_partitioning() -> bigquery.RangePartitioning:
    return bigquery.RangePartitioning(
        field="steamid_bucket",
        range_=bigquery.PartitionRange(start=0, end=NUM_STEAMID_BUCKETS, interval=1),
    )


def ensure_table(
    bq: bigquery.Client,
    table_id: str,
    schema: list[bigquery.SchemaField],
    *,
    time_partitioning: bigquery.TimePartitioning | None = None,
    range_partitioning: bigquery.RangePartitioning | None = None,
    clustering_fields: list[str] | None = None,
) -> None:
    table = bigquery.Table(table_id, schema=schema)
    if time_partitioning is not None:
        table.time_partitioning = time_partitioning
    if range_partitioning is not None:
        table.range_partitioning = range_partitioning
    if clustering_fields is not None:
        table.clustering_fields = clustering_fields
    bq.create_table(table, exists_ok=True)


def table_to_parquet_buffer(table: pa.Table) -> io.BytesIO:
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="snappy")
    buf.seek(0)
    return buf


def load_parquet(
    bq: bigquery.Client,
    table_id: str,
    arrow_table: pa.Table,
    *,
    write_disposition: str = "WRITE_TRUNCATE",
    location: str = "US",
) -> None:
    parquet_opts = bigquery.ParquetOptions()
    parquet_opts.enable_list_inference = True
    cfg = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=write_disposition,
        parquet_options=parquet_opts,
    )
    bq.load_table_from_file(table_to_parquet_buffer(arrow_table), table_id, job_config=cfg, location=location).result()


def load_rows_parquet(
    bq: bigquery.Client,
    table_id: str,
    rows: list[dict],
    bq_schema: list[bigquery.SchemaField],
    *,
    write_disposition: str = "WRITE_TRUNCATE",
    location: str = "US",
) -> None:
    load_parquet(bq, table_id, rows_to_arrow_table(rows, bq_schema), write_disposition=write_disposition, location=location)


def check_no_partition_expiration(bq: bigquery.Client, table_ids: list[str]) -> None:
    """Guard against leftover sandbox partition expiration silently deleting historical rows."""
    for table_id in table_ids:
        tp = bq.get_table(table_id).time_partitioning
        if tp is not None and tp.expiration_ms is not None:
            raise RuntimeError(
                f"Table {table_id} has partition expiration_ms={tp.expiration_ms}! "
                f"Run `ALTER TABLE `{table_id}` SET OPTIONS (partition_expiration_days = NULL)` first."
            )


def ensure_pipeline_runs(bq: bigquery.Client, dataset_id: str) -> None:
    ensure_table(bq, f"{dataset_id}.pipeline_runs", PIPELINE_RUNS_BQ_SCHEMA)


def record_run(
    bq: bigquery.Client,
    dataset_id: str,
    *,
    run_id: str,
    pipeline_name: str,
    sync_mode: str,
    started_at: datetime,
    status: str,
    fetched: int = 0,
    inserted: int = 0,
    updated: int = 0,
    error_message: str | None = None,
    secret: str | None = None,
    location: str = "US",
) -> None:
    safe_err = redact_secrets(error_message, secret)[:1000] if error_message else None
    row = {
        "run_id": run_id,
        "pipeline_name": pipeline_name,
        "sync_mode": sync_mode,
        "started_at": started_at,
        "finished_at": datetime.now(timezone.utc),
        "status": status.upper(),
        "records_fetched": int(fetched),
        "records_inserted": int(inserted),
        "records_updated": int(updated),
        "error_message": safe_err,
    }
    load_rows_parquet(bq, f"{dataset_id}.pipeline_runs", [row], PIPELINE_RUNS_BQ_SCHEMA, write_disposition="WRITE_APPEND", location=location)


def safe_record_failed_run(bq: bigquery.Client, dataset_id: str, **kwargs) -> None:
    """Write a FAILED audit row without ever hiding the real root-cause exception."""
    try:
        record_run(bq, dataset_id, status="FAILED", **kwargs)
    except Exception as exc:
        logger.warning("Could not write FAILED run row to BigQuery: %s", redact_secrets(str(exc), kwargs.get("secret")))


def ensure_player_sync_state(bq: bigquery.Client, dataset_id: str, location: str = "US") -> None:
    ensure_table(
        bq,
        f"{dataset_id}.player_sync_state",
        PLAYER_SYNC_STATE_BQ_SCHEMA,
        range_partitioning=bucket_range_partitioning(),
        clustering_fields=["steamid"],
    )
    bq.query(
        f"ALTER TABLE `{dataset_id}.player_sync_state` ADD COLUMN IF NOT EXISTS wishlist_synced_at TIMESTAMP",
        location=location,
    ).result()


def compute_steamid_bucket(steamid: str) -> int:
    try:
        return abs(int(str(steamid).strip())) % NUM_STEAMID_BUCKETS
    except ValueError:
        return 0


def bucket_filter(alias: str, buckets: list[int] | set[int] | None) -> str:
    if not buckets:
        return ""
    unique = sorted({int(b) for b in buckets})
    if len(unique) > 200:
        return ""
    if len(unique) == 1:
        return f" AND {alias}.steamid_bucket = {unique[0]}"
    return f" AND {alias}.steamid_bucket IN ({', '.join(str(b) for b in unique)})"


def unix_to_utc(ts: int | None, *, min_ts: int = MIN_VALID_UNIX_TS, max_ts: int = MAX_VALID_UNIX_TS) -> datetime | None:
    if ts is None or ts < min_ts or ts > max_ts:
        return None
    return datetime.fromtimestamp(ts, tz=timezone.utc)


def sanitize_utf8(val: str | None) -> str | None:
    # Replace unpaired UTF-16 surrogates from Steam user strings so Parquet UTF-8 never crashes.
    return val.encode("utf-8", errors="replace").decode("utf-8") if val is not None else None
