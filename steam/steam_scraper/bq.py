"""Shared BigQuery helpers: env config, Parquet loads, pipeline_runs log, and bucket utilities."""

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

_RUNS_ARROW_SCHEMA = pa.schema([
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
])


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


def check_no_partition_expiration(bq: bigquery.Client, table_ids: list[str]) -> None:
    """Guard against leftover sandbox partition expiration silently deleting historical rows."""
    for table_id in table_ids:
        tp = bq.get_table(table_id).time_partitioning
        if tp is not None and tp.expiration_ms is not None:
            raise RuntimeError(
                f"Table {table_id} has partition expiration_ms={tp.expiration_ms}! "
                f"Run `ALTER TABLE `{table_id}` SET OPTIONS (partition_expiration_days = NULL)` first."
            )


def ensure_pipeline_runs(bq: bigquery.Client, dataset_id: str, location: str = "US") -> None:
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{dataset_id}.pipeline_runs` (
        run_id STRING NOT NULL,
        pipeline_name STRING NOT NULL,
        sync_mode STRING NOT NULL,
        started_at TIMESTAMP NOT NULL,
        finished_at TIMESTAMP NOT NULL,
        status STRING NOT NULL,
        records_fetched INT64 NOT NULL,
        records_inserted INT64 NOT NULL,
        records_updated INT64 NOT NULL,
        error_message STRING
    )
    """, location=location).result()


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
    tbl = pa.table(
        {
            "run_id": [run_id],
            "pipeline_name": [pipeline_name],
            "sync_mode": [sync_mode],
            "started_at": [started_at],
            "finished_at": [datetime.now(timezone.utc)],
            "status": [status.upper()],
            "records_fetched": [int(fetched)],
            "records_inserted": [int(inserted)],
            "records_updated": [int(updated)],
            "error_message": [safe_err],
        },
        schema=_RUNS_ARROW_SCHEMA,
    )
    load_parquet(bq, f"{dataset_id}.pipeline_runs", tbl, write_disposition="WRITE_APPEND", location=location)


def safe_record_failed_run(bq: bigquery.Client, dataset_id: str, **kwargs) -> None:
    """Write a FAILED audit row without ever hiding the real root-cause exception."""
    try:
        record_run(bq, dataset_id, status="FAILED", **kwargs)
    except Exception as exc:
        logger.warning("Could not write FAILED run row to BigQuery: %s", redact_secrets(str(exc), kwargs.get("secret")))


def ensure_player_sync_state(bq: bigquery.Client, dataset_id: str, location: str = "US") -> None:
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{dataset_id}.player_sync_state` (
        steamid STRING NOT NULL,
        steamid_bucket INT64 NOT NULL,
        first_source STRING NOT NULL,
        sources ARRAY<STRING>,
        review_count INT64 NOT NULL,
        last_review_at TIMESTAMP,
        found_in_api BOOL,
        is_profile_public BOOL,
        owned_games_public BOOL,
        friends_public BOOL,
        last_played_at TIMESTAMP,
        summary_synced_at TIMESTAMP,
        owned_games_synced_at TIMESTAMP,
        friends_synced_at TIMESTAMP,
        wishlist_synced_at TIMESTAMP,
        first_seen_at TIMESTAMP NOT NULL,
        updated_at TIMESTAMP NOT NULL
    )
    PARTITION BY RANGE_BUCKET(steamid_bucket, GENERATE_ARRAY(0, {NUM_STEAMID_BUCKETS}, 1))
    CLUSTER BY steamid
    """, location=location).result()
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
