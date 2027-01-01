"""Sync Steam store categories lookup table (`steam.categories`) into BigQuery."""

from __future__ import annotations

import argparse
import logging
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

from google.cloud import bigquery

from .bq import (
    bq_env,
    ensure_datasets,
    ensure_pipeline_runs,
    ensure_table,
    load_rows_parquet,
    record_run,
    safe_record_failed_run,
)
from .http_client import SteamHttpClient, redact_secrets

logger = logging.getLogger(__name__)

URL = "https://api.steampowered.com/IStoreBrowseService/GetStoreCategories/v1/"

CATEGORIES_BQ_SCHEMA = [
    bigquery.SchemaField("category_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("category_type", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("internal_name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("display_name", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
]


def run_categories_sync(*, env_file: Path | str | None = None) -> int:
    project, dataset, staging, location = bq_env(env_file)
    language = os.getenv("STEAM_LANGUAGE", "english").strip() or "english"

    ds_id = f"{project}.{dataset}"
    cats_tbl = f"{ds_id}.categories"
    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id)
    ensure_table(bq, cats_tbl, CATEGORIES_BQ_SCHEMA)

    run_id = uuid.uuid4().hex
    started_at = datetime.now(timezone.utc)
    try:
        with SteamHttpClient(None, min_interval_seconds=0) as http:
            resp = http.get_json(URL, params={"language": language}, include_key=False).get("response") or {}
        by_id = {
            int(c["categoryid"]): {
                "category_id": int(c["categoryid"]),
                "category_type": int(c.get("type") or 0),
                "internal_name": str(c.get("internal_name") or ""),
                "display_name": str(c.get("display_name") or ""),
                "updated_at": started_at,
            }
            for c in (resp.get("categories") or [])
        }
        rows = sorted(by_id.values(), key=lambda r: r["category_id"])
        assert rows, "GetStoreCategories returned 0 categories"

        load_rows_parquet(bq, cats_tbl, rows, CATEGORIES_BQ_SCHEMA, write_disposition="WRITE_TRUNCATE", location=location)
        record_run(
            bq, ds_id, run_id=run_id, pipeline_name="categories", sync_mode="FULL",
            started_at=started_at, status="SUCCESS", fetched=len(rows), inserted=len(rows), location=location,
        )
        logger.info("categories SUCCESS run_id=%s loaded=%d", run_id, len(rows))
        return len(rows)
    except Exception as exc:
        logger.error("categories FAILED run_id=%s: %s", run_id, redact_secrets(str(exc)))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="categories", sync_mode="FULL",
            started_at=started_at, error_message=str(exc), location=location,
        )
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sync Steam store categories lookup table into BigQuery.")
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    run_categories_sync(env_file=args.env_file)
    return 0


if __name__ == "__main__":
    sys.exit(main())
