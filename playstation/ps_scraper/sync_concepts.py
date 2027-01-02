"""PlayStation Store concept ID discovery -> staging Parquet -> MERGE into concepts."""

from __future__ import annotations

import argparse
import json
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
    load_sql,
    record_run,
    safe_record_failed_run,
)
from .http_client import PsnApiError, PsnHttpClient, load_npsso, redact_secrets

logger = logging.getLogger(__name__)

GRAPHQL_URL = "https://m.np.playstation.com/api/graphql/v1/op"
ALL_GAMES_CATEGORY_ID = "28c9c2b2-cecc-415c-9a08-482a605cb104"
CATEGORY_GRID_PERSISTED_HASH = "88c0b9a1273c6d320c51cd73e390924e21ae28bf09f01cde8b84b1034b16cd03"
PAGE_SIZE = 1000

PRICE_BUCKETS = [
    "0-199",
    "200-499",
    "500-999",
    "1000-1999",
    "2000-3999",
    "4000-5999",
    "6000-7999",
    "8000-9999",
    "10000-12999",
]

DAILY_FILTERS = [
    "conceptReleaseDate:last_thirty_days",
    "conceptReleaseDate:next_thirty_days",
]

FULL_FILTERS = [f"webBasePrice:{b}" for b in PRICE_BUCKETS] + [
    "conceptReleaseDate:next_thirty_days",
]

CONCEPTS_BQ_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("first_source", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("sources", "STRING", mode="REPEATED"),
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("last_synced_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("needs_detail_refresh", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("needs_products_refresh", "BOOL", mode="REQUIRED"),
    bigquery.SchemaField("products_synced_at", "TIMESTAMP", mode="NULLABLE"),
]

CONCEPTS_STAGING_BQ_SCHEMA = [
    bigquery.SchemaField("concept_id", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("source", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
]


def fetch_concepts(
    http: PsnHttpClient,
    filters: list[str],
    *,
    language: str = "en-US",
) -> dict[int, str | None]:
    headers = {
        "accept": "application/json",
        "content-type": "application/json",
        "apollographql-client-name": "@sie-ppr-web-store/app",
        "apollographql-client-version": "0.113.0",
        "x-psn-store-locale-override": language,
    }
    extensions = json.dumps(
        {"persistedQuery": {"version": 1, "sha256Hash": CATEGORY_GRID_PERSISTED_HASH}},
        separators=(",", ":"),
    )

    discovered: dict[int, str | None] = {}
    for filter_value in filters:
        offset = 0
        page_num = 0
        while True:
            variables = {
                "id": ALL_GAMES_CATEGORY_ID,
                "pageArgs": {"size": PAGE_SIZE, "offset": offset},
                "sortBy": {"name": "conceptReleaseDate", "isAscending": False},
                "filterBy": [filter_value],
                "facetOptions": [],
                "maxResults": None,
            }
            payload = http.get_json(
                GRAPHQL_URL,
                params={
                    "operationName": "categoryGridRetrieve",
                    "variables": json.dumps(variables, separators=(",", ":")),
                    "extensions": extensions,
                },
                headers=headers,
            )
            if payload.get("errors"):
                raise PsnApiError(f"GraphQL errors for filter {filter_value}: {payload['errors']}")

            page = payload["data"]["categoryGridRetrieve"]
            batch = page.get("concepts") or []
            page_num += 1
            for concept in batch:
                cid = int(concept["id"])
                name = concept.get("name")
                if cid not in discovered or (name and not discovered[cid]):
                    discovered[cid] = name

            logger.info("categoryGridRetrieve [%s] page %d: %d concepts", filter_value, page_num, len(batch))
            page_info = page.get("pageInfo") or {}
            if page_info.get("isLast", True) or not batch:
                break
            offset += PAGE_SIZE
    return discovered


def merge_concepts(
    bq: bigquery.Client,
    concepts_tbl: str,
    staging_tbl: str,
    concepts: dict[int, str | None],
    *,
    source: str,
    synced_at: datetime,
    location: str = "US",
) -> tuple[int, int]:
    if not concepts:
        return 0, 0
    rows = [
        {"concept_id": int(cid), "name": name, "source": source, "synced_at": synced_at}
        for cid, name in concepts.items()
    ]
    load_rows_parquet(bq, staging_tbl, rows, CONCEPTS_STAGING_BQ_SCHEMA, location=location)
    merge_job = bq.query(
        load_sql("concepts_merge.sql", concepts_tbl=concepts_tbl, staging_tbl=staging_tbl),
        location=location,
    )
    merge_job.result()
    inserted = int(merge_job.dml_stats.inserted_row_count or 0)
    updated = int(merge_job.dml_stats.updated_row_count or 0)
    return inserted, updated


def run_concepts_sync(*, mode: str = "daily", env_file: Path | str | None = None) -> dict[str, int]:
    if mode not in ("daily", "full"):
        raise ValueError(f"Unsupported mode: {mode!r} (expected 'daily' or 'full')")

    project, dataset, staging, location = bq_env(env_file)
    npsso = load_npsso()
    country = os.getenv("PSN_COUNTRY", "US").strip() or "US"
    language = os.getenv("PSN_LANGUAGE", "en-US").strip() or "en-US"
    interval = float(os.getenv("PSN_REQUEST_INTERVAL_SECONDS", "3.0"))

    ds_id = f"{project}.{dataset}"
    concepts_tbl = f"{ds_id}.concepts"
    staging_tbl = f"{project}.{staging}.concepts_staging"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id)
    ensure_table(bq, concepts_tbl, CONCEPTS_BQ_SCHEMA, clustering_fields=["concept_id"])

    run_id = uuid.uuid4().hex
    started_at = datetime.now(timezone.utc)
    filters = FULL_FILTERS if mode == "full" else DAILY_FILTERS
    source = "category_grid_full" if mode == "full" else "category_grid_daily"
    logger.info("Starting concepts sync run_id=%s mode=%s filters=%d", run_id, mode, len(filters))

    try:
        with PsnHttpClient(npsso, country=country, language=language, min_interval_seconds=interval) as http:
            discovered = fetch_concepts(http, filters, language=language)
        assert discovered, f"PlayStation categoryGridRetrieve ({mode}) returned 0 concepts"

        inserted, updated = merge_concepts(
            bq,
            concepts_tbl,
            staging_tbl,
            discovered,
            source=source,
            synced_at=datetime.now(timezone.utc),
            location=location,
        )
        record_run(
            bq, ds_id, run_id=run_id, pipeline_name="concepts", sync_mode=mode.upper(),
            started_at=started_at, status="SUCCESS",
            fetched=len(discovered), inserted=inserted, updated=updated,
            secret=npsso, location=location,
        )
        logger.info("concepts SUCCESS run_id=%s fetched=%d inserted=%d updated=%d", run_id, len(discovered), inserted, updated)
        return {"fetched": len(discovered), "inserted": inserted, "updated": updated}
    except Exception as exc:
        logger.error("concepts FAILED run_id=%s: %s", run_id, redact_secrets(str(exc), npsso))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="concepts", sync_mode=mode.upper(),
            started_at=started_at, error_message=str(exc), secret=npsso, location=location,
        )
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Discover PlayStation Store concept IDs into BigQuery.")
    parser.add_argument("--mode", choices=("daily", "full"), default="daily")
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    run_concepts_sync(mode=args.mode, env_file=args.env_file)
    return 0


if __name__ == "__main__":
    sys.exit(main())
