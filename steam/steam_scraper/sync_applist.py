"""Daily full Steam App ID sync -> staging Parquet -> apps_history diff + MERGE into apps."""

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
    load_sql,
    record_run,
    safe_record_failed_run,
)
from .http_client import SteamApiError, SteamHttpClient, redact_secrets

logger = logging.getLogger(__name__)

URL = "https://api.steampowered.com/IStoreService/GetAppList/v1/"
TYPES = [
    ("game", "include_games"),
    ("dlc", "include_dlc"),
    ("software", "include_software"),
    ("video", "include_videos"),
    ("hardware", "include_hardware"),
]

APPS_BQ_SCHEMA = [
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("name", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("app_type", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("last_modified", "TIMESTAMP", mode="NULLABLE"),
    bigquery.SchemaField("price_change_number", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("first_seen_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("updated_at", "TIMESTAMP", mode="REQUIRED"),
    bigquery.SchemaField("needs_detail_refresh", "BOOL", mode="REQUIRED"),
]

APPS_HISTORY_BQ_SCHEMA = [
    bigquery.SchemaField("observed_dt", "DATE", mode="REQUIRED"),
    bigquery.SchemaField("appid", "INT64", mode="REQUIRED"),
    bigquery.SchemaField("change_type", "STRING", mode="REQUIRED"),
    bigquery.SchemaField("old_value", "STRING", mode="NULLABLE"),
    bigquery.SchemaField("new_value", "STRING", mode="NULLABLE"),
]

APPS_STAGING_BQ_SCHEMA = [
    *APPS_BQ_SCHEMA[:5],
    bigquery.SchemaField("synced_at", "TIMESTAMP", mode="REQUIRED"),
]


def fetch_apps(http: SteamHttpClient, *, max_results: int = 50000, synced_at: datetime | None = None) -> list[dict]:
    ts = synced_at or datetime.now(timezone.utc)
    by_appid: dict[int, dict] = {}
    for app_type, flag in TYPES:
        last_appid = None
        page = 0
        while True:
            params = {"max_results": max_results, **{f: "false" for _, f in TYPES}, flag: "true"}
            if last_appid is not None:
                params["last_appid"] = last_appid

            resp = http.get_json(URL, params=params, include_key=True).get("response") or {}
            batch = resp.get("apps") or []
            page += 1
            for item in batch:
                appid = int(item["appid"])
                lm = int(item.get("last_modified") or 0)
                by_appid[appid] = {
                    "appid": appid,
                    "name": str(item.get("name") or ""),
                    "app_type": app_type,
                    "last_modified": datetime.fromtimestamp(lm, tz=timezone.utc) if lm > 0 else None,
                    "price_change_number": int(item.get("price_change_number") or 0),
                    "synced_at": ts,
                }

            logger.info("GetAppList [%s] page %d: %d apps", app_type, page, len(batch))
            if not resp.get("have_more_results") or not batch:
                break
            next_last = int(resp.get("last_appid") or batch[-1]["appid"])
            if last_appid is not None and next_last <= last_appid:
                raise SteamApiError(f"GetAppList pagination stalled at last_appid={next_last}.")
            last_appid = next_last
    return list(by_appid.values())


def run_applist_sync(*, env_file: Path | str | None = None) -> dict[str, int]:
    project, dataset, staging, location = bq_env(env_file)
    api_key = os.environ["STEAM_API_KEY"].strip()
    interval = float(os.getenv("STEAM_REQUEST_INTERVAL_SECONDS", "1.0"))

    ds_id = f"{project}.{dataset}"
    apps_tbl = f"{ds_id}.apps"
    history_tbl = f"{ds_id}.apps_history"
    staging_tbl = f"{project}.{staging}.apps_staging"

    bq = bigquery.Client(project=project, location=location)
    ensure_datasets(bq, project, dataset, staging, location)
    ensure_pipeline_runs(bq, ds_id)
    ensure_table(bq, apps_tbl, APPS_BQ_SCHEMA, clustering_fields=["appid"])
    ensure_table(
        bq,
        history_tbl,
        APPS_HISTORY_BQ_SCHEMA,
        time_partitioning=bigquery.TimePartitioning(type_=bigquery.TimePartitioningType.DAY, field="observed_dt"),
        clustering_fields=["appid", "change_type"],
    )

    run_id = uuid.uuid4().hex
    started_at = datetime.now(timezone.utc)
    logger.info("Starting applist sync run_id=%s", run_id)

    try:
        with SteamHttpClient(api_key, min_interval_seconds=interval) as http:
            apps = fetch_apps(http, synced_at=started_at)
        assert apps, "Steam GetAppList returned 0 apps"

        load_rows_parquet(bq, staging_tbl, apps, APPS_STAGING_BQ_SCHEMA, location=location)

        history_job = bq.query(
            load_sql("applist_history.sql", history_tbl=history_tbl, staging_tbl=staging_tbl, apps_tbl=apps_tbl),
            location=location,
        )
        history_job.result()
        history_inserted = int(history_job.num_dml_affected_rows or 0)

        merge_job = bq.query(
            load_sql("applist_merge.sql", apps_tbl=apps_tbl, staging_tbl=staging_tbl),
            location=location,
        )
        merge_job.result()

        inserted = int(merge_job.dml_stats.inserted_row_count or 0)
        updated = int(merge_job.dml_stats.updated_row_count or 0)
        record_run(
            bq, ds_id, run_id=run_id, pipeline_name="applist", sync_mode="FULL",
            started_at=started_at, status="SUCCESS",
            fetched=len(apps), inserted=inserted, updated=updated, location=location,
        )
        logger.info("applist SUCCESS run_id=%s fetched=%d inserted=%d updated=%d history=%d", run_id, len(apps), inserted, updated, history_inserted)
        return {"fetched": len(apps), "inserted": inserted, "updated": updated, "history": history_inserted}
    except Exception as exc:
        logger.error("applist FAILED run_id=%s: %s", run_id, redact_secrets(str(exc), api_key))
        safe_record_failed_run(
            bq, ds_id, run_id=run_id, pipeline_name="applist", sync_mode="FULL",
            started_at=started_at, error_message=str(exc), secret=api_key, location=location,
        )
        raise


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sync full Steam App ID catalog into BigQuery.")
    parser.add_argument("--env-file", type=Path, default=None)
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO, format="%(asctime)s %(levelname)s [%(name)s] %(message)s")
    run_applist_sync(env_file=args.env_file)
    return 0


if __name__ == "__main__":
    sys.exit(main())
