"""Daily full Steam App ID sync -> staging Parquet -> apps_history diff + MERGE into apps."""

from __future__ import annotations

import argparse
import logging
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
from google.cloud import bigquery

from .bq import (
    bq_env,
    ensure_datasets,
    ensure_pipeline_runs,
    load_parquet,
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

_STAGING_SCHEMA = pa.schema([
    pa.field("appid", pa.int64(), nullable=False),
    pa.field("name", pa.string(), nullable=True),
    pa.field("app_type", pa.string(), nullable=False),
    pa.field("last_modified", pa.timestamp("us", tz="UTC"), nullable=True),
    pa.field("price_change_number", pa.int64(), nullable=False),
    pa.field("synced_at", pa.timestamp("us", tz="UTC"), nullable=False),
])


def fetch_apps(http: SteamHttpClient, *, max_results: int = 50000) -> list[dict]:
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
                by_appid[appid] = {
                    "appid": appid,
                    "name": str(item.get("name") or ""),
                    "app_type": app_type,
                    "last_modified_unix": int(item.get("last_modified") or 0),
                    "price_change_number": int(item.get("price_change_number") or 0),
                }

            logger.info("GetAppList [%s] page %d: %d apps", app_type, page, len(batch))
            if not resp.get("have_more_results") or not batch:
                break
            next_last = int(resp.get("last_appid") or batch[-1]["appid"])
            if last_appid is not None and next_last <= last_appid:
                raise SteamApiError(f"GetAppList pagination stalled at last_appid={next_last}.")
            last_appid = next_last
    return list(by_appid.values())


def apps_to_arrow_table(apps: list[dict], synced_at: datetime) -> pa.Table:
    return pa.table(
        {
            "appid": [a["appid"] for a in apps],
            "name": [a["name"] for a in apps],
            "app_type": [a["app_type"] for a in apps],
            "last_modified": [
                datetime.fromtimestamp(a["last_modified_unix"], tz=timezone.utc) if a["last_modified_unix"] > 0 else None
                for a in apps
            ],
            "price_change_number": [a["price_change_number"] for a in apps],
            "synced_at": [synced_at] * len(apps),
        },
        schema=_STAGING_SCHEMA,
    )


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
    ensure_pipeline_runs(bq, ds_id, location)
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{apps_tbl}` (
        appid INT64 NOT NULL,
        name STRING,
        app_type STRING NOT NULL,
        last_modified TIMESTAMP,
        price_change_number INT64 NOT NULL,
        first_seen_at TIMESTAMP NOT NULL,
        updated_at TIMESTAMP NOT NULL,
        needs_detail_refresh BOOL NOT NULL
    ) CLUSTER BY appid
    """, location=location).result()
    bq.query(f"""
    CREATE TABLE IF NOT EXISTS `{history_tbl}` (
        observed_dt DATE NOT NULL,
        appid INT64 NOT NULL,
        change_type STRING NOT NULL,
        old_value STRING,
        new_value STRING
    ) PARTITION BY observed_dt CLUSTER BY appid, change_type
    """, location=location).result()

    run_id = uuid.uuid4().hex
    started_at = datetime.now(timezone.utc)
    logger.info("Starting applist sync run_id=%s", run_id)

    try:
        with SteamHttpClient(api_key, min_interval_seconds=interval) as http:
            apps = fetch_apps(http)
        assert apps, "Steam GetAppList returned 0 apps"

        load_parquet(bq, staging_tbl, apps_to_arrow_table(apps, started_at), location=location)

        history_job = bq.query(f"""
        INSERT INTO `{history_tbl}` (observed_dt, appid, change_type, old_value, new_value)
        SELECT DATE(S.synced_at), S.appid, c.change_type, c.old_value, c.new_value
        FROM `{staging_tbl}` S
        LEFT JOIN `{apps_tbl}` T ON T.appid = S.appid
        CROSS JOIN UNNEST([
            STRUCT('new_app' AS change_type, CAST(NULL AS STRING) AS old_value, S.name AS new_value),
            STRUCT('name', T.name, S.name),
            STRUCT('app_type', T.app_type, S.app_type),
            STRUCT('last_modified', FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', T.last_modified), FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', S.last_modified)),
            STRUCT('price_change_number', CAST(T.price_change_number AS STRING), CAST(S.price_change_number AS STRING))
        ]) c
        WHERE (T.appid IS NULL AND c.change_type = 'new_app')
           OR (T.appid IS NOT NULL AND c.change_type != 'new_app' AND c.old_value IS DISTINCT FROM c.new_value)
        """, location=location)
        history_job.result()
        history_inserted = int(history_job.num_dml_affected_rows or 0)

        merge_job = bq.query(f"""
        MERGE `{apps_tbl}` T USING `{staging_tbl}` S ON T.appid = S.appid
        WHEN MATCHED AND (
            T.name IS DISTINCT FROM S.name OR T.app_type IS DISTINCT FROM S.app_type
            OR T.last_modified IS DISTINCT FROM S.last_modified OR T.price_change_number IS DISTINCT FROM S.price_change_number
        ) THEN UPDATE SET
            name = S.name, app_type = S.app_type, last_modified = S.last_modified,
            price_change_number = S.price_change_number, updated_at = S.synced_at, needs_detail_refresh = TRUE
        WHEN NOT MATCHED THEN INSERT
            (appid, name, app_type, last_modified, price_change_number, first_seen_at, updated_at, needs_detail_refresh)
            VALUES (S.appid, S.name, S.app_type, S.last_modified, S.price_change_number, S.synced_at, S.synced_at, TRUE)
        """, location=location)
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
