# Steam Catalog → BigQuery Pipeline

Clean, daily-cadence pipeline for syncing the full Steam game catalog, store metadata, image/screenshot URLs, and change history into BigQuery—ready to run locally or serverless on **GCP Cloud Run Jobs + Cloud Scheduler**.

## Pipeline Stages (`python -m steam_scraper daily`)

1. **App ID Discovery (`IStoreService/GetAppList/v1`)**
   * Always pulls the full Steam catalog across all 5 types (`games`, `dlc`, `software`, `videos`, `hardware` — ~10 calls/day) so both `last_modified` and `price_change_number` updates (including sales/discounts) are caught every day.
   * Loads Parquet into `{BQ_STAGING_DATASET}.apps_staging`, logs 1 row per field change (`new_app`, `name`, `app_type`, `last_modified`, `price_change_number`) into `apps_history`, and runs an idempotent `MERGE` into `apps`, flagging new/modified apps with `needs_detail_refresh = TRUE`.
2. **Reference Lookups (`GetTagList` & `GetStoreCategories`)**
   * Refreshes `tags` (~446 tags) and `categories` (~72 categories) in 2 API calls.
3. **Chunked Metadata & Change History (`IStoreBrowseService/GetItems/v1`)**
   * Batches 100 App IDs per Steam API call and flushes every 2,500 apps to BigQuery so large backfills are constant-memory and 100% resumable.
   * Writes latest state into `app_details`, appends a row to `app_details_history` **only when `content_hash` changes**, and resets `needs_detail_refresh = FALSE`.
   * Rolling freshness (`--refresh-stale-days 30 --details-limit 10000`) automatically keeps review counts, pricing, and discounts fresh across all 200k+ games on a 30-day cycle after the initial backfill.

## BigQuery Tables (Auto-Created in `{GCP_PROJECT_ID}.{BQ_DATASET}`; Staging Tables in `{GCP_PROJECT_ID}.{BQ_STAGING_DATASET}`)

| Table | Partition / Cluster | Purpose |
| :--- | :--- | :--- |
| `apps` | Clustered by `appid` | Current-state App ID registry with `app_type`, `last_modified`, `price_change_number`, `first_seen_at`, `updated_at`, and `needs_detail_refresh`. |
| `apps_history` | Partitioned by `observed_dt`, clustered by `appid, change_type` | Append-only per-field change log (`observed_dt`, `appid`, `change_type`, `old_value`, `new_value`). |
| `tags` | — | Tag ID → tag name lookup table. |
| `categories` | — | Store category ID → display name lookup table. |
| `app_details` | Clustered by `appid` | Latest full store metadata per app (descriptions, weighted tags, prices, release dates, review stats, pre-resolved cover/screenshot/trailer CDN URLs, `raw_json`). |
| `app_details_history` | Partitioned by `DATE(snapshot_at)`, clustered by `appid` | Append-only change history for point-in-time ML features (only writes when `content_hash` changes). |
| `reviews` | Partitioned by `YEAR(timestamp_created)`, clustered by `appid, author_steamid, recommendationid` | Core review table (text, `voted_up`, `refunded`, `playtime_at_review`, timestamps). |
| `reviews_edits` | Partitioned by `YEAR(timestamp_updated)`, clustered by `appid, recommendationid, timestamp_updated` | Append-only edited review snapshots from incremental runs. |
| `review_metrics` | Partitioned by `YEAR(timestamp_created)`, clustered by `appid, recommendationid` | Disposable query-time signals (`votes_up`, `votes_funny`, `weighted_vote_score`, `comment_count`, `primarily_steam_deck`, live `author_*` stats). Captured once on first insert; safe to `DROP` anytime (pass `--skip-metrics`). |
| `review_sync_state` | Clustered by `appid` | Per-game two-track state (`high_watermark_updated_unix`, `backfill_cursor`, `backfill_complete`, velocity `tier`). |
| `pipeline_runs` | — | Audit log for pipeline sync runs. |

## Local Setup & Commands

```powershell
# 1. Configure .env
Copy-Item .env.example .env

# 2. Authenticate BigQuery locally
gcloud auth application-default login

# 3. Catalog + Metadata commands
python -m steam_scraper applist
python -m steam_scraper details --limit 500
python -m steam_scraper daily --details-limit 10000 --refresh-stale-days 30

# 4. Reviews backfill (run locally against BigQuery state tables; Ctrl+C flushes cleanly!)
# Round 1: Breadth-first 5 pages (500 reviews/game) across games with >= 100 reviews
python -m steam_scraper reviews --mode backfill --min-reviews 100 --max-pages-per-app 5 --max-calls 5000

# Daily incremental updates for already-initialized games (updates ONLY core reviews)
python -m steam_scraper reviews --mode incremental --max-calls 5000

# Both tracks together (incremental first, remaining budget spent on backfill)
python -m steam_scraper reviews --mode both --max-calls 10000 --max-pages-per-app 10

# 5. Player graph, owned games & wishlists
python -m steam_scraper players
python -m steam_scraper friends --interval 1.5
python -m steam_scraper owned-games --interval 2.7
python -m steam_scraper wishlist

# Run unit tests
python -m unittest discover -s tests -v
```

## Automated Daily Deployment (GCP Cloud Run Jobs + Cloud Scheduler)

Deploys the containerized pipelines into GCP using **Secret Manager** (for `STEAM_API_KEY`), a least-privilege service account, **Cloud Run Jobs**, and daily **Cloud Scheduler** triggers:

```powershell
# Catalog & game metadata daily job (04:00 America/Los_Angeles)
.\deploy\deploy_cloud_run.ps1 -ProjectId play-vector -Region us-central1

# Reviews daily incremental + steady backfill job (05:00 America/Los_Angeles)
.\deploy\deploy_reviews_cloud_run.ps1 -ProjectId play-vector -Region us-central1
```

To run a manual execution immediately after deploying:
```powershell
gcloud run jobs execute steam-daily-sync --region us-central1 --project play-vector --wait
```
