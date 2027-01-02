# PlayStation Store → BigQuery Pipeline

Daily-cadence pipeline for syncing the PlayStation Store concept catalog, game metadata, media URLs, pricing, subscriptions, star ratings, child editions/bundles, and change history into BigQuery—ready to run locally or serverless on **GCP Cloud Run Jobs + Cloud Scheduler**.

## Pipeline Stages (`python -m ps_scraper daily`)

1. **Concept Discovery (`categoryGridRetrieve` GraphQL)**
   * Daily mode queries `last_thirty_days` and `next_thirty_days`; full mode sweeps all price buckets + upcoming releases.
   * Loads Parquet into `{BQ_STAGING_DATASET}.concepts_staging` and merges into `concepts`, flagging newly discovered concepts with `needs_detail_refresh = TRUE`.
2. **Batched Concept Details (`catalog/v2/concepts`, 500 concepts/request)**
   * Sweeps concepts in batches of 500 and flushes every 2,500 concepts via Parquet staging tables.
   * Splits payloads into `games`, `media`, `pricing` (+ `pricing_history`), `subscriptions` (+ `subscriptions_history`), and `ratings` (+ `ratings_history`), and maintains the `title_concept_map` view.
   * `pricing_hash` hashes only core price and discount fields (`is_free`, `original_price_cents`, `final_price_cents`, `discount_pct`, `plus_final_price_cents`, `plus_discount_pct`) so trending/promo metadata churn doesn't spam history.
3. **Child Products (`catalog/v2/concepts/{id}/products`)**
   * Run on demand via `python -m ps_scraper products` for multi-edition concepts (and optional `--include-addons` or `--all`).
   * Merges into `products` (+ `products_history`) and feeds newly discovered bundle entitlement concept IDs back into `concepts`.

## BigQuery Tables (Auto-Created in `{GCP_PROJECT_ID}.{BQ_DATASET}`; Staging Tables in `{GCP_PROJECT_ID}.{BQ_STAGING_DATASET}`)

| Table / View | Partition / Cluster | Purpose |
| :--- | :--- | :--- |
| `concepts` | Clustered by `concept_id` | Current-state concept registry with discovery sources and refresh flags. |
| `games` | Clustered by `concept_id` | Latest static/slow-changing game metadata, platforms, compatibility flags, genres, and product ID lists. |
| `media` | Clustered by `concept_id` | Cover, background, logo, screenshot, and trailer URLs. |
| `pricing` | Clustered by `concept_id` | Latest primary SKU retail & PS Plus pricing, discounts, and active promo metadata. |
| `pricing_history` | Partitioned by `DATE(snapshot_at)`, clustered by `concept_id` | Append-only price/discount change log (writes only when `pricing_hash` changes). |
| `subscriptions` | Clustered by `concept_id` | Active subscription catalog memberships (`PS_PLUS_DOWNLOAD`, `PS_PLUS_STREAM`, `UBISOFT_PLUS`, etc.). |
| `subscriptions_history` | Partitioned by `DATE(snapshot_at)`, clustered by `concept_id` | Append-only subscription catalog entry/exit history. |
| `ratings` | Clustered by `concept_id` | Latest star rating score, total count, and 1–5 star distribution. |
| `ratings_history` | Partitioned by `DATE(snapshot_at)`, clustered by `concept_id` | Append-only star rating history (writes only when `ratings_hash` changes). |
| `products` | Clustered by `concept_id, product_id` | Child editions, bundles, and add-ons per concept. |
| `products_history` | Partitioned by `DATE(snapshot_at)`, clustered by `concept_id, product_id` | Append-only product change history (writes only when `content_hash` changes). |
| `player_sync_state` | Clustered by `account_id_bucket, account_id` (100 buckets, `0..99`) | Player crawl state, seed sources, presence/platform pre-screening (`presence_public`, `primary_platform`, `is_plus`, `last_online_at`), and privacy flags. |
| `players` | Clustered by `account_id_bucket, account_id` | Latest batched profile & presence state (`online_id`, `is_plus`, `languages`, `presence_public`, `primary_platform`, `last_online_at`). |
| `player_friends` | Range-partitioned by `account_id_bucket` (`0..100`, interval 10), clustered by `account_id, friend_account_id` | Directed player friend-list graph edges. |
| `player_games_snapshots` | Partitioned by `DATE(dt)`, clustered by `account_id, concept_id, title_id` | Append-only PS4/PS5 game playtime snapshots (`play_count`, `play_duration_seconds`, `service`, `first_played_at`, `last_played_at`). |
| `player_games_sync_log` | Partitioned by `DATE(dt)`, clustered by `account_id` | Per-sync player game-history visibility, game count, and most recent activity. |
| `title_concept_map` | View | Maps `title_id` (`CUSA`/`PPSA`) → `concept_id` for successful game records. |
| `pipeline_runs` | — | Audit log for pipeline sync runs. |

## Local Setup & Commands

```powershell
# 1. Configure .env
Copy-Item .env.example .env

# 2. Authenticate BigQuery locally
gcloud auth application-default login

# 3. Initial full catalog discovery + full details sweep
python -m ps_scraper concepts --mode full
python -m ps_scraper details

# 4. Daily pipeline (recent/upcoming discovery + full concept details sweep)
python -m ps_scraper daily

# 5. Child products (editions / bundles / add-ons)
python -m ps_scraper products
python -m ps_scraper products --include-addons

# 6. Player pre-screening (100 accounts/call; userProfile/v1 limit is 300 req / 15 min)
python -m ps_scraper players --interval 3.1
python -m ps_scraper owned-games --mode sweep --only-public-presence --interval 0.5
python -m ps_scraper friends --seed-from-friends --limit 1000

# Run unit tests
python -m unittest discover -s tests -v
```

## Automated Daily Deployment (GCP Cloud Run Jobs + Cloud Scheduler)

Deploys the containerized daily pipeline into GCP using **Secret Manager** (for `PSN_NPSSO`), a least-privilege service account, **Cloud Run Jobs**, and a daily **Cloud Scheduler** trigger:

```powershell
.\deploy\deploy_cloud_run.ps1 -ProjectId play-vector -Region us-central1
```

To trigger a manual run immediately after deploying:
```powershell
gcloud run jobs execute ps-daily-sync --region us-central1 --project play-vector --wait
```
