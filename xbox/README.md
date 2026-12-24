# Xbox Store Catalog -> BigQuery Pipeline

Daily-cadence pipeline for syncing the Xbox Store game catalog, metadata, media URLs, pricing, subscriptions (Game Pass / EA Play / Ubisoft+), ratings, and change history into BigQuery—matching the sliced-table pattern of `playstation/` and ready for local runs or serverless **GCP Cloud Run Jobs + Cloud Scheduler**.

No API keys, OAuth tokens, or cookies are required for storefront catalog ingestion.

## Pipeline Stages (`run_daily_pipeline.py`)

1. **Product ID Discovery (`run_catalog_sync.py`)**
   * **`--mode full`** (initial backfill): Paginates the full Xbox Store catalog (~18,300+ games) via `POST https://emerald.xboxservices.com/xboxcomfd/browse` (`x-ms-api-version: 1.1`) using continuation tokens (`EncodedCT`), plus live Game Pass / EA Play SIGL feeds from `catalog.gamepass.com/sigls/v2`.
   * **`--mode daily`** (incremental default): Walks `emerald.xboxservices.com/xboxcomfd/browse` sorted by `ReleaseDate desc` (capturing TBA / upcoming titles and releases from the last `XBOX_DAILY_LOOKBACK_DAYS=30` days), plus live Game Pass / EA Play SIGLs.
   * Merges discovered `BigId`s into `xbox_products`, tracking `first_source`, `sources`, `first_seen_at`, `last_synced_at`, and flagging new titles with `needs_detail_refresh = TRUE`.
2. **Batch Metadata & Change-History Sweep (`run_details_sync.py`)**
   * Fetches live Game Pass / EA Play SIGL membership maps (5 lightweight GET requests), then sweeps target `product_id`s in batches of 50 via `GET https://displaycatalog.mp.microsoft.com/v7.0/products?bigIds=...` (~370 requests for the full catalog).
   * Flushes every 2,500 products to BigQuery (constant-memory and Ctrl+C safe).
   * Splits each product into static/slow-changing tables (`xbox_games`, `xbox_media`) and hash-gated fast-changing slices (`xbox_pricing`, `xbox_subscriptions`, `xbox_ratings`) with day-partitioned append-only history tables that only record rows when their SHA-256 slice hash changes.
   * Extracts `XboxTitleId` from `AlternateIds` and exposes `xbox_title_product_map` so future Xbox Live social/achievement pipelines (`python-xbox`) can join directly onto Store `product_id`s.

## BigQuery Tables (Auto-Created in `{GCP_PROJECT}.{BQ_DATASET}`, default `play-vector.xbox_raw`)

| Table / View | Partition / Cluster | Purpose |
| :--- | :--- | :--- |
| `xbox_products` | Clustered by `product_id` | Master Store Product ID (`BigId`) registry with discovery sources and `needs_detail_refresh`. |
| `xbox_games` | Clustered by `product_id` | Static/slow-changing metadata (descriptions, dev/publisher, release date, platforms, technical/multiplayer capabilities, ESRB ratings, categories, franchises, `xbox_title_ids`, bundle/add-on links, `raw_json`). |
| `xbox_media` | Clustered by `product_id` | Normalized `https://` box art, poster, hero art, logo, screenshot URLs, and HLS/DASH trailer URLs. |
| `xbox_pricing` | Clustered by `product_id` | Latest regular & member-discounted pricing (`original_price_cents`, `final_price_cents`, `discount_pct`, `member_final_price_cents`, `promo_start_at`/`promo_end_at`, `pricing_hash`). |
| `xbox_pricing_history` | Partitioned by `DAY(snapshot_at)`, clustered by `product_id` | Append-only price & promotion history (writes only when `pricing_hash` changes). |
| `xbox_subscriptions` | Clustered by `product_id` | Latest Game Pass / EA Play / Ubisoft+ membership (`subscription_brands`, `subscription_pass_ids`, `in_game_pass`, `in_ea_play`, `in_ubisoft_plus`, `subscriptions_hash`). |
| `xbox_subscriptions_history` | Partitioned by `DAY(snapshot_at)`, clustered by `product_id` | Append-only subscription entry/exit history (writes only when a title is in or changes subscription state). |
| `xbox_ratings` | Clustered by `product_id` | Latest aggregate star ratings & counts across `AllTime`, `30Days`, and `7Days` (`ratings_hash`). |
| `xbox_ratings_history` | Partitioned by `DAY(snapshot_at)`, clustered by `product_id` | Append-only rating history (writes only when `ratings_hash` changes). |
| `xbox_title_product_map` (View) | — | Maps `xbox_title_id` -> `product_id` for joining future Xbox Live social/achievement tables (mirrors `ps_title_concept_map`). |
| `pipeline_runs` | — | Audit log for catalog and details sync runs. |

*(Ephemeral `*_staging` tables are also auto-created and overwritten with `WRITE_TRUNCATE` during merges.)*

## Local Setup & Commands

```powershell
# 1. Configure .env (optional — defaults to play-vector.xbox_raw)
Copy-Item .env.example .env

# 2. Authenticate BigQuery locally
gcloud auth application-default login

# 3. Smoke-test discovery without touching BigQuery
python run_catalog_sync.py --mode daily --max-pages 2 --dry-run

# 4. Initial full backfill (discover all ~18.3k games, then enrich all details)
python run_catalog_sync.py --mode full
python run_details_sync.py --only-dirty

# 5. Daily incremental discovery + full metadata/pricing/subscriptions/ratings sweep
python run_daily_pipeline.py

# 6. Run unit tests
python -m unittest discover -s tests -v
```

## Automated Daily Deployment (GCP Cloud Run Jobs + Cloud Scheduler)

```powershell
.\deploy\deploy_cloud_run.ps1 -ProjectId play-vector -Region us-central1
```

Trigger a manual run immediately after deploying:
```powershell
gcloud run jobs execute xbox-daily-sync --region us-central1 --project play-vector --wait
```
