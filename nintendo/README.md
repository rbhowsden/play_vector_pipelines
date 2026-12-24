# Nintendo US Store Catalog -> BigQuery Pipeline

Daily-cadence pipeline for syncing the full Nintendo US Store catalog (Nintendo Switch, Nintendo Switch 2, DLCs, ROM Bundles, Upgrade Packs, and Physical editions), deep product metadata, media URLs, pricing & promo windows, popularity/trending rankings, and change history into BigQuery—matching the sliced-table pattern of `xbox/` and `playstation/` and ready for local runs or serverless **GCP Cloud Run Jobs + Cloud Scheduler**.

No private API keys, OAuth tokens, cookies, or headless browsers are required.

## Pipeline Stages (`run_daily_pipeline.py`)

1. **Full Catalog, Media, Pricing & Rankings Sweep (`run_catalog_sync.py`)**
   * **`--mode full`** (default): Losslessly harvests 100% of Nintendo's public US Algolia index (`store_game_en_us`, ~37,600+ games, DLCs, bundles, and upgrade packs) despite Algolia's 1,000-hit per-query cap, using disjoint flat-AND facet and price-bisection partitioning.
   * **`--mode daily`** (fast bounded alternative): Walks the `store_game_en_us_release_des` replica for upcoming/pre-order titles and releases within `NINTENDO_DAILY_LOOKBACK_DAYS=30`.
   * Because Algolia returns pricing (including promo start/end windows), popularity/trending rankings, and Cloudinary gallery assets inline, Stage 1 immediately populates/refreshes `nintendo_products`, `nintendo_games` (catalog columns), `nintendo_media`, `nintendo_pricing` + `nintendo_pricing_history`, and `nintendo_rankings` + `nintendo_rankings_history`, while flagging newly discovered SKUs (or changed `url_key`s) with `needs_detail_refresh = TRUE`.
2. **Deep Product Enrichment (`run_details_sync.py`)**
   * Fetches structured Next.js JSON (`https://www.nintendo.com/_next/data/{buildId}/us/store/products/{url_key}.json`) for dirty/unenriched products (and optional `--refresh-stale-days` rolling freshness), automatically refreshing `buildId` if Nintendo deploys mid-run.
   * Flushes every 500 products to BigQuery (constant-memory and Ctrl+C safe).
   * Layers deep metadata onto `nintendo_games`: full plain-text/HTML descriptions, Switch/Switch 2 hardware Title IDs (`application_id` & `title_ids`), `product_code`, per-platform ROM sizes (`HAC` Switch 1 & `BEE` Switch 2), supported languages, Switch 2 backwards-compatibility status, NSO Expansion Pack flags (`free_with_ex_nso`), and parent/DLC/bundle/variation SKU links (`dlc_skus`, `base_software_skus`, `bundled_skus`, `variation_skus`).
   * Exposes `nintendo_title_sku_map` to join hardware Title IDs (`0100...` / `0400...`) directly onto Store `sku` and `nsuid` (mirroring `xbox_title_product_map` and `ps_title_concept_map`).

## BigQuery Tables (Auto-Created in `{GCP_PROJECT}.{BQ_DATASET}`, default `play-vector.nintendo_raw`)

| Table / View | Partition / Cluster | Purpose |
| :--- | :--- | :--- |
| `nintendo_products` | Clustered by `sku` | Master US Store SKU registry (`sku`, `nsuid`, `url_key`, discovery sources, `needs_detail_refresh`). |
| `nintendo_games` | Clustered by `sku` | Catalog + deep metadata (Switch/Switch 2 flags, DLC/bundle/upgrade flags, genres, features, accessibility tags, ways to play, NSO features, ESRB, full descriptions, Title IDs, `HAC`/`BEE` ROM sizes, languages, Switch 2 compatibility, SKU relationship graphs, raw JSON). |
| `nintendo_media` | Clustered by `sku` | Resolved `https://assets.nintendo.com/...` hero/square art, screenshot URLs, and MP4/HLS trailer URLs. |
| `nintendo_pricing` | Clustered by `sku` | Latest regular & discounted pricing (`original_price_cents`, `final_price_cents`, `sale_price_cents`, `discount_pct`, `promo_start_at`/`promo_end_at`, `pricing_hash`). |
| `nintendo_pricing_history` | Partitioned by `DAY(snapshot_at)`, clustered by `sku` | Append-only price & promotion history (writes only when `pricing_hash` changes). |
| `nintendo_rankings` | Clustered by `sku` | Latest Nintendo demand/velocity signals (`popularity_rank`, `trending_rank`, `not_bad_score`, `featured_product`, `rankings_hash`). |
| `nintendo_rankings_history` | Partitioned by `DAY(snapshot_at)`, clustered by `sku` | Append-only ranking history (writes only when `rankings_hash` changes). |
| `nintendo_title_sku_map` (View) | — | Maps hardware `title_id` -> `sku`, `nsuid`, `product_code` (mirrors `xbox_title_product_map`). |
| `pipeline_runs` | — | Audit log for catalog and details sync runs. |

*(Ephemeral `*_staging` tables are also auto-created and overwritten with `WRITE_TRUNCATE` during merges.)*

## Local Setup & Commands

```powershell
# 1. Configure .env (optional — defaults to play-vector.nintendo_raw)
Copy-Item .env.example .env

# 2. Authenticate BigQuery locally
gcloud auth application-default login

# 3. Smoke-test discovery without touching BigQuery
python run_catalog_sync.py --mode daily --max-pages 2 --dry-run
python run_catalog_sync.py --mode full --dry-run

# 4. Initial full backfill (discover all ~37.6k items + pricing/rankings/media, then enrich _next/data details)
python run_catalog_sync.py --mode full
python run_details_sync.py

# 5. Daily full pricing/rankings/catalog sweep + dirty detail enrichment (capped at 2,000/day by default)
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
gcloud run jobs execute nintendo-daily-sync --region us-central1 --project play-vector --wait
```
