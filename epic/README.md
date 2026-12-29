# Epic Games Store Catalog -> BigQuery Pipeline

Daily-cadence pipeline for syncing the full Epic Games Store US catalog (~29,500+ offers across base games, editions, DLCs, bundles, demos, and software), deep metadata, media URLs, pricing & sale windows, weekly free-game giveaways, live storefront chart rankings, sandbox-level player ratings/polls, achievements, supported languages, and PC/Mac system requirements into BigQuery—matching the sliced-table pattern of `xbox/`, `nintendo/`, and `playstation/`, and ready for local runs or serverless **GCP Cloud Run Jobs + Cloud Scheduler**.

No API keys, OAuth tokens, cookies, or headless browsers are required.

## Verified First-Party Endpoints Used

* **Catalog, Tags & Sandbox Enrichment (`POST https://store.epicgames.com/graphql`)** — Active first-party Epic storefront GraphQL API (replaces the retired `graphql.epicgames.com/graphql`). Returns `Catalog.searchStore` inline with full `longDescription`, `catalogNs.ageGatings` (ESRB/PEGI/CERO/USK), `tags` (genres, features, platforms, EA Play subscriptions, `usersay` poll tags), `keyImages` (cover art, `featuredMedia` screenshots, `heroCarouselVideo`), `price(country: "US")`, and `promotions`.
* **Free Games Giveaways (`GET https://store-site-backend-static-ipv4.ak.epicgames.com/freeGamesPromotions`)** — Unguarded Akamai CDN JSON feed for active & upcoming weekly / Holiday Vault 100%-off giveaways.
* **Live Storefront Charts (`GET https://store-site-backend-static-ipv4.ak.epicgames.com/storefrontLayout`)** — Unguarded Akamai CDN JSON feed returning live ranked positions for *Top Sellers*, *Most Played*, *Top Upcoming Wishlisted*, *Top Player Rated*, *Top New Releases*, *Top Free to Play*, *Most Popular*, *Trending*, *Top Add-Ons*, *Top Demos*, *Featured Discounts*, *Epic First Run*, and *Recently Updated* in 1 request.

> **Note on datacenter IPs:** `store.epicgames.com/graphql` sits behind Cloudflare while the two Akamai feeds do not. Plain `requests` succeeds directly from residential IPs; if a Cloud Run execution ever encounters `403` from Cloudflare on datacenter IP ranges, either run the job locally against BigQuery (like the Steam reviews backfill) or route egress through an approved residential/static proxy.

## Pipeline Stages (`run_daily_pipeline.py`)

1. **Full Catalog, Tags, Free Games, Media, Pricing & Charts Sweep (`run_catalog_sync.py`)**
   * Refreshes `epic_tags` (~178 tags across `genre`, `feature`, `epicfeature`, `platform`, `event`, `subscription`, `usersay`) in 2 GraphQL calls.
   * Fetches active/upcoming free giveaway windows from Akamai `freeGamesPromotions` (1 call) and live chart rankings from Akamai `storefrontLayout` (1 call).
   * **`--mode full`** (default): Losslessly harvests 100% of all ~29,500+ US offers despite `searchStore`'s 40-item page cap and ~10,000-offset timeout ceiling by partitioning across disjoint millisecond-exact `effectiveDate` intervals and recursively bisecting any bucket exceeding `EPIC_MAX_BUCKET_SIZE=7000` (~740 GraphQL requests total, ~3–5 minutes).
   * **`--mode daily`** (fast bounded alternative): Walks `lastModifiedDate DESC` and `releaseDate DESC` within `EPIC_DAILY_LOOKBACK_DAYS=30`.
   * Immediately populates/merges `epic_offers`, `epic_games`, `epic_media`, `epic_pricing` + `epic_pricing_history`, and `epic_rankings` + `epic_rankings_history`, and seeds/flags changed `namespace`s in `epic_sandboxes` with `needs_enrichment = TRUE`.
2. **Batched Sandbox Enrichment (`run_details_sync.py`)**
   * Deduplicates enrichment by **`namespace` (`sandboxId`)** rather than `offer_id` (~2x–3x fewer calls) and batches **`EPIC_DETAILS_BATCH_SIZE=15` sandboxes per single aliased GraphQL POST** combining:
     * `RatingsPolls.getProductResult` — 0–5 `average_rating`, structured player poll breakdown (`poll_results_json`), and `poll_max_votes` / `poll_total_votes` volume proxies.
     * `Achievement.productAchievementsRecordBySandbox` — EOS `product_id`, total/base/DLC achievement counts, and total XP.
     * `Product.sandbox.configuration (... on StoreConfiguration)` — audio & text supported languages, Windows & macOS minimum/recommended system requirements, homepage & social links, and OpenCritic flag (works on both legacy titles and newer self-published games where `store-content` returns 404).
   * Flushes every 500 sandboxes to BigQuery (constant-memory and Ctrl+C safe), updating `epic_sandboxes`, `epic_ratings`, and hash-gated `epic_ratings_history`.
   * Daily pipeline defaults to `--details-limit 2500 --refresh-stale-days 14`, automatically keeping player ratings fresh across the entire catalog on a 14-day rolling window (~165 batched requests, <1 minute/day).

## BigQuery Tables (Auto-Created in `{GCP_PROJECT}.{BQ_DATASET}`, default `play-vector.epic_raw`)

| Table / View | Partition / Cluster | Purpose |
| :--- | :--- | :--- |
| `epic_tags` | — | Tag ID -> display name and group (`genre`, `feature`, `epicfeature`, `platform`, `event`, `subscription`, `usersay`). |
| `epic_offers` | Clustered by `offer_id, namespace` | Master Offer ID registry with discovery sources, slugs, and `last_modified_date`. |
| `epic_games` | Clustered by `offer_id, namespace` | Static/slow-changing offer metadata (short/long descriptions, dev/pub/seller, dates, offer/platform/feature flags, categories, tags, ESRB & regional age ratings, item/dependency links, `raw_json`). |
| `epic_media` | Clustered by `offer_id` | Tall/wide box art, thumbnail, logo, `featuredMedia` screenshot URLs, `heroCarouselVideo` IDs and cover URLs. |
| `epic_pricing` | Clustered by `offer_id` | Latest US pricing, active/upcoming sale windows, and active/upcoming **Free Games giveaway** windows (`pricing_hash`). |
| `epic_pricing_history` | Partitioned by `DAY(snapshot_at)`, clustered by `offer_id` | Append-only price, discount, and free-giveaway history (writes only when `pricing_hash` changes). |
| `epic_rankings` | Clustered by `offer_id` | Latest live chart positions (`top_sellers_rank`, `most_played_rank`, `top_wishlisted_rank`, `top_player_rated_rank`, `top_new_releases_rank`, `top_free_to_play_rank`, `most_popular_rank`, `trending_rank`, `top_addons_rank`, `top_demos_rank`, featured flags, `rankings_hash`). |
| `epic_rankings_history` | Partitioned by `DAY(snapshot_at)`, clustered by `offer_id` | Append-only storefront chart history (writes when ranked or when `rankings_hash` changes). |
| `epic_sandboxes` | Clustered by `namespace` | Per-sandbox enrichment: EOS `product_id`, audio/text languages, Windows/macOS specs, social/homepage links, achievement counts & XP, `needs_enrichment`, `raw_json`. |
| `epic_ratings` | Clustered by `namespace` | Latest Epic Player Rating (`average_rating`), poll vote totals (`poll_total_votes`, `poll_max_votes`), top poll tags, and `poll_results_json` (`ratings_hash`). |
| `epic_ratings_history` | Partitioned by `DAY(snapshot_at)`, clustered by `namespace` | Append-only player rating & poll history (writes when rated or when `ratings_hash` changes). |
| `epic_sandbox_offer_map` (View) | — | Maps `namespace`, `eos_product_id`, and `catalog_item_id` -> `offer_id` (mirrors `xbox_title_product_map` & `nintendo_title_sku_map`). |
| `pipeline_runs` | — | Audit log for catalog and details sync runs. |

*(Ephemeral `*_staging` tables are also auto-created and overwritten with `WRITE_TRUNCATE` during merges.)*

## Local Setup & Commands

```powershell
# 1. Configure .env (optional — defaults to play-vector.epic_raw)
Copy-Item .env.example .env

# 2. Authenticate BigQuery locally
gcloud auth application-default login

# 3. Smoke-test discovery & batched sandbox enrichment without touching BigQuery
python run_catalog_sync.py --mode daily --max-pages 2 --dry-run
python run_catalog_sync.py --mode full --max-requests 5 --dry-run
python run_details_sync.py --limit 15 --dry-run

# 4. Initial full backfill (all ~29.5k US offers + all unique sandboxes)
python run_catalog_sync.py --mode full
python run_details_sync.py

# 5. Daily full catalog/pricing/charts/free-games sweep + dirty/rolling sandbox enrichment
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
gcloud run jobs execute epic-daily-sync --region us-central1 --project play-vector --wait
```
