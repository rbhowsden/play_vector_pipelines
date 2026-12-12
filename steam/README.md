# Steam Catalog → BigQuery Pipeline

Clean, daily-cadence pipeline for syncing Steam App IDs from `IStoreService/GetAppList/v1` into BigQuery using free Parquet batch loads and idempotent `MERGE` upserts.

## How Daily Sync Works

1. **First run (automatic backfill):** Sees no prior successful watermark in `pipeline_runs`, fetches all Steam games (~3–4 paginated API calls), batch-loads them via Parquet into `steam_apps_staging`, and `MERGE`s them into `steam_apps`.
2. **Every daily run after that (incremental):** Reads the last `SUCCESS` watermark from `pipeline_runs`, subtracts a 1-hour overlap (`STEAM_LOOKBACK_SECONDS=3600`) to protect against clock skew, and queries `GetAppList(if_modified_since=...)` (typically 1 API call).
3. **Ready for metadata enrichment:** New apps and any app whose `name`, `last_modified_unix`, or `price_change_number` changed are automatically flagged `needs_detail_refresh = TRUE` so a downstream `IStoreBrowseService/GetItems` job knows exactly which apps to fetch next.

## BigQuery Tables (Auto-Created)

| Table | Purpose |
| :--- | :--- |
| `steam_apps` | Master App ID registry, clustered by `appid`, with `first_seen_at`, `last_synced_at`, and `needs_detail_refresh`. |
| `steam_apps_staging` | Ephemeral Parquet batch-load staging table (`WRITE_TRUNCATE` each run). |
| `pipeline_runs` | Run audit log + incremental watermark store (appended via free Parquet batch load). |

## Setup

### 1. Create `.env`
Copy `.env.example` to `.env` and fill in your Steam Web API key and GCP project:

```powershell
Copy-Item .env.example .env
```

Required variables:
- `STEAM_API_KEY` — from https://steamcommunity.com/dev/apikey
- `GCP_PROJECT_ID` — your Google Cloud project ID
- `BQ_DATASET` — BigQuery dataset name (defaults to `steam_raw`, auto-created if missing)

### 2. Authenticate to BigQuery
Locally, authenticate Application Default Credentials once:

```powershell
gcloud auth application-default login
```

*(Alternatively, set `GOOGLE_APPLICATION_CREDENTIALS` in `.env` to a service account JSON key with BigQuery Data Editor + BigQuery Job User roles. On Cloud Run Jobs / GCE VMs, IAM handles auth automatically with no key file.)*

### 3. Test & Run

```powershell
# 1. Dry-run 1 page from Steam (verifies STEAM_API_KEY without touching BigQuery)
python run_applist_sync.py --dry-run --max-pages 1

# 2. Initial full sync into BigQuery (auto-detects first run)
python run_applist_sync.py

# 3. Daily incremental sync (exact same command!)
python run_applist_sync.py

# Force a full refresh anytime (e.g. monthly sanity check)
python run_applist_sync.py --full
```

## Running Tests

```powershell
python -m unittest discover -s tests -v
```
