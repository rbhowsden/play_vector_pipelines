# Play Vector Pipelines — Coding Conventions

These pipelines are straightforward API → Parquet → BigQuery loaders. Keep the code lean, direct, and easy to read in one pass.

## 1. No Overconservative Plumbing
- **Build for how we actually run it.** Don't add optional dependency-injection parameters (`store=None`, `client=None`, `now_fn=...`, `owns_http`) to orchestration functions just for unit tests — instantiate clients directly with `with SteamHttpClient(...) as http:` and mock via `unittest.mock.patch` in tests.
  - *Exception:* Long-running rate-limited crawlers (`owned-games`, `wishlist`, `reviews`) may keep `clock_fn` / `sleep_fn` where tests verify real cooldown/backoff timing without sleeping.
- **No dead CLI flags or env knobs.** Don't add `--dry-run`, `--max-pages`, `--output-parquet`, or boolean env toggles for things we always run one way. Hardcode stable constants (like Steam's 50,000 `GetAppList` page size).
- **No redundant guards.** Trust UTC from `datetime.now(timezone.utc)` instead of re-checking `tzinfo is None`. Don't check `if not rows:` in both the caller and the store method.

## 2. Package Layout & Entrypoints
- **Flat package layout** (`steam/steam_scraper/`, no `src/` nesting) so `python -m steam_scraper ...` and `python -m unittest discover -s tests` work out of the box with zero `PYTHONPATH` or `sys.path.insert` hacks.
- **One unified CLI dispatcher** (`steam_scraper/__main__.py`) — no per-script `run_*.py` wrapper files.

## 3. BigQuery Conventions
- **Clean dataset & table names:** Production tables live in `play-vector.<platform>` (e.g. `steam.apps`, `steam.app_details`, `steam.reviews` — no redundant `steam_` prefix or `_raw` suffix).
- **Separate staging dataset:** All ephemeral staging tables live in `play-vector.<platform>_staging` (e.g. `steam_staging.apps_staging`) so production datasets stay spotless in BigQuery Explorer.
- **Free Parquet loads only:** Always ingest via `load_table_from_file(..., SourceFormat.PARQUET)` — never paid streaming inserts. Let Parquet `WRITE_TRUNCATE` define staging table schemas instead of duplicating `_STAGING_BQ_SCHEMA` lists.
- **One timestamp format:** Store timestamps as native BigQuery `TIMESTAMP` (or `DATE` like `observed_dt` / `dt` for daily history/snapshots). Do not store duplicate `*_unix` shadow columns alongside `TIMESTAMP`.
- **Short, readable SQL:** Prefer flat `CROSS JOIN UNNEST([...])` + `WHERE` over deeply nested CTE/`CASE`/`ARRAY` blocks. Always partition-prune `MERGE` statements on large tables (e.g. `steamid_bucket IN (...)`).
- **Shared run log & helpers:** Use `bq_runs.py` (`BigQueryRunLog`, `PipelineRunRecord`, `ensure_utc`, `table_to_parquet_buffer`) across all pipelines — never copy-paste Parquet/UTC helpers or couple unrelated syncs to `BigQueryAppStore`. Always log uppercase `status` (`SUCCESS`, `FAILED`, `INTERRUPTED`).

## 4. Keep Real Operational Guardrails
Lean does **not** mean fragile. Always keep:
- Secret redaction (`redact_secrets`) before logging errors or writing `pipeline_runs.error_message`.
- Inner `try/except` around `FAILED` audit logging so a BigQuery outage never hides the real root-cause error.
- Stalled-cursor guards on paginated API loops.
- Clean `Ctrl+C` buffer flushing on long-running scrapers.

## 5. Tests
- **Test behavior that can actually break in production:** Steam API parsing & quirk handling (privacy flags, `X-eresult`, UTF-16 surrogates, out-of-range timestamps, cursor termination), deduplication, Parquet serialization roundtrips, and real operational guardrails (secret redaction, 429 pacing/cooldown recovery, partition-expiration rejection, `enable_list_inference`, zero-scan incremental appends, `Ctrl+C` flush without double-flushing on error).
- **Skip low-signal mock tests:** Do not write SQL-substring grep tests (`assertIn("MERGE ...", sql)`), `ensure_tables` DDL mock tests, or "mock called mock" wiring tests that only restate the implementation.
