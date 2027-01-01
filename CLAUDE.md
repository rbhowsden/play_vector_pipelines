# Play Vector Pipelines — Coding Guardrails

Simplicity above all. These are straightforward API → Parquet → BigQuery loaders. The shortest, flattest code you can read in one pass wins.

## 1. Structure: 1 File Per Sync
- **Flat package layout** (`<platform>/<pkg>/`, no `src/` nesting, no per-script `run_*.py` wrappers).
- **Shared per platform (at most 2 tiny files):**
  - `http_client.py` — retries on transient 5xx/429, polite pacing, secret redaction.
  - `bq.py` — env defaults, free Parquet loader (`enable_list_inference=True`), `ensure_table` / `load_sql` helpers, partition-expiration guard, and `pipeline_runs` audit helper.
- **1 self-contained file per sync** (`sync_applist.py`, `sync_details.py`, `sync_reviews.py`, etc.): fetch → Parquet → BigQuery in one linear file, with multi-line SQL in `sql/*.sql`.
- **No wrapper classes or split layers** (`*Client`, `BigQuery*Store`, `Settings`/`Config` dataclasses, `*Record`/`*Stats` dataclasses). Plain functions, dicts/tuples, and direct `bq.query(...)` are enough.
- **Size gate:** If a new Tier 1 API → BQ sync exceeds ~200 lines or 1 file, stop and justify why before writing code.

## 2. Two Pipeline Tiers
- **Tier 1 (Catalog / small sync, <100k rows, <15 min):** 1 file, hardcoded constants, simple `load_parquet` + SQL `MERGE`/overwrite. No adaptive pacing, no retry frameworks beyond `http_client`, no extra CLI flags.
- **Tier 2 (Multi-hour rate-limited crawl, e.g. Steam reviews/players/friends/owned-games/wishlists):** May include batch flushing, wave loops, partition-pruned `MERGE` (`steamid_bucket IN (...)`), `Ctrl+C` buffer flush, and 429 cooldown/pacing. Still lives in 1 self-contained file per sync.

## 3. Trust the API — Crash Loudly
- **No defensive micro-helpers** (`_safe_int`, `_safe_float`, `_clean_str`, `isinstance(..., dict)` checks, or `try/except: return None` fallbacks). Silently coercing broken fields into `NULL` hides real API changes.
- Let Python, PyArrow schemas, and BigQuery `NOT NULL` / column types validate data and fail loudly.
- Add a quirk guard **only** for a real production bug you actually hit (e.g. Steam's unpaired UTF-16 surrogates, out-of-range Unix timestamps, `X-eresult` headers, Epic's `2099` sentinel dates), with a 1-line comment explaining why.
- Prefer a **1-line batch sanity check** (e.g. `assert len(rows) > 100_000`) over field-by-field validation when an empty `200 OK` response would hurt.

## 4. BigQuery Rules
- **Clean names:** Production tables in `play-vector.<platform>` (no redundant platform prefix or `_raw` suffix); ephemeral staging tables in `play-vector.<platform>_staging`.
- **Free Parquet loads only:** Always use `load_table_from_file(..., SourceFormat.PARQUET)` with `enable_list_inference=True` — never paid streaming inserts. Let Parquet `WRITE_TRUNCATE` define staging schemas.
- **Formal BQ schemas at the top of each sync file:** Define table schemas once with `bigquery.SchemaField(...)` lists at module level and create tables via `bq.create_table(..., exists_ok=True)` (`ensure_table` in `bq.py`). Never duplicate `pa.schema(...)` or write per-sync `*_to_arrow_table()` functions — use `load_rows_parquet()` / `rows_to_arrow_table()` in `bq.py`, which derive the PyArrow schema directly from the BigQuery schema.
- **SQL in `sql/*.sql` files:** Put multi-line `INSERT`, `MERGE`, and `SELECT` queries in `<pkg>/sql/*.sql` and load them via `load_sql(...)` so they get real SQL syntax highlighting and can be copy-pasted straight into BigQuery Console.
- **Native timestamps:** Store native `TIMESTAMP` / `DATE` columns (no duplicate `*_unix` shadow columns unless an existing table already has one).
- **Keep real operational guardrails:** Secret redaction in logs/`pipeline_runs.error_message`, inner `try/except` around `FAILED` run logging, stalled-cursor guards on pagination, partition-expiration checks on historical append tables, and `Ctrl+C` flush without double-flushing on error.

## 5. CLI & Config
- Read only secrets/project/dataset from `os.environ` (via `load_dotenv()`). Hardcode stable constants (like Steam's 50,000 `GetAppList` page size).
- Keep only CLI flags that Cloud Run jobs or real workflows actually pass. No speculative `--dry-run`, `--skip-*`, or unused toggles unless requested.

## 6. Tests
- **Default to zero unit tests for Tier 1 syncs.** Smoke-test against the real API/staging table instead.
- **Keep only high-signal tests:** Real API quirks (`X-eresult`, privacy flags, UTF-16 surrogates, out-of-range timestamps, cursor termination), deduplication, Parquet serialization roundtrips, secret redaction, 429 pacing/cooldown recovery, partition-expiration rejection, and `Ctrl+C` flush safety.
- **Never write** mocked BigQuery/HTTP wiring tests, `ensure_tables` DDL mock tests, or SQL-substring grep tests.
