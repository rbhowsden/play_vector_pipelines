# Play Vector Pipelines — Coding Conventions

See [CLAUDE.md](./CLAUDE.md) for the canonical repo-wide coding guardrails.

Summary of the standard layout for every platform:
- **Flat package layout** (`<platform>/<pkg>/`, no `src/` nesting) with one unified CLI dispatcher (`__main__.py`).
- **Two tiny shared modules per platform:** `http_client.py` (retries, pacing, secret redaction) and `bq.py` (env defaults, Parquet batch loader, `pipeline_runs` audit helper).
- **One self-contained file per sync** (`sync_*.py`): API fetch → PyArrow Parquet → BigQuery (formal `bigquery.SchemaField` schemas at the top + `sql/*.sql` files for queries). No separate `*Client`, `BigQuery*Store`, or `Config` wrapper classes.
- **Trust the API:** Let Python, PyArrow, and BigQuery schemas enforce types and crash on unexpected shapes. Only guard real production quirks (UTF-16 surrogates, bad timestamps, `X-eresult`, stalled cursors, partition expiration).
- **High-signal tests only:** Test real API quirks, Parquet roundtrips, secret redaction, and stateful 429/interrupt recovery — no mocked wiring or SQL-grep tests.
