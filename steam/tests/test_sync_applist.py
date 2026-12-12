"""Unit tests for BigQuery Parquet conversion, MERGE SQL, and daily sync orchestration."""

from __future__ import annotations

import io
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from steam_scraper.applist import AppRecord
from steam_scraper.bq_store import (
    MergeStats,
    PipelineRunRecord,
    apps_to_arrow_table,
    build_merge_sql,
    run_record_to_arrow_table,
)
from steam_scraper.config import Settings
from steam_scraper.sync_applist import compute_if_modified_since, run_applist_sync


def _make_settings() -> Settings:
    return Settings(
        steam_api_key="TEST_SECRET_KEY",
        gcp_project_id="my-gcp-project",
        bq_dataset="steam_raw",
        bq_location="US",
        request_interval_seconds=0.0,
        lookback_seconds=3600,
        applist_page_size=50000,
        include_games=True,
        include_dlc=False,
        include_software=False,
        include_videos=False,
        include_hardware=False,
    )


class TestBigQuerySerialization(unittest.TestCase):
    def test_apps_to_arrow_table_roundtrips_parquet(self) -> None:
        synced_at = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)
        apps = [
            AppRecord(1145360, "Hades", "game", 1758127023, 42),
            AppRecord(999, "Zero Modified", "game", 0, 0),
        ]
        table = apps_to_arrow_table(apps, synced_at)

        buf = io.BytesIO()
        pq.write_table(table, buf, compression="snappy")
        buf.seek(0)
        restored = pq.read_table(buf)

        self.assertEqual(restored.num_rows, 2)
        self.assertEqual(restored.column("appid").to_pylist(), [1145360, 999])
        self.assertIsNotNone(restored.column("last_modified").to_pylist()[0])
        self.assertIsNone(restored.column("last_modified").to_pylist()[1])

    def test_run_record_to_arrow_table_handles_nulls(self) -> None:
        now = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)
        rec = PipelineRunRecord(
            run_id="abc123",
            pipeline_name="applist",
            sync_mode="FULL",
            started_at=now,
            finished_at=now,
            status="SUCCESS",
            if_modified_since_unix=None,
            watermark_unix=int(now.timestamp()),
            apps_fetched=10,
            apps_inserted=10,
            apps_updated=0,
            error_message=None,
        )
        table = run_record_to_arrow_table(rec)
        buf = io.BytesIO()
        pq.write_table(table, buf)
        buf.seek(0)
        restored = pq.read_table(buf)
        self.assertEqual(restored.num_rows, 1)
        self.assertIsNone(restored.column("error_message").to_pylist()[0])
        self.assertIsNone(restored.column("if_modified_since_unix").to_pylist()[0])

    def test_merge_sql_flags_needs_detail_refresh_on_change_and_insert(self) -> None:
        sql = build_merge_sql("proj.ds.steam_apps", "proj.ds.steam_apps_staging")
        self.assertIn("IS DISTINCT FROM", sql)
        self.assertIn("needs_detail_refresh = TRUE", sql)
        self.assertIn("MERGE `proj.ds.steam_apps` AS T", sql)


class TestSyncOrchestration(unittest.TestCase):
    def test_compute_if_modified_since(self) -> None:
        self.assertEqual(
            compute_if_modified_since(None, full=False, explicit_since=None, lookback_seconds=3600),
            ("FULL", None),
        )
        self.assertEqual(
            compute_if_modified_since(10000, full=False, explicit_since=None, lookback_seconds=3600),
            ("INCREMENTAL", 6400),
        )
        self.assertEqual(
            compute_if_modified_since(10000, full=True, explicit_since=None, lookback_seconds=3600),
            ("FULL", None),
        )
        self.assertEqual(
            compute_if_modified_since(10000, full=False, explicit_since=500, lookback_seconds=3600),
            ("INCREMENTAL", 500),
        )

    def test_first_run_performs_full_sync_and_records_watermark(self) -> None:
        fixed_now = datetime(2026, 12, 11, 8, 0, 0, tzinfo=timezone.utc)
        applist = MagicMock()
        applist.fetch_apps.return_value = [
            AppRecord(1145360, "Hades", "game", 1758127023, 10),
        ]
        store = MagicMock()
        store.get_last_watermark.return_value = None
        store.upsert_apps.return_value = MergeStats(inserted=1, updated=0)

        result = run_applist_sync(
            _make_settings(),
            applist_client=applist,
            store=store,
            now_fn=lambda: fixed_now,
        )

        self.assertEqual(result.sync_mode, "FULL")
        self.assertIsNone(result.if_modified_since_unix)
        self.assertEqual(result.watermark_unix, int(fixed_now.timestamp()))
        self.assertEqual(result.apps_inserted, 1)
        store.ensure_tables.assert_called_once()
        store.upsert_apps.assert_called_once()
        store.record_run.assert_called_once()
        recorded: PipelineRunRecord = store.record_run.call_args[0][0]
        self.assertEqual(recorded.status, "SUCCESS")

    def test_incremental_run_uses_watermark_minus_lookback_and_skips_empty_upsert(self) -> None:
        fixed_now = datetime(2026, 12, 12, 8, 0, 0, tzinfo=timezone.utc)
        applist = MagicMock()
        applist.fetch_apps.return_value = []
        store = MagicMock()
        store.get_last_watermark.return_value = 1_700_003_600

        result = run_applist_sync(
            _make_settings(),
            applist_client=applist,
            store=store,
            now_fn=lambda: fixed_now,
        )

        self.assertEqual(result.sync_mode, "INCREMENTAL")
        self.assertEqual(result.if_modified_since_unix, 1_700_000_000)
        self.assertEqual(result.apps_fetched, 0)
        store.upsert_apps.assert_not_called()
        store.record_run.assert_called_once()

    def test_failure_records_failed_run_with_redacted_error(self) -> None:
        fixed_now = datetime(2026, 12, 12, 8, 0, 0, tzinfo=timezone.utc)
        applist = MagicMock()
        applist.fetch_apps.side_effect = RuntimeError("boom key=TEST_SECRET_KEY")
        store = MagicMock()
        store.get_last_watermark.return_value = 1_700_000_000

        with self.assertRaises(RuntimeError):
            run_applist_sync(
                _make_settings(),
                applist_client=applist,
                store=store,
                now_fn=lambda: fixed_now,
            )

        store.record_run.assert_called_once()
        recorded: PipelineRunRecord = store.record_run.call_args[0][0]
        self.assertEqual(recorded.status, "FAILED")
        self.assertIsNone(recorded.watermark_unix)
        self.assertNotIn("TEST_SECRET_KEY", recorded.error_message or "")

    def test_max_pages_rejected_without_dry_run(self) -> None:
        with self.assertRaises(ValueError):
            run_applist_sync(_make_settings(), dry_run=False, max_pages=1)

    def test_dry_run_writes_parquet_without_touching_bigquery(self) -> None:
        fixed_now = datetime(2026, 12, 12, 8, 0, 0, tzinfo=timezone.utc)
        applist = MagicMock()
        applist.fetch_apps.return_value = [
            AppRecord(10, "Counter-Strike", "game", 1700000000, 1),
        ]
        store = MagicMock()
        with tempfile.TemporaryDirectory() as tmpdir:
            out_path = Path(tmpdir) / "apps.parquet"
            result = run_applist_sync(
                _make_settings(),
                dry_run=True,
                max_pages=1,
                output_parquet=out_path,
                applist_client=applist,
                store=store,
                now_fn=lambda: fixed_now,
            )
            self.assertTrue(result.dry_run)
            self.assertTrue(out_path.exists())
            table = pq.read_table(out_path)
            self.assertEqual(table.num_rows, 1)
            store.ensure_tables.assert_not_called()
            store.upsert_apps.assert_not_called()


if __name__ == "__main__":
    unittest.main()
