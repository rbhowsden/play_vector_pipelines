"""Unit tests for BigQuery Parquet conversion, MERGE/history SQL, and daily sync orchestration."""

from __future__ import annotations

import io
import unittest
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pyarrow.parquet as pq

from steam_scraper.applist import AppRecord
from steam_scraper.bq_runs import PipelineRunRecord, run_record_to_arrow_table
from steam_scraper.bq_store import (
    BigQueryAppStore,
    MergeStats,
    apps_to_arrow_table,
    build_apps_history_insert_sql,
    build_merge_sql,
)
from steam_scraper.config import Settings
from steam_scraper.sync_applist import run_applist_sync


def _make_settings() -> Settings:
    return Settings(
        steam_api_key="TEST_SECRET_KEY",
        gcp_project_id="my-gcp-project",
        bq_dataset="steam",
        bq_location="US",
        request_interval_seconds=0.0,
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
        self.assertNotIn("last_modified_unix", restored.column_names)

    def test_run_record_to_arrow_table_handles_nulls(self) -> None:
        now = datetime(2026, 12, 11, 12, 0, 0, tzinfo=timezone.utc)
        rec = PipelineRunRecord(
            run_id="abc123",
            pipeline_name="applist",
            sync_mode="FULL",
            started_at=now,
            finished_at=now,
            status="success",
            records_fetched=10,
            records_inserted=10,
            records_updated=0,
            error_message=None,
        )
        table = run_record_to_arrow_table(rec)
        buf = io.BytesIO()
        pq.write_table(table, buf)
        buf.seek(0)
        restored = pq.read_table(buf)
        self.assertEqual(restored.num_rows, 1)
        self.assertEqual(restored.column("status").to_pylist()[0], "SUCCESS")
        self.assertIsNone(restored.column("error_message").to_pylist()[0])
        self.assertIn("records_fetched", restored.column_names)
        self.assertNotIn("if_modified_since_unix", restored.column_names)
        self.assertNotIn("watermark_unix", restored.column_names)

    def test_merge_sql_flags_needs_detail_refresh_on_change_and_insert(self) -> None:
        sql = build_merge_sql("proj.steam.apps", "proj.steam_staging.apps_staging")
        self.assertIn("T.last_modified IS DISTINCT FROM S.last_modified", sql)
        self.assertIn("updated_at = S.synced_at", sql)
        self.assertNotIn("last_modified_unix", sql)
        self.assertNotIn("last_synced_at", sql)
        self.assertIn("needs_detail_refresh = TRUE", sql)
        self.assertIn("MERGE `proj.steam.apps` AS T", sql)

    def test_apps_history_sql_logs_one_row_per_changed_field_with_date(self) -> None:
        sql = build_apps_history_insert_sql(
            "proj.steam.apps_history",
            "proj.steam.apps",
            "proj.steam_staging.apps_staging",
        )
        self.assertIn("INSERT INTO `proj.steam.apps_history`", sql)
        self.assertIn("DATE(S.synced_at) AS observed_dt", sql)
        for change_type in ("'new_app'", "'name'", "'app_type'", "'last_modified'", "'price_change_number'"):
            self.assertIn(change_type, sql)

    def test_ensure_tables_creates_apps_history_and_staging_dataset(self) -> None:
        mock_bq = MagicMock()
        store = BigQueryAppStore(project_id="p", dataset="steam", client=mock_bq)
        store.ensure_tables()
        created_datasets = [call.args[0].dataset_id for call in mock_bq.create_dataset.call_args_list]
        self.assertEqual(created_datasets, ["steam", "steam_staging"])
        created = {call.args[0].table_id: call.args[0] for call in mock_bq.create_table.call_args_list}
        self.assertEqual(created["apps_history"].dataset_id, "steam")
        self.assertEqual(created["apps_history"].time_partitioning.field, "observed_dt")
        self.assertEqual(created["apps_history"].clustering_fields, ["appid", "change_type"])
        self.assertEqual(store.staging_table_id, "p.steam_staging.apps_staging")


class TestSyncOrchestration(unittest.TestCase):
    def test_run_always_performs_full_sync_and_records_run(self) -> None:
        fixed_now = datetime(2026, 12, 11, 8, 0, 0, tzinfo=timezone.utc)
        applist = MagicMock()
        applist.fetch_apps.return_value = [
            AppRecord(1145360, "Hades", "game", 1758127023, 10),
        ]
        store = MagicMock()
        store.upsert_apps.return_value = MergeStats(inserted=1, updated=0, history_inserted=1)
        run_log = MagicMock()

        result = run_applist_sync(
            _make_settings(),
            applist_client=applist,
            store=store,
            run_log=run_log,
            now_fn=lambda: fixed_now,
        )

        self.assertEqual(result.sync_mode, "FULL")
        self.assertEqual(result.apps_inserted, 1)
        self.assertEqual(result.history_inserted, 1)
        store.ensure_tables.assert_called_once()
        store.upsert_apps.assert_called_once()
        run_log.ensure_table.assert_called_once()
        run_log.record_run.assert_called_once()
        recorded: PipelineRunRecord = run_log.record_run.call_args[0][0]
        self.assertEqual(recorded.status, "SUCCESS")
        self.assertEqual(recorded.records_fetched, 1)

    def test_empty_fetch_skips_upsert_and_records_success(self) -> None:
        fixed_now = datetime(2026, 12, 12, 8, 0, 0, tzinfo=timezone.utc)
        applist = MagicMock()
        applist.fetch_apps.return_value = []
        store = MagicMock()
        run_log = MagicMock()

        result = run_applist_sync(
            _make_settings(),
            applist_client=applist,
            store=store,
            run_log=run_log,
            now_fn=lambda: fixed_now,
        )

        self.assertEqual(result.sync_mode, "FULL")
        self.assertEqual(result.apps_fetched, 0)
        store.upsert_apps.assert_not_called()
        run_log.record_run.assert_called_once()

    def test_failure_records_failed_run_with_redacted_error(self) -> None:
        fixed_now = datetime(2026, 12, 12, 8, 0, 0, tzinfo=timezone.utc)
        applist = MagicMock()
        applist.fetch_apps.side_effect = RuntimeError("boom key=TEST_SECRET_KEY")
        store = MagicMock()
        run_log = MagicMock()

        with self.assertRaises(RuntimeError):
            run_applist_sync(
                _make_settings(),
                applist_client=applist,
                store=store,
                run_log=run_log,
                now_fn=lambda: fixed_now,
            )

        run_log.record_run.assert_called_once()
        recorded: PipelineRunRecord = run_log.record_run.call_args[0][0]
        self.assertEqual(recorded.status, "FAILED")
        self.assertNotIn("TEST_SECRET_KEY", recorded.error_message or "")


if __name__ == "__main__":
    unittest.main()
