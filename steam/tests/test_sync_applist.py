"""Unit tests for BigQuery Parquet serialization and failed-run secret redaction."""

from __future__ import annotations

import io
import unittest
from datetime import datetime, timezone
from unittest.mock import patch

import pyarrow.parquet as pq

from steam_scraper.applist import AppRecord
from steam_scraper.bq_runs import PipelineRunRecord, run_record_to_arrow_table
from steam_scraper.bq_store import apps_to_arrow_table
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


class TestAppListSerializationAndRunLog(unittest.TestCase):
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

    def test_run_record_to_arrow_table_handles_nulls_and_uppercases_status(self) -> None:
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
        buf = io.BytesIO()
        pq.write_table(run_record_to_arrow_table(rec), buf)
        buf.seek(0)
        restored = pq.read_table(buf)

        self.assertEqual(restored.num_rows, 1)
        self.assertEqual(restored.column("status").to_pylist()[0], "SUCCESS")
        self.assertIsNone(restored.column("error_message").to_pylist()[0])

    @patch("steam_scraper.sync_applist.SteamHttpClient")
    @patch("steam_scraper.sync_applist.AppListClient")
    @patch("steam_scraper.sync_applist.BigQueryRunLog")
    @patch("steam_scraper.sync_applist.BigQueryAppStore")
    def test_failure_records_failed_run_with_redacted_error(
        self, _mock_store_cls, mock_runs_cls, mock_applist_cls, _mock_http_cls
    ) -> None:
        mock_applist_cls.return_value.fetch_apps.side_effect = RuntimeError("boom key=TEST_SECRET_KEY")
        run_log = mock_runs_cls.return_value

        with self.assertRaises(RuntimeError):
            run_applist_sync(_make_settings())

        run_log.record_run.assert_called_once()
        recorded: PipelineRunRecord = run_log.record_run.call_args[0][0]
        self.assertEqual(recorded.status, "FAILED")
        self.assertNotIn("TEST_SECRET_KEY", recorded.error_message or "")


if __name__ == "__main__":
    unittest.main()
