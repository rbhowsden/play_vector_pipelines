"""Unit tests for Steam reviews client, two-table Parquet schemas, and two-track sync."""

from __future__ import annotations

import io
import json
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow.parquet as pq
from google.cloud import bigquery

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from steam_scraper.bq_reviews_store import (
    AppReviewSyncState,
    BigQueryReviewsStore,
    ReviewsFlushStats,
    build_new_metrics_insert_sql,
    build_reviews_merge_sql,
    build_seed_state_sql,
    dedupe_reviews,
    reviews_to_core_arrow_table,
    reviews_to_metrics_arrow_table,
    states_to_arrow_table,
)
from steam_scraper.config import Settings
from steam_scraper.reviews import PURCHASE_TYPE_ALL, ReviewPage, ReviewsClient, parse_review
from steam_scraper.sync_reviews import run_reviews_sync

_SAMPLE_RAW_REVIEW = {
    "recommendationid": "243665517",
    "author": {
        "steamid": "76561198018193537",
        "num_reviews": 37,
        "playtime_forever": 535,
        "playtime_last_two_weeks": 535,
        "playtime_at_review": 505,
        "last_played": 1797106588,
    },
    "language": "english",
    "review": "Screw you, dad",
    "timestamp_created": 1797104766,
    "timestamp_updated": 1797104766,
    "voted_up": True,
    "votes_up": 4,
    "votes_funny": 2,
    "weighted_vote_score": 0.65,
    "comment_count": 1,
    "steam_purchase": True,
    "received_for_free": False,
    "written_during_early_access": False,
    "primarily_steam_deck": True,
    "refunded": True,
}


def _make_settings() -> Settings:
    return Settings(
        steam_api_key="SECRET_KEY",
        gcp_project_id="play-vector",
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
        reviews_interval_seconds=0.0,
        reviews_flush_size=100,
        reviews_overlap_seconds=300,
    )


def _make_state(
    appid: int,
    *,
    high_watermark: int | None = None,
    backfill_cursor: str | None = None,
    backfill_complete: bool = False,
) -> AppReviewSyncState:
    return AppReviewSyncState(
        appid=appid,
        tier="HOT",
        catalog_review_count=1000,
        last_synced_catalog_review_count=None,
        high_watermark_updated_unix=high_watermark,
        backfill_cursor=backfill_cursor,
        backfill_floor_updated_unix=None,
        backfill_complete=backfill_complete,
        total_pages_fetched=0,
        total_reviews_fetched=0,
        last_incremental_at=None,
        last_backfill_at=None,
    )


class TestReviewsClientAndSchemas(unittest.TestCase):
    def test_parse_review_splits_core_and_metrics_fields(self) -> None:
        rec = parse_review(1145360, _SAMPLE_RAW_REVIEW)
        self.assertEqual(rec.recommendationid, "243665517")
        self.assertEqual(rec.appid, 1145360)
        self.assertEqual(rec.author_steamid, "76561198018193537")
        self.assertTrue(rec.refunded)
        self.assertTrue(rec.primarily_steam_deck)
        self.assertEqual(rec.playtime_at_review, 505)
        self.assertEqual(rec.votes_up, 4)
        self.assertAlmostEqual(rec.weighted_vote_score or 0.0, 0.65)

    def test_fetch_page_stops_on_repeating_cursor_or_empty_page(self) -> None:
        http = MagicMock()
        http.get_json.return_value = {
            "response": {
                "reviews": [_SAMPLE_RAW_REVIEW],
                "cursor": "SAME_CURSOR",
                "total_matching": 1,
            }
        }
        client = ReviewsClient(http)
        page = client.fetch_page(1145360, cursor="SAME_CURSOR")
        self.assertEqual(len(page.reviews), 1)
        self.assertIsNone(page.next_cursor)
        sent_payload = json.loads(http.get_json.call_args.kwargs["params"]["input_json"])
        self.assertEqual(sent_payload["purchase_type"], PURCHASE_TYPE_ALL)
        self.assertFalse(http.get_json.call_args.kwargs["include_key"])

    def test_fetch_page_stops_on_first_page_when_total_matching_reached(self) -> None:
        http = MagicMock()
        r1 = dict(_SAMPLE_RAW_REVIEW, recommendationid="1")
        r2 = dict(_SAMPLE_RAW_REVIEW, recommendationid="2")

        http.get_json.return_value = {
            "response": {"reviews": [r1, r2], "cursor": "NEXT_CUR", "total_matching": 2}
        }
        client = ReviewsClient(http)
        page = client.fetch_page(1145360, cursor="*")
        self.assertIsNone(page.next_cursor)

        http.get_json.return_value = {
            "response": {"reviews": [r1, r2], "cursor": "NEXT_CUR", "total_matching": 500}
        }
        page = client.fetch_page(1145360, cursor="*")
        self.assertEqual(page.next_cursor, "NEXT_CUR")

        http.get_json.return_value = {
            "response": {"reviews": [r1, r2], "cursor": "NEXT_CUR", "total_matching": 0}
        }
        page = client.fetch_page(1145360, cursor="*")
        self.assertEqual(page.next_cursor, "NEXT_CUR")

        http.get_json.return_value = {
            "response": {"reviews": [r1, r2], "cursor": "CUR_P3", "total_matching": 2}
        }
        page = client.fetch_page(1145360, cursor="CUR_P2")
        self.assertEqual(page.next_cursor, "CUR_P3")

    def test_parquet_roundtrips_and_column_split(self) -> None:
        now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        rec_ok = parse_review(1145360, _SAMPLE_RAW_REVIEW)
        rec_zero_ts = parse_review(
            1145360,
            dict(_SAMPLE_RAW_REVIEW, recommendationid="999", timestamp_created=0, timestamp_updated=0),
        )

        core = reviews_to_core_arrow_table([rec_ok, rec_zero_ts], now)
        metrics = reviews_to_metrics_arrow_table([rec_ok, rec_zero_ts], now)
        states = states_to_arrow_table([_make_state(1145360)], now)

        # Verify requested table split: refunded in core, silent/live fields in metrics.
        self.assertIn("refunded", core.column_names)
        self.assertNotIn("votes_up", core.column_names)
        self.assertNotIn("primarily_steam_deck", core.column_names)
        self.assertIn("votes_up", metrics.column_names)
        self.assertIn("primarily_steam_deck", metrics.column_names)
        self.assertNotIn("refunded", metrics.column_names)

        for tbl in (core, metrics, states):
            buf = io.BytesIO()
            pq.write_table(tbl, buf, compression="snappy")
            buf.seek(0)
            restored = pq.read_table(buf)
            self.assertEqual(restored.num_rows, tbl.num_rows)

    def test_dedupe_reviews_keeps_newest_updated(self) -> None:
        r_old = parse_review(1145360, dict(_SAMPLE_RAW_REVIEW, review="old", timestamp_updated=100))
        r_new = parse_review(1145360, dict(_SAMPLE_RAW_REVIEW, review="edited", timestamp_updated=200))
        deduped = dedupe_reviews([r_old, r_new])
        self.assertEqual(len(deduped), 1)
        self.assertEqual(deduped[0].review, "edited")

    def test_sql_builders_enforce_partition_pruning_and_new_only_metrics(self) -> None:
        merge_sql = build_reviews_merge_sql("p.d.steam_reviews", "p.d.stg")
        self.assertIn("@min_month_start", merge_sql)
        self.assertIn("refunded = S.refunded", merge_sql)
        metrics_sql = build_new_metrics_insert_sql("p.d.metrics", "p.d.mstg", "p.d.steam_reviews")
        self.assertIn("WHERE T.recommendationid IS NULL", metrics_sql)
        seed_sql = build_seed_state_sql("p.d.state", "p.d.details")
        self.assertIn("THEN 'HOT'", seed_sql)
        self.assertIn("is_coming_soon = FALSE", seed_sql)
        self.assertIn("T.high_watermark_updated_unix IS NULL", seed_sql)

    def test_ensure_tables_rejects_partition_expiration(self) -> None:
        mock_bq = MagicMock()
        bad_tbl = MagicMock()
        bad_tbl.time_partitioning.expiration_ms = 5184000000
        mock_bq.get_table.return_value = bad_tbl

        store = BigQueryReviewsStore(project_id="p", dataset="d", client=mock_bq)
        with self.assertRaises(RuntimeError):
            store.ensure_tables()

    def test_ensure_tables_uses_year_partitioning(self) -> None:
        mock_bq = MagicMock()
        ok_tbl = MagicMock()
        ok_tbl.time_partitioning.expiration_ms = None
        mock_bq.get_table.return_value = ok_tbl

        store = BigQueryReviewsStore(project_id="p", dataset="d", client=mock_bq)
        store.ensure_tables()

        created = {
            call.args[0].table_id: call.args[0]
            for call in mock_bq.create_table.call_args_list
        }
        self.assertEqual(
            created["steam_reviews"].time_partitioning.type_,
            bigquery.TimePartitioningType.YEAR,
        )
        self.assertEqual(
            created["steam_reviews_edits"].time_partitioning.type_,
            bigquery.TimePartitioningType.YEAR,
        )
        self.assertEqual(
            created["steam_reviews_edits"].time_partitioning.field,
            "timestamp_updated",
        )
        self.assertEqual(
            created["steam_review_metrics"].time_partitioning.type_,
            bigquery.TimePartitioningType.YEAR,
        )

    def test_flush_incremental_chunk_appends_without_scanning_reviews(self) -> None:
        mock_bq = MagicMock()
        reviews_tbl = MagicMock(num_rows=100)
        metrics_tbl = MagicMock(num_rows=100)
        reviews_tbl_after = MagicMock(num_rows=101)
        metrics_tbl_after = MagicMock(num_rows=101)
        mock_bq.get_table.side_effect = [reviews_tbl, metrics_tbl, reviews_tbl_after, metrics_tbl_after]

        store = BigQueryReviewsStore(project_id="p", dataset="d", client=mock_bq)
        now = datetime(2026, 12, 24, 0, 0, 0, tzinfo=timezone.utc)
        r_new = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="new1", timestamp_created=10500, timestamp_updated=10500))
        r_edit = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="edit1", timestamp_created=5000, timestamp_updated=10600))

        stats = store.flush_incremental_chunk([r_new], [r_edit], [_make_state(10, high_watermark=10600)], now)

        self.assertEqual(stats.reviews_inserted, 1)
        self.assertEqual(stats.reviews_updated, 1)
        self.assertEqual(stats.metrics_inserted, 1)
        loaded_tables = [call.args[1] for call in mock_bq.load_table_from_file.call_args_list]
        self.assertIn("p.d.steam_reviews", loaded_tables)
        self.assertIn("p.d.steam_review_metrics", loaded_tables)
        self.assertIn("p.d.steam_reviews_edits", loaded_tables)
        # Only review_sync_state MERGE should run; zero queries against steam_reviews.
        for q_call in mock_bq.query.call_args_list:
            self.assertNotIn("steam_reviews`", q_call.args[0])

    def test_verify_batch_integrity_passes_and_catches_mismatch(self) -> None:
        mock_bq = MagicMock()
        mock_query = MagicMock()
        mock_query.result.return_value = [
            {
                "total_rows": 500,
                "distinct_recs": 500,
                "distinct_apps": 2,
                "min_created_at": datetime(2017, 2, 1, tzinfo=timezone.utc),
                "max_created_at": datetime(2026, 12, 12, tzinfo=timezone.utc),
            }
        ]
        mock_bq.query.return_value = mock_query
        metrics_tbl = MagicMock()
        metrics_tbl.num_rows = 500
        mock_bq.get_table.return_value = metrics_tbl

        store = BigQueryReviewsStore(project_id="p", dataset="d", client=mock_bq)
        v = store.verify_batch_integrity(
            reviews_before=0,
            metrics_before=0,
            expected_reviews_added=500,
            expected_metrics_added=500,
        )
        self.assertEqual(v.reviews_delta, 500)
        self.assertEqual(v.duplicate_rows, 0)

        with self.assertRaises(RuntimeError):
            store.verify_batch_integrity(
                reviews_before=0,
                metrics_before=0,
                expected_reviews_added=1000,
                expected_metrics_added=1000,
            )


class TestTwoTrackReviewsSync(unittest.TestCase):
    def test_backfill_initializes_watermark_and_saves_cursor(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        r1 = parse_review(1145360, dict(_SAMPLE_RAW_REVIEW, recommendationid="1", timestamp_updated=2000))
        r2 = parse_review(1145360, dict(_SAMPLE_RAW_REVIEW, recommendationid="2", timestamp_updated=1500))
        r3 = parse_review(1145360, dict(_SAMPLE_RAW_REVIEW, recommendationid="3", timestamp_updated=1000))

        client = MagicMock()
        client.fetch_page.side_effect = [
            ReviewPage(1145360, [r1, r2], next_cursor="CUR_P2", total_matching=3),
            ReviewPage(1145360, [r3], next_cursor=None, total_matching=3),
        ]

        state = _make_state(1145360)
        store = MagicMock()
        store.get_table_row_counts.return_value = (0, 0)
        store.get_backfill_candidates.return_value = [state]
        store.flush_backfill_chunk.side_effect = lambda revs, sts, scraped_at, skip_metrics=False: ReviewsFlushStats(
            reviews_inserted=len(revs),
            reviews_updated=0,
            metrics_inserted=0 if skip_metrics else len(revs),
            states_updated=len(sts),
        )
        runs_store = MagicMock()

        res = run_reviews_sync(
            _make_settings(),
            mode="backfill",
            max_pages_per_app=5,
            reviews_client=client,
            reviews_store=store,
            runs_store=runs_store,
            now_fn=lambda: fixed_now,
        )

        self.assertEqual(res.api_calls, 2)
        self.assertEqual(res.reviews_inserted, 3)
        self.assertEqual(res.apps_completed_backfill, 1)
        self.assertEqual(state.high_watermark_updated_unix, 2000)
        self.assertTrue(state.backfill_complete)
        self.assertIsNone(state.backfill_cursor)

    def test_backfill_respects_max_pages_per_app_across_multiple_apps(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        r1 = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="1", timestamp_updated=2000))
        r2 = parse_review(20, dict(_SAMPLE_RAW_REVIEW, recommendationid="2", timestamp_updated=3000))

        client = MagicMock()
        client.fetch_page.side_effect = [
            ReviewPage(10, [r1], next_cursor="CUR_10_P2", total_matching=500),
            ReviewPage(20, [r2], next_cursor="CUR_20_P2", total_matching=500),
        ]

        s1 = _make_state(10)
        s2 = _make_state(20)
        store = MagicMock()
        store.get_table_row_counts.return_value = (0, 0)
        store.get_backfill_candidates.return_value = [s1, s2]
        store.flush_backfill_chunk.side_effect = (
            lambda revs, sts, scraped_at, skip_metrics=False: ReviewsFlushStats(len(revs), 0, len(revs), len(sts))
        )
        runs_store = MagicMock()

        res = run_reviews_sync(
            _make_settings(),
            mode="backfill",
            max_pages_per_app=1,
            max_calls=4,
            reviews_client=client,
            reviews_store=store,
            runs_store=runs_store,
            now_fn=lambda: fixed_now,
        )

        self.assertEqual(res.apps_touched, 2)
        self.assertEqual(res.api_calls, 2)
        self.assertEqual(s1.backfill_cursor, "CUR_10_P2")
        self.assertEqual(s2.backfill_cursor, "CUR_20_P2")

    def test_backfill_target_pages_per_app_stops_at_total_cap(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        r1 = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="1", timestamp_updated=2000))
        r2 = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="2", timestamp_updated=1500))

        client = MagicMock()
        client.fetch_page.side_effect = [
            ReviewPage(10, [r1], next_cursor="CUR_P4", total_matching=1000),
            ReviewPage(10, [r2], next_cursor="CUR_P5", total_matching=1000),
        ]

        # App already has 3 pages fetched; target is 5 -> should fetch exactly 2 more pages and stop.
        s1 = _make_state(10, high_watermark=5000, backfill_cursor="CUR_P3")
        s1.total_pages_fetched = 3
        store = MagicMock()
        store.get_table_row_counts.return_value = (0, 0)
        store.get_backfill_candidates.return_value = [s1]
        store.flush_backfill_chunk.side_effect = (
            lambda revs, sts, scraped_at, skip_metrics=False: ReviewsFlushStats(len(revs), 0, len(revs), len(sts))
        )
        runs_store = MagicMock()

        res = run_reviews_sync(
            _make_settings(),
            mode="backfill",
            target_pages_per_app=5,
            reviews_client=client,
            reviews_store=store,
            runs_store=runs_store,
            now_fn=lambda: fixed_now,
        )

        self.assertEqual(res.api_calls, 2)
        self.assertEqual(s1.total_pages_fetched, 5)
        self.assertFalse(s1.backfill_complete)
        self.assertEqual(s1.backfill_cursor, "CUR_P5")
        self.assertEqual(store.get_backfill_candidates.call_args.kwargs["max_total_pages"], 5)

    def test_backfill_stops_multipage_when_total_matching_reached_without_empty_call(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        r1 = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="1", timestamp_updated=3000))
        r2 = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="2", timestamp_updated=2000))
        r3 = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="3", timestamp_updated=1000))

        client = MagicMock()
        client.fetch_page.side_effect = [
            ReviewPage(10, [r1, r2], next_cursor="CUR_P2", total_matching=3),
            ReviewPage(10, [r3], next_cursor="CUR_P3", total_matching=3),
        ]

        state = _make_state(10)
        store = MagicMock()
        store.get_table_row_counts.return_value = (0, 0)
        store.get_backfill_candidates.return_value = [state]
        store.flush_backfill_chunk.side_effect = (
            lambda revs, sts, scraped_at, skip_metrics=False: ReviewsFlushStats(len(revs), 0, len(revs), len(sts))
        )
        runs_store = MagicMock()

        res = run_reviews_sync(
            _make_settings(),
            mode="backfill",
            reviews_client=client,
            reviews_store=store,
            runs_store=runs_store,
            now_fn=lambda: fixed_now,
        )

        self.assertEqual(res.api_calls, 2)
        self.assertEqual(res.reviews_inserted, 3)
        self.assertEqual(res.apps_completed_backfill, 1)
        self.assertTrue(state.backfill_complete)
        self.assertIsNone(state.backfill_cursor)
        self.assertEqual(client.fetch_page.call_count, 2)

    def test_backfill_resumed_app_does_not_stop_early_on_shrunk_total_matching(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        r1 = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="1", timestamp_updated=2000))

        client = MagicMock()
        client.fetch_page.return_value = ReviewPage(10, [r1], next_cursor="CUR_P6", total_matching=1)

        state = _make_state(10, high_watermark=5000, backfill_cursor="CUR_P5")
        state.total_pages_fetched = 5
        state.total_reviews_fetched = 500
        store = MagicMock()
        store.get_table_row_counts.return_value = (0, 0)
        store.get_backfill_candidates.return_value = [state]
        store.flush_backfill_chunk.side_effect = (
            lambda revs, sts, scraped_at, skip_metrics=False: ReviewsFlushStats(len(revs), 0, len(revs), len(sts))
        )
        runs_store = MagicMock()

        run_reviews_sync(
            _make_settings(),
            mode="backfill",
            max_pages_per_app=1,
            reviews_client=client,
            reviews_store=store,
            runs_store=runs_store,
            now_fn=lambda: fixed_now,
        )

        self.assertFalse(state.backfill_complete)
        self.assertEqual(state.backfill_cursor, "CUR_P6")

    def test_incremental_splits_new_vs_edits_and_advances_watermark(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        # Watermark is 10000, overlap is 300 -> cutoff is 9700.
        r_new = parse_review(
            1145360,
            dict(_SAMPLE_RAW_REVIEW, recommendationid="10", timestamp_created=10400, timestamp_updated=10500),
        )
        r_edit = parse_review(
            1145360,
            dict(_SAMPLE_RAW_REVIEW, recommendationid="11", timestamp_created=5000, timestamp_updated=10200),
        )
        r_overlap = parse_review(
            1145360,
            dict(_SAMPLE_RAW_REVIEW, recommendationid="9", timestamp_created=9800, timestamp_updated=9800),
        )
        r_old = parse_review(
            1145360,
            dict(_SAMPLE_RAW_REVIEW, recommendationid="8", timestamp_created=9500, timestamp_updated=9500),
        )

        client = MagicMock()
        client.fetch_page.return_value = ReviewPage(
            1145360, [r_new, r_edit, r_overlap, r_old], next_cursor="SHOULD_NOT_FETCH", total_matching=4
        )

        state = _make_state(1145360, high_watermark=10000)
        captured: list[tuple[list[str], list[str]]] = []

        def _capture_inc(new_revs, edit_revs, sts, scraped_at, skip_metrics=False):
            captured.append(([r.recommendationid for r in new_revs], [r.recommendationid for r in edit_revs]))
            return ReviewsFlushStats(
                reviews_inserted=len(new_revs),
                reviews_updated=len(edit_revs),
                metrics_inserted=len(new_revs),
                states_updated=len(sts),
            )

        store = MagicMock()
        store.get_table_row_counts.return_value = (0, 0)
        store.get_due_incremental_apps.return_value = [state]
        store.flush_incremental_chunk.side_effect = _capture_inc
        runs_store = MagicMock()

        res = run_reviews_sync(
            _make_settings(),
            mode="incremental",
            reviews_client=client,
            reviews_store=store,
            runs_store=runs_store,
            now_fn=lambda: fixed_now,
        )

        self.assertEqual(client.fetch_page.call_count, 1)
        self.assertEqual(res.reviews_fetched, 3)  # r_old filtered out (< 9700)
        self.assertEqual(res.reviews_inserted, 1)
        self.assertEqual(res.reviews_updated, 2)
        self.assertEqual(captured, [(["10"], ["11", "9"])])
        self.assertEqual(state.high_watermark_updated_unix, 10500)

    def test_incremental_aborted_mid_app_discards_partial_reviews(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        r_new = parse_review(
            1145360,
            dict(_SAMPLE_RAW_REVIEW, recommendationid="10", timestamp_created=10400, timestamp_updated=10500),
        )
        client = MagicMock()
        client.fetch_page.side_effect = [
            ReviewPage(1145360, [r_new], next_cursor="CUR_P2", total_matching=500),
            KeyboardInterrupt(),
        ]

        state = _make_state(1145360, high_watermark=10000)
        store = MagicMock()
        store.get_table_row_counts.return_value = (0, 0)
        store.get_due_incremental_apps.return_value = [state]
        runs_store = MagicMock()

        res = run_reviews_sync(
            _make_settings(),
            mode="incremental",
            reviews_client=client,
            reviews_store=store,
            runs_store=runs_store,
            now_fn=lambda: fixed_now,
        )

        self.assertTrue(res.interrupted)
        store.flush_incremental_chunk.assert_not_called()
        self.assertEqual(state.high_watermark_updated_unix, 10000)

    def test_keyboard_interrupt_flushes_buffered_work_cleanly(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        r1 = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="1", timestamp_updated=5000))

        client = MagicMock()
        client.fetch_page.side_effect = [
            ReviewPage(10, [r1], next_cursor=None, total_matching=1),
            KeyboardInterrupt(),
        ]

        s1 = _make_state(10)
        s2 = _make_state(20)
        store = MagicMock()
        store.get_table_row_counts.return_value = (0, 0)
        store.get_backfill_candidates.return_value = [s1, s2]
        store.flush_backfill_chunk.return_value = ReviewsFlushStats(1, 0, 1, 1)
        runs_store = MagicMock()

        res = run_reviews_sync(
            _make_settings(),
            mode="backfill",
            reviews_client=client,
            reviews_store=store,
            runs_store=runs_store,
            now_fn=lambda: fixed_now,
        )

        self.assertTrue(res.interrupted)
        self.assertEqual(res.reviews_inserted, 1)
        store.flush_backfill_chunk.assert_called_once()
        recorded = runs_store.record_run.call_args[0][0]
        self.assertEqual(recorded.status, "INTERRUPTED")

    def test_mid_app_keyboard_interrupt_persists_in_progress_cursor(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        r1 = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="1", timestamp_updated=5000))

        client = MagicMock()
        client.fetch_page.side_effect = [
            ReviewPage(10, [r1], next_cursor="cursor_page_2", total_matching=500),
            KeyboardInterrupt(),
        ]

        s1 = _make_state(10, backfill_cursor="cursor_page_1")
        s1.total_pages_fetched = 100
        captured: list[tuple[list[ReviewRecord], list[AppReviewSyncState]]] = []

        def _capture_flush(revs, sts, scraped_at, skip_metrics=False):
            captured.append((list(revs), list(sts)))
            return ReviewsFlushStats(len(revs), 0, len(revs), len(sts))

        store = MagicMock()
        store.get_table_row_counts.return_value = (10000, 10000)
        store.get_backfill_candidates.return_value = [s1]
        store.flush_backfill_chunk.side_effect = _capture_flush
        runs_store = MagicMock()

        res = run_reviews_sync(
            _make_settings(),
            mode="backfill",
            reviews_client=client,
            reviews_store=store,
            runs_store=runs_store,
            now_fn=lambda: fixed_now,
        )

        self.assertTrue(res.interrupted)
        self.assertEqual(res.apps_touched, 1)
        self.assertEqual(res.reviews_inserted, 1)
        self.assertEqual(len(captured), 1)
        flushed_reviews, flushed_states = captured[0]
        self.assertEqual(len(flushed_reviews), 1)
        self.assertEqual(len(flushed_states), 1)
        self.assertEqual(flushed_states[0].appid, 10)
        self.assertEqual(flushed_states[0].backfill_cursor, "cursor_page_2")
        self.assertEqual(flushed_states[0].total_pages_fetched, 101)

    def test_failed_flush_is_not_retried_in_finally(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        r1 = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="1", timestamp_updated=5000))
        client = MagicMock()
        client.fetch_page.return_value = ReviewPage(10, [r1], next_cursor=None, total_matching=1)

        store = MagicMock()
        store.get_table_row_counts.return_value = (0, 0)
        store.get_backfill_candidates.return_value = [_make_state(10)]
        store.flush_backfill_chunk.side_effect = RuntimeError("403 Quota exceeded")
        runs_store = MagicMock()

        with self.assertRaises(RuntimeError):
            run_reviews_sync(
                _make_settings(),
                mode="backfill",
                flush_size=1,
                reviews_client=client,
                reviews_store=store,
                runs_store=runs_store,
                now_fn=lambda: fixed_now,
            )

        # Must NOT retry the failed flush in `finally:` (avoids duplicate appends on partial failure).
        store.flush_backfill_chunk.assert_called_once()
        recorded = runs_store.record_run.call_args[0][0]
        self.assertEqual(recorded.status, "FAILED")

    def test_skip_metrics_flag_propagates_to_store(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        r1 = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="1", timestamp_updated=5000))
        client = MagicMock()
        client.fetch_page.return_value = ReviewPage(10, [r1], next_cursor=None, total_matching=1)
        store = MagicMock()
        store.get_table_row_counts.return_value = (0, None)
        store.get_backfill_candidates.return_value = [_make_state(10)]
        store.flush_backfill_chunk.return_value = ReviewsFlushStats(1, 0, 0, 1)
        runs_store = MagicMock()

        run_reviews_sync(
            _make_settings(),
            mode="backfill",
            skip_metrics=True,
            reviews_client=client,
            reviews_store=store,
            runs_store=runs_store,
            now_fn=lambda: fixed_now,
        )

        store.ensure_tables.assert_called_once_with(skip_metrics=True)
        self.assertTrue(store.flush_backfill_chunk.call_args.kwargs["skip_metrics"])


if __name__ == "__main__":
    unittest.main()
