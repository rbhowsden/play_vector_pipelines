"""Unit tests for Steam reviews parsing, Parquet split, zero-scan incremental sync, and interrupt safety."""

from __future__ import annotations

import io
import json
import unittest
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pyarrow.parquet as pq

from steam_scraper.bq_reviews_store import (
    AppReviewSyncState,
    BigQueryReviewsStore,
    ReviewsFlushStats,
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
        bq_dataset="steam",
        bq_location="US",
        request_interval_seconds=0.0,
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


class TestReviewsClientAndStore(unittest.TestCase):
    def test_parse_review_and_parquet_column_split(self) -> None:
        now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        rec_ok = parse_review(1145360, _SAMPLE_RAW_REVIEW)
        rec_zero_ts = parse_review(
            1145360,
            dict(_SAMPLE_RAW_REVIEW, recommendationid="999", timestamp_created=0, timestamp_updated=0),
        )
        self.assertTrue(rec_ok.refunded)
        self.assertTrue(rec_ok.primarily_steam_deck)
        self.assertEqual(rec_ok.playtime_at_review, 505)

        core = reviews_to_core_arrow_table([rec_ok, rec_zero_ts], now)
        metrics = reviews_to_metrics_arrow_table([rec_ok, rec_zero_ts], now)
        states = states_to_arrow_table([_make_state(1145360)], now)

        self.assertIn("refunded", core.column_names)
        self.assertNotIn("votes_up", core.column_names)
        self.assertIn("votes_up", metrics.column_names)
        self.assertNotIn("refunded", metrics.column_names)

        for tbl in (core, metrics, states):
            buf = io.BytesIO()
            pq.write_table(tbl, buf, compression="snappy")
            buf.seek(0)
            self.assertEqual(pq.read_table(buf).num_rows, tbl.num_rows)

    def test_fetch_page_cursor_termination_and_keyless_call(self) -> None:
        http = MagicMock()
        r1 = dict(_SAMPLE_RAW_REVIEW, recommendationid="1")
        r2 = dict(_SAMPLE_RAW_REVIEW, recommendationid="2")
        client = ReviewsClient(http)

        # Repeating cursor stops pagination.
        http.get_json.return_value = {"response": {"reviews": [r1], "cursor": "SAME", "total_matching": 500}}
        page = client.fetch_page(1145360, cursor="SAME")
        self.assertIsNone(page.next_cursor)
        self.assertFalse(http.get_json.call_args.kwargs["include_key"])
        self.assertEqual(json.loads(http.get_json.call_args.kwargs["params"]["input_json"])["purchase_type"], PURCHASE_TYPE_ALL)

        # First page reaching total_matching stops; subsequent page ignores Steam's shrunk total_matching.
        http.get_json.return_value = {"response": {"reviews": [r1, r2], "cursor": "NEXT", "total_matching": 2}}
        self.assertIsNone(client.fetch_page(1145360, cursor="*").next_cursor)
        self.assertEqual(client.fetch_page(1145360, cursor="CUR_P2").next_cursor, "NEXT")

    def test_dedupe_reviews_keeps_newest_updated(self) -> None:
        r_old = parse_review(1145360, dict(_SAMPLE_RAW_REVIEW, review="old", timestamp_updated=100))
        r_new = parse_review(1145360, dict(_SAMPLE_RAW_REVIEW, review="edited", timestamp_updated=200))
        deduped = dedupe_reviews([r_old, r_new])
        self.assertEqual(len(deduped), 1)
        self.assertEqual(deduped[0].review, "edited")

    def test_ensure_tables_rejects_partition_expiration(self) -> None:
        mock_bq = MagicMock()
        bad_tbl = MagicMock()
        bad_tbl.time_partitioning.expiration_ms = 5_184_000_000
        mock_bq.get_table.return_value = bad_tbl

        store = BigQueryReviewsStore(project_id="p", dataset="d", client=mock_bq)
        with self.assertRaises(RuntimeError):
            store.ensure_tables()

    def test_flush_incremental_chunk_appends_without_scanning_reviews(self) -> None:
        mock_bq = MagicMock()
        mock_bq.get_table.side_effect = [
            MagicMock(num_rows=100),
            MagicMock(num_rows=100),
            MagicMock(num_rows=101),
            MagicMock(num_rows=101),
        ]

        store = BigQueryReviewsStore(project_id="p", dataset="d", client=mock_bq)
        now = datetime(2026, 12, 24, 0, 0, 0, tzinfo=timezone.utc)
        r_new = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="new1", timestamp_created=10500, timestamp_updated=10500))
        r_edit = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="edit1", timestamp_created=5000, timestamp_updated=10600))

        stats = store.flush_incremental_chunk([r_new], [r_edit], [_make_state(10, high_watermark=10600)], now)
        self.assertEqual((stats.reviews_inserted, stats.reviews_updated, stats.metrics_inserted), (1, 1, 1))
        loaded_tables = [call.args[1] for call in mock_bq.load_table_from_file.call_args_list]
        self.assertEqual(loaded_tables[:3], ["p.d.reviews", "p.d.review_metrics", "p.d.reviews_edits"])
        for q_call in mock_bq.query.call_args_list:
            self.assertNotIn("p.d.reviews`", q_call.args[0])


class TestTwoTrackReviewsSync(unittest.TestCase):
    def test_backfill_initializes_watermark_and_completes(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        r1 = parse_review(1145360, dict(_SAMPLE_RAW_REVIEW, recommendationid="1", timestamp_updated=2000))
        r2 = parse_review(1145360, dict(_SAMPLE_RAW_REVIEW, recommendationid="2", timestamp_updated=1000))

        client = MagicMock()
        client.fetch_page.side_effect = [
            ReviewPage(1145360, [r1], next_cursor="CUR_P2", total_matching=2),
            ReviewPage(1145360, [r2], next_cursor="CUR_P3", total_matching=2),
        ]

        state = _make_state(1145360)
        store = MagicMock()
        store.get_table_row_counts.return_value = (0, 0)
        store.get_backfill_candidates.return_value = [state]
        store.flush_backfill_chunk.side_effect = lambda revs, sts, scraped_at, skip_metrics=False: ReviewsFlushStats(
            len(revs), 0, len(revs), len(sts)
        )

        res = run_reviews_sync(
            _make_settings(),
            mode="backfill",
            reviews_client=client,
            reviews_store=store,
            runs_store=MagicMock(),
            now_fn=lambda: fixed_now,
        )
        self.assertEqual((res.api_calls, res.reviews_inserted, res.apps_completed_backfill), (2, 2, 1))
        self.assertEqual(state.high_watermark_updated_unix, 2000)
        self.assertTrue(state.backfill_complete)
        self.assertIsNone(state.backfill_cursor)

    def test_incremental_splits_new_vs_edits_and_advances_watermark(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        r_new = parse_review(1145360, dict(_SAMPLE_RAW_REVIEW, recommendationid="10", timestamp_created=10400, timestamp_updated=10500))
        r_edit = parse_review(1145360, dict(_SAMPLE_RAW_REVIEW, recommendationid="11", timestamp_created=5000, timestamp_updated=10200))
        r_overlap = parse_review(1145360, dict(_SAMPLE_RAW_REVIEW, recommendationid="9", timestamp_created=9800, timestamp_updated=9800))
        r_old = parse_review(1145360, dict(_SAMPLE_RAW_REVIEW, recommendationid="8", timestamp_created=9500, timestamp_updated=9500))

        client = MagicMock()
        client.fetch_page.return_value = ReviewPage(
            1145360, [r_new, r_edit, r_overlap, r_old], next_cursor="SHOULD_NOT_FETCH", total_matching=4
        )

        state = _make_state(1145360, high_watermark=10000)
        captured: list[tuple[list[str], list[str]]] = []

        def _capture_inc(new_revs, edit_revs, sts, scraped_at, skip_metrics=False):
            captured.append(([r.recommendationid for r in new_revs], [r.recommendationid for r in edit_revs]))
            return ReviewsFlushStats(len(new_revs), len(edit_revs), len(new_revs), len(sts))

        store = MagicMock()
        store.get_table_row_counts.return_value = (0, 0)
        store.get_due_incremental_apps.return_value = [state]
        store.flush_incremental_chunk.side_effect = _capture_inc

        res = run_reviews_sync(
            _make_settings(),
            mode="incremental",
            reviews_client=client,
            reviews_store=store,
            runs_store=MagicMock(),
            now_fn=lambda: fixed_now,
        )
        self.assertEqual(client.fetch_page.call_count, 1)
        self.assertEqual(captured, [(["10"], ["11", "9"])])
        self.assertEqual(state.high_watermark_updated_unix, 10500)
        self.assertEqual(res.reviews_fetched, 3)

    def test_mid_app_interrupt_persists_backfill_cursor_and_discards_partial_incremental(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        r1 = parse_review(10, dict(_SAMPLE_RAW_REVIEW, recommendationid="1", timestamp_created=10400, timestamp_updated=10500))

        # Backfill interrupt persists in-progress cursor and flushes completed pages.
        bf_client = MagicMock()
        bf_client.fetch_page.side_effect = [
            ReviewPage(10, [r1], next_cursor="cursor_page_2", total_matching=500),
            KeyboardInterrupt(),
        ]
        s_bf = _make_state(10, backfill_cursor="cursor_page_1")
        s_bf.total_pages_fetched = 100
        bf_store = MagicMock()
        bf_store.get_table_row_counts.return_value = (10000, 10000)
        bf_store.get_backfill_candidates.return_value = [s_bf]
        bf_store.flush_backfill_chunk.side_effect = lambda revs, sts, scraped_at, skip_metrics=False: ReviewsFlushStats(
            len(revs), 0, len(revs), len(sts)
        )
        bf_runs = MagicMock()

        bf_res = run_reviews_sync(
            _make_settings(),
            mode="backfill",
            reviews_client=bf_client,
            reviews_store=bf_store,
            runs_store=bf_runs,
            now_fn=lambda: fixed_now,
        )
        self.assertTrue(bf_res.interrupted)
        self.assertEqual(s_bf.backfill_cursor, "cursor_page_2")
        self.assertEqual(s_bf.total_pages_fetched, 101)
        bf_store.flush_backfill_chunk.assert_called_once()
        self.assertEqual(bf_runs.record_run.call_args[0][0].status, "INTERRUPTED")

        # Incremental interrupt mid-app discards partial pages and keeps watermark intact.
        inc_client = MagicMock()
        inc_client.fetch_page.side_effect = [
            ReviewPage(10, [r1], next_cursor="CUR_P2", total_matching=500),
            KeyboardInterrupt(),
        ]
        s_inc = _make_state(10, high_watermark=10000)
        inc_store = MagicMock()
        inc_store.get_table_row_counts.return_value = (0, 0)
        inc_store.get_due_incremental_apps.return_value = [s_inc]

        inc_res = run_reviews_sync(
            _make_settings(),
            mode="incremental",
            reviews_client=inc_client,
            reviews_store=inc_store,
            runs_store=MagicMock(),
            now_fn=lambda: fixed_now,
        )
        self.assertTrue(inc_res.interrupted)
        inc_store.flush_incremental_chunk.assert_not_called()
        self.assertEqual(s_inc.high_watermark_updated_unix, 10000)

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

        store.flush_backfill_chunk.assert_called_once()
        self.assertEqual(runs_store.record_run.call_args[0][0].status, "FAILED")


if __name__ == "__main__":
    unittest.main()
