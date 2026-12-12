"""Unit tests for reference tables, GetItems parsing, Parquet schemas, and chunked details sync."""

from __future__ import annotations

import io
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from steam_scraper.bq_details_store import (
    BigQueryDetailsStore,
    DetailsFlushStats,
    build_clear_refresh_flags_sql,
    build_details_merge_sql,
    build_history_insert_sql,
    categories_to_arrow_table,
    details_to_arrow_table,
    tags_to_arrow_table,
)
from steam_scraper.config import Settings
from steam_scraper.details import AppDetailsClient, parse_store_item
from steam_scraper.reference import CategoryRecord, StoreReferenceClient, TagRecord
from steam_scraper.sync_details import run_details_sync

_SAMPLE_ITEM = {
    "item_type": 0,
    "id": 1145360,
    "appid": 1145360,
    "success": 1,
    "visible": True,
    "name": "Hades",
    "type": 0,
    "store_url_path": "app/1145360/Hades",
    "basic_info": {
        "short_description": "Defy the god of the dead.",
        "developers": [{"name": "Supergiant Games"}],
        "publishers": [{"name": "Supergiant Games"}],
        "franchises": [{"name": "Hades"}],
    },
    "full_description_bbcode": "[b]Hades[/b] is a rogue-like.",
    "release": {
        "steam_release_date": 1600353507,
        "original_steam_release_date": 1575997560,
    },
    "best_purchase_option": {
        "final_price_in_cents": "1249",
        "original_price_in_cents": "2499",
        "discount_pct": 50,
        "formatted_final_price": "$12.49",
    },
    "reviews": {
        "summary_filtered": {
            "review_count": 288978,
            "percent_positive": 97,
            "review_score": 9,
            "review_score_label": "Overwhelmingly Positive",
        },
        "summary_language_specific": {
            "review_count": 143741,
            "percent_positive": 98,
        },
    },
    "tags": [{"tagid": 42804, "weight": 1050}, {"tagid": 19, "weight": 900}],
    "categories": {
        "supported_player_categoryids": [2],
        "feature_categoryids": [22, 23],
        "controller_categoryids": [28],
    },
    "platforms": {
        "windows": True,
        "mac": True,
        "vr_support": {},
        "steam_deck_compat_category": 3,
        "steam_os_compat_category": 2,
    },
    "game_rating": {
        "rating": "t",
        "descriptors": ["Blood", "Violence"],
        "required_age": 0,
    },
    "supported_languages": [
        {"elanguage": 0, "supported": True, "full_audio": True, "subtitles": True},
        {"elanguage": 1, "supported": True, "full_audio": False, "subtitles": True},
    ],
    "assets": {
        "asset_url_format": "steam/apps/1145360/${FILENAME}?t=1758127023",
        "header": "header.jpg",
        "library_capsule": "library_600x900.jpg",
        "library_capsule_2x": "library_600x900_2x.jpg",
        "main_capsule": "capsule_616x353.jpg",
        "library_hero": "library_hero.jpg",
        "last_modified": 1758127023,
    },
    "screenshots": {
        "all_ages_screenshots": [
            {"filename": "steam/apps/1145360/ss_abc.jpg?t=1758127023", "ordinal": 1},
        ]
    },
    "trailers": {
        "highlights": [
            {
                "microtrailer": [
                    {"filename": "1145360/312686/microtrailer.webm", "type": "video/webm"},
                    {"filename": "1145360/312686/microtrailer.mp4", "type": "video/mp4"},
                ],
                "adaptive_trailers": [
                    {"cdn_path": "1145360/312686/hls_264_master.m3u8", "encoding": "hls_h264"},
                ],
            }
        ]
    },
    "links": [{"link_type": 1, "url": "https://supergiantgames.com"}],
}


def _make_settings() -> Settings:
    return Settings(
        steam_api_key="SECRET_TEST_KEY",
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
        details_batch_size=2,
        details_flush_size=3,
    )


class TestDetailsParsing(unittest.TestCase):
    def test_parses_rich_store_item_and_builds_cdn_urls(self) -> None:
        rec = parse_store_item(_SAMPLE_ITEM)
        self.assertEqual(rec.appid, 1145360)
        self.assertEqual(rec.final_price_cents, 1249)
        self.assertEqual(rec.original_price_cents, 2499)
        self.assertEqual(rec.discount_pct, 50)
        self.assertFalse(rec.is_free)
        self.assertEqual(rec.tag_ids, [42804, 19])
        self.assertEqual(rec.supported_languages_count, 2)
        self.assertEqual(rec.full_audio_languages_count, 1)
        self.assertEqual(
            rec.cover_image_url,
            "https://shared.fastly.steamstatic.com/store_item_assets/steam/apps/1145360/library_600x900.jpg?t=1758127023",
        )
        self.assertEqual(
            rec.screenshot_thumb_urls,
            [
                "https://shared.fastly.steamstatic.com/store_item_assets/steam/apps/1145360/ss_abc.600x338.jpg?t=1758127023"
            ],
        )
        self.assertEqual(
            rec.trailer_micro_urls,
            ["https://video.fastly.steamstatic.com/store_trailers/1145360/312686/microtrailer.mp4"],
        )
        self.assertEqual(
            rec.trailer_hls_urls,
            ["https://video.fastly.steamstatic.com/store_trailers/1145360/312686/hls_264_master.m3u8"],
        )

    def test_content_hash_changes_only_when_tracked_fields_change(self) -> None:
        rec1 = parse_store_item(_SAMPLE_ITEM)
        modified = dict(_SAMPLE_ITEM)
        modified["best_purchase_option"] = dict(_SAMPLE_ITEM["best_purchase_option"], discount_pct=0)
        rec2 = parse_store_item(modified)
        self.assertNotEqual(rec1.content_hash, rec2.content_hash)

    def test_handles_delisted_unavailable_item_and_missing_appid(self) -> None:
        http = MagicMock()
        http.get_json.return_value = {
            "response": {
                "store_items": [
                    {"id": 99999999, "success": 15, "visible": False},
                ]
            }
        }
        client = AppDetailsClient(http)
        results = client.fetch_batch([99999999, 88888888])
        self.assertEqual([r.appid for r in results], [99999999, 88888888])
        self.assertEqual(results[0].fetch_success_code, 15)
        self.assertFalse(results[0].visible)
        self.assertEqual(results[1].fetch_success_code, 0)

    def test_reference_client_fetches_tags_and_categories(self) -> None:
        http = MagicMock()
        http.get_json.side_effect = [
            {"response": {"tags": [{"tagid": 19, "name": "Action"}, {"tagid": 9, "name": "Strategy"}]}},
            {
                "response": {
                    "categories": [
                        {"categoryid": 2, "type": 1, "internal_name": "Single-player", "display_name": "Single-player"}
                    ]
                }
            },
        ]
        ref = StoreReferenceClient(http)
        tags = ref.fetch_tags()
        cats = ref.fetch_categories()
        self.assertEqual([t.tag_id for t in tags], [9, 19])
        self.assertEqual(cats[0].display_name, "Single-player")


class TestDetailsBigQueryAndSync(unittest.TestCase):
    def test_parquet_roundtrip_for_details_tags_and_categories(self) -> None:
        now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        records = [
            parse_store_item(_SAMPLE_ITEM),
            parse_store_item({"id": 99999999, "success": 15, "visible": False}),
        ]

        for table in (
            details_to_arrow_table(records, now),
            tags_to_arrow_table([TagRecord(19, "Action")], now),
            categories_to_arrow_table([CategoryRecord(2, 1, "Single-player", "Single-player")], now),
        ):
            buf = io.BytesIO()
            pq.write_table(table, buf, compression="snappy")
            buf.seek(0)
            restored = pq.read_table(buf)
            self.assertEqual(restored.num_rows, table.num_rows)

    def test_sql_builders(self) -> None:
        hist_sql = build_history_insert_sql("p.d.hist", "p.d.det", "p.d.stg")
        self.assertIn("T.content_hash IS DISTINCT FROM S.content_hash", hist_sql)
        merge_sql = build_details_merge_sql("p.d.det", "p.d.stg")
        self.assertIn("MERGE `p.d.det` AS T", merge_sql)
        clear_sql = build_clear_refresh_flags_sql("p.d.apps", "p.d.stg")
        self.assertIn("SET needs_detail_refresh = FALSE", clear_sql)

    def test_flush_details_enables_parquet_list_inference(self) -> None:
        mock_bq = MagicMock()
        mock_load_job = MagicMock()
        mock_bq.load_table_from_file.return_value = mock_load_job
        mock_query_job = MagicMock()
        mock_query_job.dml_stats.inserted_row_count = 1
        mock_query_job.dml_stats.updated_row_count = 1
        mock_bq.query.return_value = mock_query_job

        store = BigQueryDetailsStore(project_id="p", dataset="d", client=mock_bq)
        store.flush_details([parse_store_item(_SAMPLE_ITEM)], datetime(2026, 12, 12, tzinfo=timezone.utc))

        job_config = mock_bq.load_table_from_file.call_args.kwargs["job_config"]
        self.assertIsNotNone(job_config.parquet_options)
        self.assertTrue(job_config.parquet_options.enable_list_inference)

    def test_chunked_flush_enriches_and_records_run(self) -> None:
        fixed_now = datetime(2026, 12, 12, 12, 0, 0, tzinfo=timezone.utc)
        ref_client = MagicMock()
        ref_client.fetch_tags.return_value = [TagRecord(19, "Action")]
        ref_client.fetch_categories.return_value = [CategoryRecord(2, 1, "Single-player", "Single-player")]

        det_client = MagicMock()
        det_client.fetch_batch.side_effect = lambda ids: [
            parse_store_item({"id": a, "success": 1, "visible": True, "name": f"Game {a}"}) for a in ids
        ]

        det_store = MagicMock()
        det_store.replace_tags.return_value = 1
        det_store.replace_categories.return_value = 1
        det_store.get_pending_appids.return_value = [10, 20, 30, 40, 50]
        det_store.flush_details.side_effect = lambda recs, enriched_at: DetailsFlushStats(
            history_inserted=len(recs),
            details_inserted=len(recs),
            details_updated=0,
            flags_cleared=len(recs),
        )
        runs_store = MagicMock()

        res = run_details_sync(
            _make_settings(),  # batch_size=2, flush_size=3 -> 5 apps = 3 API calls, 2 flushes (4 + 1)
            details_client=det_client,
            reference_client=ref_client,
            details_store=det_store,
            runs_store=runs_store,
            now_fn=lambda: fixed_now,
        )

        self.assertEqual(det_client.fetch_batch.call_count, 3)
        self.assertEqual(det_store.flush_details.call_count, 2)
        self.assertEqual(res.apps_fetched, 5)
        self.assertEqual(res.details_inserted, 5)
        self.assertEqual(res.history_inserted, 5)
        self.assertEqual(res.flags_cleared, 5)
        runs_store.record_run.assert_called_once()


if __name__ == "__main__":
    unittest.main()
