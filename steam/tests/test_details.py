"""Unit tests for GetItems parsing, content hashing, and Parquet loading."""

from __future__ import annotations

import io
import unittest
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pyarrow.parquet as pq

from steam_scraper.bq_details_store import (
    BigQueryDetailsStore,
    categories_to_arrow_table,
    details_to_arrow_table,
    tags_to_arrow_table,
)
from steam_scraper.details import AppDetailsClient, parse_store_item
from steam_scraper.reference import CategoryRecord, TagRecord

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


class TestDetailsParsingAndParquet(unittest.TestCase):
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

    def test_content_hash_changes_when_tracked_fields_change(self) -> None:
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
        results = AppDetailsClient(http).fetch_batch([99999999, 88888888])
        self.assertEqual([r.appid for r in results], [99999999, 88888888])
        self.assertEqual(results[0].fetch_success_code, 15)
        self.assertFalse(results[0].visible)
        self.assertEqual(results[1].fetch_success_code, 0)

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
            self.assertEqual(pq.read_table(buf).num_rows, table.num_rows)

    def test_flush_details_enables_parquet_list_inference(self) -> None:
        mock_bq = MagicMock()
        mock_query_job = MagicMock()
        mock_query_job.dml_stats.inserted_row_count = 1
        mock_query_job.dml_stats.updated_row_count = 1
        mock_bq.query.return_value = mock_query_job

        store = BigQueryDetailsStore(project_id="p", dataset="d", client=mock_bq)
        store.flush_details([parse_store_item(_SAMPLE_ITEM)], datetime(2026, 12, 12, tzinfo=timezone.utc))

        job_config = mock_bq.load_table_from_file.call_args.kwargs["job_config"]
        self.assertIsNotNone(job_config.parquet_options)
        self.assertTrue(job_config.parquet_options.enable_list_inference)


if __name__ == "__main__":
    unittest.main()
