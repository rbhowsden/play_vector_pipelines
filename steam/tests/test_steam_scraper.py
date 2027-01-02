"""High-signal unit tests for Steam API quirks, Parquet serialization, and operational guardrails."""

from __future__ import annotations

import json
import unittest
from datetime import date, datetime, timezone
from unittest.mock import MagicMock

import pyarrow.parquet as pq

from steam_scraper.bq import (
    check_no_partition_expiration,
    load_rows_parquet,
    record_run,
    rows_to_arrow_table,
    table_to_parquet_buffer,
)
from steam_scraper.http_client import SteamApiError, SteamHttpClient, redact_secrets
from steam_scraper.sync_applist import APPS_STAGING_BQ_SCHEMA, fetch_apps
from steam_scraper.sync_details import (
    DETAILS_STAGING_BQ_SCHEMA,
    MEDIA_BQ_SCHEMA,
    PRICING_BQ_SCHEMA,
    RATINGS_BQ_SCHEMA,
    fetch_details_batch,
    parse_store_item,
    strip_bbcode,
)
from steam_scraper.sync_friends import fetch_friend_list
from steam_scraper.sync_owned_games import (
    OWNED_GAMES_SNAPSHOTS_BQ_SCHEMA,
    OWNED_GAMES_SYNC_LOG_BQ_SCHEMA,
    fetch_owned_games,
    observations_to_rows as owned_to_rows,
)
from steam_scraper.sync_players import PLAYERS_STAGING_BQ_SCHEMA, missing_player_row, parse_player_summary
from steam_scraper.sync_reviews import (
    PURCHASE_TYPE_ALL,
    REVIEW_METRICS_BQ_SCHEMA,
    REVIEWS_CORE_BQ_SCHEMA,
    dedupe_reviews,
    fetch_review_page,
    parse_review,
    stamp_review_rows,
)
from steam_scraper.sync_wishlist import (
    ERESULT_ACCESS_DENIED,
    ERESULT_OK,
    WISHLIST_SNAPSHOTS_BQ_SCHEMA,
    WISHLIST_SYNC_LOG_BQ_SCHEMA,
    StaircasePacer,
    fetch_wishlist,
    observations_to_rows as wishlist_to_rows,
)

NOW = datetime(2026, 12, 31, 12, 0, 0, tzinfo=timezone.utc)


def _mock_resp(status: int, payload: dict | None = None, headers: dict | None = None, text: str = ""):
    r = MagicMock()
    r.status_code = status
    r.headers = headers or {}
    r.text = text
    r.json.return_value = payload if payload is not None else {}
    return r


def _roundtrip(rows: list[dict], bq_schema):
    return pq.read_table(table_to_parquet_buffer(rows_to_arrow_table(rows, bq_schema)))


class TestHttpAndBqGuardrails(unittest.TestCase):
    def test_secret_redaction_and_403_fail_fast(self):
        raw = "GET https://api.steampowered.com/test?key=SUPERSECRET123&a=1"
        self.assertNotIn("SUPERSECRET123", redact_secrets(raw, "SUPERSECRET123"))

        session = MagicMock(headers={})
        session.get.return_value = _mock_resp(403, text="Forbidden SUPERSECRET123")
        sleeps: list[float] = []
        http = SteamHttpClient("SUPERSECRET123", min_interval_seconds=0, session=session, sleep_fn=sleeps.append)
        with self.assertRaises(SteamApiError) as ctx:
            http.get_json("https://api.steampowered.com/test")
        self.assertEqual(ctx.exception.status_code, 403)
        self.assertNotIn("SUPERSECRET123", str(ctx.exception))
        self.assertEqual(sleeps, [])

    def test_retries_on_429_honoring_retry_after_and_adapts(self):
        session = MagicMock(headers={})
        session.get.side_effect = [
            _mock_resp(429, headers={"Retry-After": "3"}),
            _mock_resp(200, payload={"ok": True}),
        ]
        sleeps: list[float] = []
        http = SteamHttpClient("KEY", min_interval_seconds=1.0, session=session, sleep_fn=sleeps.append)
        self.assertEqual(http.get_json("https://api.steampowered.com/test"), {"ok": True})
        self.assertEqual(sleeps, [3.0])
        self.assertGreater(http.current_interval_seconds, 1.0)

    def test_partition_expiration_guard_and_list_inference(self):
        mock_bq = MagicMock()
        mock_bq.get_table.return_value.time_partitioning.expiration_ms = 5_184_000_000
        with self.assertRaises(RuntimeError):
            check_no_partition_expiration(mock_bq, ["p.d.reviews"])

        rows = [{"appid": 10, "name": "CS", "app_type": "game", "last_modified": None, "price_change_number": 1, "synced_at": NOW}]
        load_rows_parquet(mock_bq, "p.s.stg", rows, APPS_STAGING_BQ_SCHEMA)
        cfg = mock_bq.load_table_from_file.call_args.kwargs["job_config"]
        self.assertTrue(cfg.parquet_options.enable_list_inference)

    def test_record_run_uppercases_status_and_redacts_secret(self):
        mock_bq = MagicMock()
        record_run(
            mock_bq, "p.d", run_id="r1", pipeline_name="applist", sync_mode="FULL",
            started_at=NOW, status="failed", error_message="boom key=TOPSECRET", secret="TOPSECRET",
        )
        buf = mock_bq.load_table_from_file.call_args.args[0]
        row = pq.read_table(buf).to_pylist()[0]
        self.assertEqual(row["status"], "FAILED")
        self.assertNotIn("TOPSECRET", row["error_message"])


class TestAppListAndDetails(unittest.TestCase):
    def test_applist_pagination_stalled_cursor_and_parquet(self):
        http = MagicMock()
        empty = {"response": {"apps": [], "have_more_results": False}}
        http.get_json.side_effect = [
            {"response": {"apps": [{"appid": 10, "name": "CS", "last_modified": 100, "price_change_number": 1}], "have_more_results": True, "last_appid": 10}},
            {"response": {"apps": [{"appid": 20, "name": "DoD", "last_modified": 0, "price_change_number": 2}], "have_more_results": False}},
            empty, empty, empty, empty,
        ]
        apps = fetch_apps(http, max_results=1, synced_at=NOW)
        self.assertEqual([a["appid"] for a in apps], [10, 20])
        restored = _roundtrip(apps, APPS_STAGING_BQ_SCHEMA).to_pylist()
        self.assertIsNotNone(restored[0]["last_modified"])
        self.assertIsNone(restored[1]["last_modified"])

        stalled = {"response": {"apps": [{"appid": 10, "name": "A"}], "have_more_results": True, "last_appid": 10}}
        http.get_json.side_effect = [stalled, stalled]
        with self.assertRaises(SteamApiError):
            fetch_apps(http)

    def test_details_4_table_split_quirks_pricing_hash_and_parquet(self):
        sample = {
            "appid": 1145360, "success": 1, "visible": True, "name": "Hades", "is_coming_soon": True,
            "store_url_slug": "Hades", "related_items": {"parent_appid": 100},
            "platforms": {"windows": True, "steamos_linux": True, "vr_support": {"valve_index": True, "vrhmd_only": True}, "steam_frame_compat_category": 1, "steam_machine_compat_category": 3},
            "basic_info": {"developers": [{"name": "Supergiant", "creator_clan_account_id": 42}]},
            "best_purchase_option": {
                "packageid": 1, "final_price_in_cents": "1249", "original_price_in_cents": "2499", "discount_pct": 50,
                "active_discounts": [{"discount_amount": "1250", "discount_description": "sale", "discount_end_date": 1799085600}],
            },
            "reviews": {"counts_all_purchases": True, "summary_filtered": {"review_count": 1000, "percent_positive": 97}, "summary_language_specific": {"review_count": 500, "review_score": 9, "review_score_label": "Overwhelmingly Positive"}},
            "assets": {"asset_url_format": "steam/apps/1145360/${FILENAME}?t=1", "library_capsule": "cap.jpg", "header_2x": "h2x.jpg", "last_modified": 1790290043},
            "screenshots": {"all_ages_screenshots": [{"filename": "steam/apps/1145360/ss_1.jpg?t=1"}], "mature_content_screenshots": [{"filename": "steam/apps/1145360/ss_2.jpg?t=1"}]},
            "trailers": {"highlights": [{"trailer_id": 1, "trailer_name": "Launch", "microtrailer": [{"filename": "1145360/m.mp4", "type": "video/mp4"}], "adaptive_trailers": [{"cdn_path": "1145360/h.m3u8", "encoding": "hls_h264"}]}]},
            "tags": [{"tagid": 19, "weight": 900}],
            "supported_languages": [{"elanguage": 0, "supported": True, "full_audio": True, "subtitles": True}],
        }
        rec1 = parse_store_item(sample)
        self.assertEqual(strip_bbcode("[h2]Title[/h2]\r\n[b]Hi[/b] [img src='x'][/img]\r\n[*] One\r\n[*] Two"), "Title\nHi\n• One\n• Two")
        self.assertTrue(rec1["details"]["linux"])
        self.assertTrue(rec1["details"]["is_coming_soon"])
        self.assertTrue(rec1["details"]["vr_only"])
        self.assertEqual(rec1["details"]["parent_appid"], 100)
        self.assertEqual(rec1["details"]["developer_clan_ids"], [42])
        self.assertEqual(rec1["details"]["steam_frame_compat"], 1)
        self.assertEqual(rec1["details"]["steam_machine_compat"], 3)
        self.assertEqual(len(rec1["media"]["mature_screenshot_urls"]), 1)
        self.assertTrue(rec1["media"]["screenshot_thumb_urls"][0].endswith("ss_1.600x338.jpg?t=1"))
        self.assertEqual(rec1["ratings"]["english_review_score"], 9)

        # Pricing hash ignores discount_end_date / description noise, changes on price/discount
        noisy = json.loads(json.dumps(sample))
        noisy["best_purchase_option"]["active_discounts"][0]["discount_description"] = "different"
        noisy["best_purchase_option"]["active_discounts"][0]["discount_end_date"] = 1800000000
        self.assertEqual(rec1["pricing"]["pricing_hash"], parse_store_item(noisy)["pricing"]["pricing_hash"])

        changed = json.loads(json.dumps(sample))
        changed["best_purchase_option"]["discount_pct"] = 0
        self.assertNotEqual(rec1["pricing"]["pricing_hash"], parse_store_item(changed)["pricing"]["pricing_hash"])

        http = MagicMock()
        http.get_json.return_value = {"response": {"store_items": [{"id": 99, "success": 15, "visible": False}]}}
        batch = fetch_details_batch(http, [99, 88])
        self.assertEqual([(s["details"]["appid"], s["details"]["fetch_success_code"]) for s in batch], [(99, 15), (88, 0)])

        all_slices = [rec1, *batch]
        self.assertEqual(_roundtrip([{**s["details"], "enriched_at": NOW} for s in all_slices], DETAILS_STAGING_BQ_SCHEMA).num_rows, 3)
        self.assertEqual(_roundtrip([{**s["media"], "updated_at": NOW} for s in all_slices], MEDIA_BQ_SCHEMA).num_rows, 3)
        self.assertEqual(_roundtrip([{**s["pricing"], "updated_at": NOW} for s in all_slices], PRICING_BQ_SCHEMA).num_rows, 3)
        self.assertEqual(_roundtrip([{**s["ratings"], "updated_at": NOW} for s in all_slices], RATINGS_BQ_SCHEMA).num_rows, 3)


class TestReviews(unittest.TestCase):
    def test_cursor_termination_dedupe_and_parquet_split(self):
        raw = {
            "recommendationid": "1",
            "author": {"steamid": "76561198000000001", "playtime_at_review": 500, "last_played": 1797106588},
            "language": "english", "review": "great", "voted_up": True,
            "timestamp_created": 0, "timestamp_updated": 1797104766, "votes_up": 4, "refunded": True,
        }
        http = MagicMock()
        http.get_json.return_value = {"response": {"reviews": [raw], "cursor": "SAME", "total_matching": 500}}
        revs, nxt, _ = fetch_review_page(http, 1145360, cursor="SAME")
        self.assertIsNone(nxt)
        self.assertFalse(http.get_json.call_args.kwargs["include_key"])
        self.assertEqual(json.loads(http.get_json.call_args.kwargs["params"]["input_json"])["purchase_type"], PURCHASE_TYPE_ALL)

        r_old = parse_review(10, dict(raw, review="old", timestamp_updated=100))
        r_new = parse_review(10, dict(raw, review="edited", timestamp_updated=200))
        self.assertEqual(dedupe_reviews([r_old, r_new])[0]["review"], "edited")

        stamped = stamp_review_rows(revs, NOW)
        core = _roundtrip(stamped, REVIEWS_CORE_BQ_SCHEMA)
        metrics = _roundtrip(stamped, REVIEW_METRICS_BQ_SCHEMA)
        core_row = core.to_pylist()[0]
        self.assertEqual(core_row["month"], date(2026, 12, 1))
        self.assertEqual(core_row["timestamp_created"], NOW)
        for dropped in ("timestamp_updated_unix", "first_scraped_at", "updated_at", "votes_up"):
            self.assertNotIn(dropped, core.column_names)
        self.assertIn("votes_up", metrics.column_names)


class TestPlayersFriendsOwnedAndWishlist(unittest.TestCase):
    def test_players_surrogates_timestamps_and_profile_hash(self):
        a = parse_player_summary({"steamid": "100", "communityvisibilitystate": 3, "personastate": 1, "personaname": "bad\ud83dname", "timecreated": 99_999_999_999, "lastlogoff": 100})
        b = parse_player_summary({"steamid": "100", "communityvisibilitystate": 3, "personastate": 0, "personaname": "bad\ud83dname"})
        c = parse_player_summary({"steamid": "100", "communityvisibilitystate": 1, "personaname": "bad\ud83dname"})
        self.assertEqual(a["profile_hash"], b["profile_hash"])
        self.assertNotEqual(a["profile_hash"], c["profile_hash"])

        staged = [{**r, "synced_at": NOW} for r in [a, missing_player_row("200")]]
        rows = {r["steamid"]: r for r in _roundtrip(staged, PLAYERS_STAGING_BQ_SCHEMA).to_pylist()}
        self.assertEqual(rows["100"]["persona_name"], "bad?name")
        self.assertIsNone(rows["100"]["time_created"])
        self.assertIsNone(rows["100"]["last_logoff"])
        self.assertFalse(rows["200"]["found_in_api"])

    def test_friends_401_private_and_owned_games_privacy_and_parquet(self):
        http = MagicMock()
        http.get_json.side_effect = [SteamApiError("401", status_code=401), SteamApiError("403", status_code=403)]
        self.assertEqual(fetch_friend_list(http, "1"), (False, []))
        with self.assertRaises(SteamApiError):
            fetch_friend_list(http, "1")

        http.get_json.side_effect = [
            {"response": {}},
            {"response": {"game_count": 0}},
            {"response": {"game_count": 2, "games": [{"appid": 570, "playtime_forever": 0}, {"appid": 440, "playtime_forever": 10, "rtime_last_played": 99_999_999_999}]}},
        ]
        priv = fetch_owned_games(http, "1")
        empty_pub = fetch_owned_games(http, "2")
        pub = fetch_owned_games(http, "3")
        self.assertFalse(priv["is_public"])
        self.assertTrue(empty_pub["is_public"])

        snap, log = owned_to_rows([(priv, NOW), (pub, NOW)])
        snap_rows = {r["appid"]: r for r in _roundtrip(snap, OWNED_GAMES_SNAPSHOTS_BQ_SCHEMA).to_pylist()}
        self.assertEqual(snap_rows[570]["playtime_forever"], 0)
        self.assertEqual(snap_rows[570]["dt"], date(2026, 12, 31))
        self.assertIsNone(snap_rows[440]["rtime_last_played"])
        self.assertEqual(_roundtrip(log, OWNED_GAMES_SYNC_LOG_BQ_SCHEMA).num_rows, 2)

    def test_wishlist_eresult_staircase_and_parquet(self):
        session = MagicMock(headers={})
        session.get.side_effect = [
            _mock_resp(200, {"response": {"items": [{"appid": 1145360, "priority": 1, "date_added": 99_999_999_999}]}}, {"X-eresult": "1"}),
            _mock_resp(200, {"response": {}}, {"X-eresult": "1"}),
            _mock_resp(200, {"response": {}}, {"X-eresult": "15"}),
            _mock_resp(200, {"response": {}}, {"X-eresult": "84"}),
            _mock_resp(200, {"response": {}}, {}),
        ]
        http = SteamHttpClient(None, min_interval_seconds=0, retry_on_429=False, session=session)
        r_items = fetch_wishlist(http, "1")
        r_empty = fetch_wishlist(http, "2")
        r_priv = fetch_wishlist(http, "3")
        self.assertEqual((r_items["is_public"], r_items["eresult"], r_items["item_count"]), (True, ERESULT_OK, 1))
        self.assertEqual((r_empty["is_public"], r_empty["item_count"]), (True, 0))
        self.assertEqual((r_priv["is_public"], r_priv["eresult"]), (False, ERESULT_ACCESS_DENIED))

        with self.assertRaises(SteamApiError) as ctx:
            fetch_wishlist(http, "4")
        self.assertEqual(ctx.exception.status_code, 429)
        with self.assertRaises(SteamApiError):
            fetch_wishlist(http, "5")

        snap, log = wishlist_to_rows([(r_items, NOW), (r_empty, NOW), (r_priv, NOW)])
        self.assertIsNone(_roundtrip(snap, WISHLIST_SNAPSHOTS_BQ_SCHEMA).to_pylist()[0]["date_added"])
        self.assertEqual(_roundtrip(log, WISHLIST_SYNC_LOG_BQ_SCHEMA).num_rows, 3)

        pacer = StaircasePacer([3.0, 2.0, 1.0], step_seconds=600.0, start_clock=0.0)
        self.assertEqual(pacer.record_success(600.0), (True, 3.0, 2.0))
        self.assertEqual(pacer.record_success(1200.0), (True, 2.0, 1.0))
        self.assertEqual(pacer.on_rate_limit(1300.0), ("cruise", 1.0, 2.0))
        self.assertEqual(pacer.on_rate_limit(2000.0), ("cruise", 2.0, 2.7))


if __name__ == "__main__":
    unittest.main()
