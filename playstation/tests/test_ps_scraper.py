"""High-signal unit tests for PlayStation API quirks, Parquet serialization, and operational guardrails."""

from __future__ import annotations

import json
import tempfile
import time
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow.parquet as pq
from psnawp_api.core.psnawp_exceptions import (
    PSNAWPForbiddenError,
    PSNAWPTooManyRequestsError,
    PSNAWPUnauthorizedError,
)

from ps_scraper.bq import (
    bucket_filter,
    check_no_partition_expiration,
    compute_account_bucket,
    load_rows_parquet,
    record_run,
    rows_to_arrow_table,
    table_to_parquet_buffer,
)
from ps_scraper.http_client import (
    PsnApiError,
    PsnHttpClient,
    load_cached_token,
    redact_secrets,
    save_cached_token,
)
from ps_scraper.sync_concepts import CONCEPTS_STAGING_BQ_SCHEMA, fetch_concepts
from ps_scraper.sync_details import (
    GAMES_STAGING_BQ_SCHEMA,
    MEDIA_BQ_SCHEMA,
    PRICING_BQ_SCHEMA,
    RATINGS_BQ_SCHEMA,
    SUBSCRIPTIONS_BQ_SCHEMA,
    parse_concept,
    parse_sku_and_offers,
)
from ps_scraper.sync_friends import (
    PLAYER_FRIENDS_STAGING_BQ_SCHEMA,
    PLAYER_FRIENDS_STATE_STAGING_BQ_SCHEMA,
    PLAYER_SEED_STAGING_BQ_SCHEMA,
    fetch_friend_list,
)
from ps_scraper.sync_owned_games import (
    OWNED_GAMES_SNAPSHOTS_BQ_SCHEMA,
    OWNED_GAMES_SYNC_LOG_BQ_SCHEMA,
    fetch_owned_games,
    observations_to_rows,
    parse_iso_duration_seconds,
)
from ps_scraper.sync_players import PLAYERS_STAGING_BQ_SCHEMA, fetch_players_batch
from ps_scraper.sync_products import (
    PRODUCTS_STAGING_BQ_SCHEMA,
    fetch_concept_products,
    parse_product,
)

NOW = datetime(2026, 12, 23, 18, 0, 0, tzinfo=timezone.utc)


def _roundtrip(rows: list[dict], bq_schema):
    return pq.read_table(table_to_parquet_buffer(rows_to_arrow_table(rows, bq_schema)))


def _osl(
    offer_id: str,
    *,
    retail_pct: int,
    promo_id: int | None = None,
    start: str = "2026-12-21T08:00:00Z",
    end: str | None = "2027-01-09T07:59:00Z",
    exclusive: bool = False,
    entitled_to: str | None = None,
    branding: str | None = None,
    stack_only: bool = False,
) -> str:
    meta: dict = {"id": offer_id, "start": start, "exclusive": exclusive}
    if end is not None:
        meta["end"] = end
    if promo_id is not None:
        meta["promoId"] = promo_id
    if branding is not None:
        meta["display"] = {"branding": branding}
    qual = {"criteria": {"entitledTo": entitled_to}} if entitled_to else {}
    item_reward: dict = {"discount": {"percent": {"retail": retail_pct, "wholesale": None}}}
    if stack_only:
        item_reward["stackOnly"] = True
    return json.dumps({"metadata": meta, "qualification": qual, "reward": {"itemReward": item_reward}})


class TestHttpAndBqGuardrails(unittest.TestCase):
    def test_secret_redaction_and_transient_retry(self) -> None:
        secret = "SUPERSECRETNPSSO64CHARS"
        raw = f"Cookie npsso={secret}; Authorization: Bearer tok_abc.123 {secret}"
        redacted = redact_secrets(raw, secret)
        self.assertNotIn(secret, redacted)
        self.assertNotIn("tok_abc.123", redacted)

        auth = MagicMock()
        ok_resp = MagicMock()
        ok_resp.json.return_value = {"ok": True}
        auth.get.side_effect = [PSNAWPTooManyRequestsError(f"429 {secret}"), ok_resp]
        sleeps: list[float] = []
        http = PsnHttpClient(secret, max_retries=2, base_backoff_seconds=2.0, authenticator=auth, sleep_fn=sleeps.append)
        self.assertEqual(http.get_json("https://m.np.playstation.com/test"), {"ok": True})
        self.assertEqual(sleeps, [2.0])

        auth.get.side_effect = PSNAWPTooManyRequestsError(f"429 {secret}")
        with self.assertRaises(PsnApiError) as ctx:
            http.get_json("https://m.np.playstation.com/test")
        self.assertNotIn(secret, str(ctx.exception))

    def test_token_cache_roundtrip_npsso_rotation_and_expiry(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cache = Path(td) / ".psn_token.json"
            tok = {
                "access_token": "acc_1",
                "refresh_token": "ref_1",
                "refresh_token_expires_at": time.time() + 3600,
            }
            save_cached_token(cache, "NPSSO_A", tok)
            self.assertEqual(load_cached_token(cache, "NPSSO_A")["access_token"], "acc_1")
            # Rotating PSN_NPSSO automatically invalidates the old cache.
            self.assertIsNone(load_cached_token(cache, "NPSSO_B"))
            # Expired refresh token is ignored.
            save_cached_token(cache, "NPSSO_A", {**tok, "refresh_token_expires_at": time.time() - 10})
            self.assertIsNone(load_cached_token(cache, "NPSSO_A"))

    def test_proactive_and_401_token_refresh(self) -> None:
        now = time.time()
        auth = MagicMock()
        auth.token_response = {
            "access_token": "old_acc",
            "refresh_token": "ref_1",
            "access_token_expires_at": now + 30.0,  # within 120s buffer
            "refresh_token_expires_at": now + 86400.0,
        }

        def _do_refresh() -> None:
            auth.token_response = {
                "access_token": "new_acc",
                "refresh_token": "ref_1",
                "access_token_expires_at": now + 3600.0,
                "refresh_token_expires_at": now + 86400.0,
            }

        auth.fetch_access_token_from_refresh.side_effect = _do_refresh
        ok_resp = MagicMock()
        ok_resp.json.return_value = {"ok": True}
        auth.get.return_value = ok_resp
        http = PsnHttpClient("NPSSO", max_retries=0, authenticator=auth)
        self.assertEqual(http.get_json("https://m.np.playstation.com/test"), {"ok": True})
        self.assertEqual(auth.fetch_access_token_from_refresh.call_count, 1)
        self.assertEqual(auth.token_response["access_token"], "new_acc")

        # Reactive single refresh on 401 Expired token even when access_token_expires_at is still future.
        auth.fetch_access_token_from_refresh.reset_mock()
        auth.get.side_effect = [PSNAWPUnauthorizedError("Expired token"), ok_resp]
        self.assertEqual(http.get_json("https://m.np.playstation.com/test"), {"ok": True})
        self.assertEqual(auth.fetch_access_token_from_refresh.call_count, 1)
        self.assertEqual(auth.get.call_count, 3)

        # Second consecutive 401 raises without looping.
        auth.fetch_access_token_from_refresh.reset_mock()
        auth.get.side_effect = [PSNAWPUnauthorizedError("Expired token"), PSNAWPUnauthorizedError("Expired token")]
        with self.assertRaises(PSNAWPUnauthorizedError):
            http.get_json("https://m.np.playstation.com/test")
        self.assertEqual(auth.fetch_access_token_from_refresh.call_count, 1)

    def test_partition_expiration_guard_list_inference_and_record_run(self) -> None:
        mock_bq = MagicMock()
        mock_bq.get_table.return_value.time_partitioning.expiration_ms = 5_184_000_000
        with self.assertRaises(RuntimeError):
            check_no_partition_expiration(mock_bq, ["p.d.pricing_history"])

        rows = [{"concept_id": 10000762, "name": "Spider-Man", "source": "category_grid_daily", "synced_at": NOW}]
        load_rows_parquet(mock_bq, "p.s.concepts_staging", rows, CONCEPTS_STAGING_BQ_SCHEMA)
        cfg = mock_bq.load_table_from_file.call_args.kwargs["job_config"]
        self.assertTrue(cfg.parquet_options.enable_list_inference)

        record_run(
            mock_bq, "p.d", run_id="r1", pipeline_name="concepts", sync_mode="DAILY",
            started_at=NOW, status="failed", error_message="boom npsso=TOPSECRET", secret="TOPSECRET",
        )
        buf = mock_bq.load_table_from_file.call_args.args[0]
        row = pq.read_table(buf).to_pylist()[0]
        self.assertEqual(row["status"], "FAILED")
        self.assertNotIn("TOPSECRET", row["error_message"])


class TestDiscoveryAndPagination(unittest.TestCase):
    def test_concepts_pagination_and_graphql_error(self) -> None:
        http = MagicMock()
        http.get_json.side_effect = [
            {"data": {"categoryGridRetrieve": {"concepts": [{"id": "10", "name": None}], "pageInfo": {"isLast": False}}}},
            {"data": {"categoryGridRetrieve": {"concepts": [{"id": "10", "name": "Game Ten"}, {"id": "20", "name": "Game Twenty"}], "pageInfo": {"isLast": True}}}},
        ]
        found = fetch_concepts(http, ["webBasePrice:0-199"])
        self.assertEqual(found, {10: "Game Ten", 20: "Game Twenty"})

        rows = [{"concept_id": cid, "name": name, "source": "category_grid_daily", "synced_at": NOW} for cid, name in found.items()]
        self.assertEqual(_roundtrip(rows, CONCEPTS_STAGING_BQ_SCHEMA).num_rows, 2)

        http.get_json.side_effect = [{"errors": [{"message": "PersistedQueryNotFound"}]}]
        with self.assertRaises(PsnApiError):
            fetch_concepts(http, ["webBasePrice:0-199"])

    def test_products_stalled_pagination_guard(self) -> None:
        http = MagicMock()
        http.get_json.side_effect = [
            {"products": [{"id": "P1"}], "totalCount": 5, "nextOffset": 0},
        ]
        items = fetch_concept_products(http, 123)
        self.assertEqual(len(items), 1)
        self.assertEqual(http.get_json.call_count, 1)


class TestSonyApiQuirksAndParquet(unittest.TestCase):
    def test_far_cry_6_multi_sku_filters_disc_upgrade_and_streaming(self) -> None:
        skus = [
            {
                "id": "UP0001-PPSA01876_00-FC6EDSTANDARD000-U004",
                "price": 0, "type": "STANDARD", "storeFronts": ["PS5"],
                "entitlements": [{"featureType": "NOT_APPLICABLE"}, {"featureType": "DISC_REQUIRED"}],
            },
            {
                "id": "UP0001-PPSA01876_00-FC6EDSTANDARD000-UC01",
                "price": 9999, "type": "STANDARD", "storeFronts": ["PS5"], "offerOnlyFlag": True,
                "contentCollections": [{"id": "SUB001-SUBC00002_00-ECBSG0F5576Y4QJD", "branding": "PS_PLUS_STREAM", "startDate": "2023-06-20T15:00:00Z"}],
                "entitlements": [{"featureType": "FULL_GAME"}],
            },
            {
                "id": "UP0001-PPSA01876_00-FC6EDSTANDARD000-U003",
                "price": 5999, "type": "STANDARD", "storeFronts": ["PS5", "WEB_STORE"],
                "contentCollections": [
                    {"id": "SUB001-SUBC00002_00-7AAADDCVWBBFRN2A", "branding": "PS_PLUS_DOWNLOAD", "startDate": "2024-03-07T15:10:00Z"},
                    {"id": "UP0001-PPSA15768_00-M62DM1E9K9IVJSVN", "branding": "UBISOFT_PLUS", "startDate": "2024-03-07T15:10:00Z"},
                ],
                "entitlements": [{
                    "featureType": "FULL_GAME",
                    "spokenLanguages": ["en", "fr"],
                    "screenLanguages": ["en", "fr", "es_MX"],
                    "packages": [{"playablePlatform": "PS5", "size": 119448403968}],
                }],
            },
        ]
        offers = {
            "osls": [
                _osl("OFFER-PROD-20725_75", retail_pct=75, promo_id=20725),
                _osl("SUB001-SUBC00002_00-7AAADDCVWBBFRN2A", retail_pct=100, end=None, entitled_to="SUB001-SUBC00002_00-7AAADDCVWBBFRN2A", branding="PS_PLUS_DOWNLOAD"),
            ],
            "skuRelevancy": [{
                "skuId": "UP0001-PPSA01876_00-FC6EDSTANDARD000-U003",
                "offerAvailability": [
                    {"offerId": "OFFER-PROD-20725_75", "startDate": "2026-12-21T08:00:00Z", "endDate": "2027-01-09T07:59:00Z"},
                    {"offerId": "SUB001-SUBC00002_00-7AAADDCVWBBFRN2A", "startDate": "2024-03-07T15:10:00Z"},
                ],
            }],
        }
        parsed = parse_sku_and_offers(skus, offers, NOW)
        self.assertEqual(parsed["primary_sku_id"], "UP0001-PPSA01876_00-FC6EDSTANDARD000-U003")
        self.assertFalse(parsed["is_free"])
        self.assertEqual((parsed["original_price_cents"], parsed["discount_pct"], parsed["final_price_cents"]), (5999, 75, 1499))
        self.assertEqual((parsed["plus_discount_pct"], parsed["plus_final_price_cents"]), (75, 1499))
        self.assertEqual(parsed["promo_id"], 20725)
        self.assertIsInstance(parsed["promo_start_at"], datetime)
        self.assertEqual(parsed["subscription_brands"], ["PS_PLUS_DOWNLOAD", "PS_PLUS_STREAM", "UBISOFT_PLUS"])

    def test_filters_entitlement_gated_trial_and_legacy_ps_now_collections(self) -> None:
        skus = [
            {
                "id": "SKU-PREORD", "price": 0, "type": "STANDARD", "storeFronts": ["PS4", "WEB_STORE"],
                "eligibilities": [{"operator": "TRUE", "operand": "IS_ACTIVE", "name": "Pre-Order"}],
                "entitlements": [{"featureType": "FULL_GAME"}],
            },
            {
                "id": "SKU-DEMO", "price": 0, "type": "STANDARD", "storeFronts": ["PS5", "WEB_STORE"],
                "eligibilities": [], "entitlements": [{"featureType": "TRIAL"}],
            },
            {
                "id": "SKU-RETAIL", "price": 1999, "type": "STANDARD", "storeFronts": ["PS4", "WEB_STORE"],
                "eligibilities": [{"operator": "FALSE", "operand": "IS_ACTIVE", "name": "Pre-Order"}],
                "entitlements": [{"featureType": "FULL_GAME"}],
                "contentCollections": [
                    {"id": "IP9101-NPIA90010_01-RWD-101544", "branding": "PS_NOW", "startDate": "2020-01-01T00:00:00Z"},
                    {"id": "IP9101-NPIA90005_01-RWD-1062", "branding": "PS_PLUS", "startDate": "2022-09-01T00:00:00Z"},
                    {"id": "SUB001-SUBC00002_00-PBJ490HY1ZXGMFRV", "branding": "PS_PLUS_CLASSICS", "startDate": "2022-06-01T00:00:00Z"},
                ],
            },
        ]
        parsed = parse_sku_and_offers(skus, {"osls": [], "skuRelevancy": []}, NOW)
        self.assertEqual(parsed["primary_sku_id"], "SKU-RETAIL")
        self.assertEqual(parsed["original_price_cents"], 1999)
        self.assertEqual(parsed["subscription_brands"], ["PS_PLUS_CLASSICS"])
        self.assertEqual(parsed["subscription_collection_ids"], ["SUB001-SUBC00002_00-PBJ490HY1ZXGMFRV"])

    def test_stacked_and_standalone_plus_discounts_match_sony_rounding(self) -> None:
        skus = [{"id": "SKU1", "price": 1449, "type": "STANDARD", "storeFronts": ["PS5", "WEB_STORE"], "entitlements": []}]
        offers = {
            "osls": [
                _osl("OFFER-1", retail_pct=25, promo_id=20900),
                _osl("OFFER-2", retail_pct=25, promo_id=20900, entitled_to="IP9101-NPIA90005_00-PLUS00", branding="PS_PLUS", stack_only=True),
            ],
            "skuRelevancy": [{
                "skuId": "SKU1",
                "offerAvailability": [
                    {"offerId": "OFFER-1", "startDate": "2026-12-21T08:00:00Z", "endDate": "2027-01-09T07:59:00Z"},
                    {"offerId": "OFFER-2", "startDate": "2026-12-21T08:00:00Z", "endDate": "2027-01-09T07:59:00Z"},
                ],
            }],
        }
        parsed = parse_sku_and_offers(skus, offers, NOW)
        self.assertEqual((parsed["discount_pct"], parsed["final_price_cents"]), (25, 1086))
        self.assertEqual((parsed["plus_discount_pct"], parsed["plus_final_price_cents"]), (50, 724))

        standalone = parse_sku_and_offers(
            [{"id": "SKU1", "price": 1699, "type": "STANDARD", "storeFronts": ["WEB_STORE"], "entitlements": []}],
            {
                "osls": [_osl("OFFER-P", retail_pct=10, promo_id=21194, entitled_to="IP9101-NPIA90005_00-PLUS00", branding="PS_PLUS")],
                "skuRelevancy": [{"skuId": "SKU1", "offerAvailability": [{"offerId": "OFFER-P", "startDate": "2026-12-21T08:00:00Z", "endDate": "2027-01-09T07:59:00Z"}]}],
            },
            NOW,
        )
        self.assertEqual((standalone["discount_pct"], standalone["final_price_cents"]), (0, 1699))
        self.assertEqual((standalone["plus_discount_pct"], standalone["plus_final_price_cents"]), (10, 1529))

    def test_parse_concept_splits_tight_pricing_hash_and_parquet_roundtrip(self) -> None:
        raw = {
            "id": 10000762,
            "name": "Marvel's Spider-Man",
            "nameEn": "Marvel's Spider-Man",
            "publisherName": "Sony Interactive Entertainment",
            "titleIds": ["CUSA02299_00", "PPSA01467_00"],
            "releaseDate": {"date": None, "localizedDate": "Coming soon"},
            "descriptions": [{"type": "LONG", "desc": "Long desc"}],
            "media": {"images": [{"type": "MASTER", "url": "https://img/master.png"}], "videos": []},
            "categorizedProducts": [{"topCategory": "GAME", "ids": ["P1", "P2"]}],
            "contentRating": {"name": "ESRB_MATURE_17", "descriptors": [], "interactiveElements": []},
            "compatibilityNotices": [
                {"type": "NO_OF_PLAYERS", "value": 1},
                {"type": "CAESAR_HEADSET", "value": True},
                {"type": "GRAPHICS_ENHANCED", "value": True},
                {"type": "REMOTE_PLAY_SUPPORTED", "value": True},
            ],
            "starRating": {"total": "0", "score": "0.00", "count": []},
            "defaultProduct": {
                "id": "P1", "titleId": "PPSA01467_00", "targetPlatforms": ["PS5"],
                "isBestSelling": False, "isTrending": False,
                "descriptions": [{"type": "SHORT", "desc": "Be Greater."}],
                "media": {
                    "images": [
                        {"type": "BACKGROUND", "url": "https://img/bg.png"},
                        {"type": "SCREENSHOT", "url": "https://img/ss1.jpg"},
                    ],
                    "videos": [{"url": "https://vid/t1.mp4", "hlsUrl": "https://vid/t1.m3u8"}],
                },
                "skus": [{"id": "S1", "price": 4999, "type": "STANDARD", "storeFronts": ["WEB_STORE"], "entitlements": []}],
                "offers": {"osls": [], "skuRelevancy": []},
                "firstPrice": {"price": 4999, "startDate": "2023-05-04T14:00:00Z"},
            },
        }
        slices = parse_concept(raw, NOW)
        g, m, p, s, r = slices["game"], slices["media"], slices["pricing"], slices["subscriptions"], slices["ratings"]

        self.assertTrue(g["ps4"] and g["ps5"] and g["is_coming_soon"] and g["vr_supported"] and g["psvr2_supported"] and g["remote_play"] and g["ps5_pro_enhanced"])
        self.assertEqual(g["content_rating"], "ESRB_MATURE")
        self.assertEqual(g["short_description"], "Be Greater.")
        self.assertNotIn("raw_json", g)
        self.assertEqual(m["screenshot_urls"], ["https://img/ss1.jpg"])
        self.assertIsNone(r["star_rating_score"])

        # Tightened pricing_hash ignores isBestSelling/isTrending/promo noise, changes on price/discount.
        noisy = json.loads(json.dumps(raw))
        noisy["defaultProduct"]["isBestSelling"] = True
        noisy["defaultProduct"]["isTrending"] = True
        self.assertEqual(p["pricing_hash"], parse_concept(noisy, NOW)["pricing"]["pricing_hash"])

        changed = json.loads(json.dumps(raw))
        changed["defaultProduct"]["skus"][0]["price"] = 3999
        self.assertNotEqual(p["pricing_hash"], parse_concept(changed, NOW)["pricing"]["pricing_hash"])

        err_slices = parse_concept({"id": 999999999, "errorCode": 3166081}, NOW)
        self.assertFalse(err_slices["game"]["fetch_success"])
        self.assertEqual(err_slices["game"]["error_code"], 3166081)

        both = [slices, err_slices]
        self.assertEqual(_roundtrip([x["game"] for x in both], GAMES_STAGING_BQ_SCHEMA).num_rows, 2)
        self.assertEqual(_roundtrip([x["media"] for x in both], MEDIA_BQ_SCHEMA).num_rows, 2)
        self.assertEqual(_roundtrip([x["pricing"] for x in both], PRICING_BQ_SCHEMA).num_rows, 2)
        self.assertEqual(_roundtrip([x["subscriptions"] for x in both], SUBSCRIPTIONS_BQ_SCHEMA).num_rows, 2)
        self.assertEqual(_roundtrip([x["ratings"] for x in both], RATINGS_BQ_SCHEMA).num_rows, 2)

    def test_parse_bundle_product_entitlements_and_parquet_roundtrip(self) -> None:
        raw = {
            "id": "UP0001-CUSA15717_00-FARCRY3456BUNDLE",
            "conceptId": 233961,
            "titleId": "CUSA15717_00",
            "name": "FAR CRY ANTHOLOGY BUNDLE",
            "topCategory": "GAME",
            "storeClassification": "GAME",
            "storeDisplayClassification": "GAME_BUNDLE",
            "edition": {"name": "", "type": "STANDARD", "features": ["Far Cry 3", "Far Cry 4"]},
            "isDefaultProduct": False,
            "storeFronts": ["PS5", "PS4", "WEB_STORE"],
            "targetPlatforms": ["PS4", "PS5"],
            "releaseDate": "2021-10-07T04:00:00Z",
            "skus": [{
                "id": "UP0001-CUSA15717_00-FARCRY3456BUNDLE-U002",
                "price": 14999, "type": "STANDARD", "storeFronts": ["PS5", "PS4", "WEB_STORE"],
                "entitlements": [
                    {"id": "E1", "featureType": "FULL_GAME", "conceptId": 231486},
                    {"id": "E2", "featureType": "FULL_GAME", "conceptId": 201624},
                ],
            }],
            "offers": {"osls": [], "skuRelevancy": []},
        }
        row = parse_product(raw, concept_id=233961, now=NOW)
        self.assertEqual(row["entitlement_full_game_concept_ids"], [201624, 231486])
        self.assertEqual(row["original_price_cents"], 14999)
        self.assertNotIn("raw_json", row)
        restored = _roundtrip([row], PRODUCTS_STAGING_BQ_SCHEMA).to_pylist()[0]
        self.assertEqual(restored["product_id"], "UP0001-CUSA15717_00-FARCRY3456BUNDLE")
        self.assertEqual(restored["entitlement_full_game_concept_ids"], [201624, 231486])


class TestFriendsAndOwnedGames(unittest.TestCase):
    def test_friends_403_privacy_pagination_and_parquet(self) -> None:
        http = MagicMock()
        http.get_json.side_effect = [
            PSNAWPForbiddenError("Not permitted by access control"),
            {"friends": ["111", "222"], "totalItemCount": 3, "nextOffset": 2},
            {"friends": ["222", "333"], "totalItemCount": 3, "nextOffset": None},
        ]
        pub_priv, edges_priv, calls_priv = fetch_friend_list(http, "1000")
        self.assertEqual((pub_priv, edges_priv, calls_priv), (False, [], 1))

        pub_ok, edges_ok, calls_ok = fetch_friend_list(http, "1001")
        self.assertTrue(pub_ok)
        self.assertEqual(calls_ok, 2)
        self.assertEqual([e["friend_account_id"] for e in edges_ok], ["111", "222", "333"])
        self.assertEqual(compute_account_bucket("1001"), 1)
        self.assertEqual(compute_account_bucket("1255"), 55)
        self.assertEqual(bucket_filter("T", [1, 5]), " AND T.account_id_bucket IN (1, 5)")

        self.assertEqual(
            _roundtrip([{**e, "synced_at": NOW} for e in edges_ok], PLAYER_FRIENDS_STAGING_BQ_SCHEMA).num_rows,
            3,
        )
        self.assertEqual(
            _roundtrip(
                [{"account_id": "1001", "account_id_bucket": 1, "friends_public": True, "synced_at": NOW}],
                PLAYER_FRIENDS_STATE_STAGING_BQ_SCHEMA,
            ).num_rows,
            1,
        )
        self.assertEqual(
            _roundtrip(
                [{"account_id": "1001", "account_id_bucket": 1, "online_id": "PlayerOne", "source": "search", "synced_at": NOW}],
                PLAYER_SEED_STAGING_BQ_SCHEMA,
            ).num_rows,
            1,
        )

    def test_owned_games_403_duration_concept_id_and_parquet(self) -> None:
        self.assertEqual(parse_iso_duration_seconds("PT30H20M48S"), 109_248)
        self.assertEqual(parse_iso_duration_seconds("P1DT2H3M4.5S"), 93_784)
        self.assertEqual(parse_iso_duration_seconds("PT0S"), 0)
        self.assertEqual(parse_iso_duration_seconds(None), 0)

        http = MagicMock()
        http.get_json.side_effect = [
            PSNAWPForbiddenError("hidden"),
            {"titles": [], "totalItemCount": 0, "nextOffset": None},
            {
                "titles": [
                    {
                        "titleId": "CUSA04958_00",
                        "category": "not_found",
                        "service": "none_purchased",
                        "playCount": 23,
                        "playDuration": "PT30H20M48S",
                        "concept": {"id": 221742},
                        "firstPlayedDateTime": "2017-06-19T19:39:35.790000Z",
                        "lastPlayedDateTime": "2017-07-25T12:42:27.110000Z",
                    }
                ],
                "totalItemCount": 1422,
                "nextOffset": 200,
            },
        ]
        priv, _ = fetch_owned_games(http, "100")
        empty_pub, _ = fetch_owned_games(http, "200")
        pub, pub_calls = fetch_owned_games(http, "300")
        self.assertFalse(priv["is_public"])
        self.assertTrue(empty_pub["is_public"] and empty_pub["game_count"] == 0)
        self.assertTrue(pub["is_public"] and pub["game_count"] == 1422 and len(pub["games"]) == 1 and pub_calls == 1)

        snap, log = observations_to_rows([(priv, NOW), (empty_pub, NOW), (pub, NOW)])
        snap_rows = _roundtrip(snap, OWNED_GAMES_SNAPSHOTS_BQ_SCHEMA).to_pylist()
        self.assertEqual(len(snap_rows), 1)
        self.assertEqual(snap_rows[0]["dt"], date(2026, 12, 23))
        self.assertEqual(snap_rows[0]["concept_id"], 221742)
        self.assertEqual(snap_rows[0]["play_duration_seconds"], 109_248)
        self.assertEqual(snap_rows[0]["service"], "none_purchased")
        self.assertEqual(_roundtrip(log, OWNED_GAMES_SYNC_LOG_BQ_SCHEMA).num_rows, 3)

    def test_players_batch_positional_alignment_platform_norm_and_parquet(self) -> None:
        http = MagicMock()
        http.get_json.side_effect = [
            {
                "profiles": [
                    {
                        "onlineId": "FuGaShi09", "aboutMe": " hi ", "isPlus": True, "isOfficiallyVerified": False,
                        "languages": ["nl-NL", "en-US"],
                        "avatars": [{"size": "s", "url": "http://s"}, {"size": "xl", "url": "http://xl"}],
                    },
                    {"onlineId": "Ouragan65", "aboutMe": "", "isPlus": False, "languages": ["fr-FR"], "avatars": []},
                    {"onlineId": "PrivateUser", "aboutMe": "", "isPlus": True, "languages": ["en-US"], "avatars": []},
                ]
            },
            {
                "basicPresences": [
                    {
                        "accountId": "101", "availability": "availableToPlay",
                        "primaryPlatformInfo": {"onlineStatus": "online", "platform": "PS5", "lastOnlineDate": "2027-01-02T00:56:28.393Z"},
                    },
                    {
                        "accountId": "102", "availability": "unavailable", "lastAvailableDate": "2023-03-03T19:02:16.384Z",
                        "primaryPlatformInfo": {"onlineStatus": "offline", "platform": "ps4", "lastOnlineDate": "2023-03-03T19:02:16.384Z"},
                    },
                    {},
                ]
            },
        ]
        rows = fetch_players_batch(http, ["101", "102", "103"])
        self.assertEqual(len(rows), 3)
        self.assertEqual((rows[0]["online_id"], rows[0]["primary_platform"], rows[0]["avatar_url"], rows[0]["presence_public"]), ("FuGaShi09", "PS5", "http://xl", True))
        self.assertEqual((rows[1]["primary_platform"], rows[1]["presence_public"], rows[1]["is_plus"]), ("PS4", True, False))
        self.assertEqual((rows[2]["online_id"], rows[2]["presence_public"], rows[2]["primary_platform"], rows[2]["last_online_at"]), ("PrivateUser", False, None, None))

        restored = _roundtrip([{**r, "synced_at": NOW} for r in rows], PLAYERS_STAGING_BQ_SCHEMA).to_pylist()
        self.assertEqual([r["account_id"] for r in restored], ["101", "102", "103"])

        # Mismatched batch lengths must fail loudly rather than misaligning accounts.
        http.get_json.side_effect = [{"profiles": [{}]}, {"basicPresences": [{}, {}]}]
        with self.assertRaises(PsnApiError):
            fetch_players_batch(http, ["101", "102"])


if __name__ == "__main__":
    unittest.main()
