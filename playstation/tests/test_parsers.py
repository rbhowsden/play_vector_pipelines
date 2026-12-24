from __future__ import annotations

import json
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from ps_scraper.parsers import parse_concept, parse_product, parse_sku_and_offers

NOW = datetime(2026, 12, 23, 18, 0, 0, tzinfo=timezone.utc)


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
    meta: dict = {
        "id": offer_id,
        "start": start,
        "exclusive": exclusive,
    }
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


class TestParsers(unittest.TestCase):
    def test_far_cry_6_multi_sku_filters_disc_upgrade_and_streaming(self) -> None:
        skus = [
            {
                "id": "UP0001-PPSA01876_00-FC6EDSTANDARD000-U004",
                "displayPrice": "Free",
                "price": 0,
                "type": "STANDARD",
                "storeFronts": ["PS5"],
                "entitlements": [{"featureType": "NOT_APPLICABLE"}, {"featureType": "DISC_REQUIRED"}],
            },
            {
                "id": "UP0001-PPSA01876_00-FC6EDSTANDARD000-UC01",
                "displayPrice": "$99.99",
                "price": 9999,
                "type": "STANDARD",
                "storeFronts": ["PS5"],
                "offerOnlyFlag": True,
                "contentCollections": [
                    {
                        "id": "SUB001-SUBC00002_00-ECBSG0F5576Y4QJD",
                        "branding": "PS_PLUS_STREAM",
                        "startDate": "2023-06-20T15:00:00Z",
                    }
                ],
                "entitlements": [{"featureType": "FULL_GAME"}],
            },
            {
                "id": "UP0001-PPSA01876_00-FC6EDSTANDARD000-U003",
                "displayPrice": "$59.99",
                "price": 5999,
                "type": "STANDARD",
                "storeFronts": ["PS5", "WEB_STORE"],
                "contentCollections": [
                    {
                        "id": "SUB001-SUBC00002_00-7AAADDCVWBBFRN2A",
                        "branding": "PS_PLUS_DOWNLOAD",
                        "startDate": "2024-03-07T15:10:00Z",
                    },
                    {
                        "id": "UP0001-PPSA15768_00-M62DM1E9K9IVJSVN",
                        "branding": "UBISOFT_PLUS",
                        "startDate": "2024-03-07T15:10:00Z",
                    },
                ],
                "entitlements": [
                    {
                        "featureType": "FULL_GAME",
                        "spokenLanguages": ["en", "fr"],
                        "screenLanguages": ["en", "fr", "es_MX"],
                        "packages": [{"playablePlatform": "PS5", "size": 119448403968}],
                    }
                ],
            },
        ]
        offers = {
            "osls": [
                _osl("OFFER-PROD-20725_75", retail_pct=75, promo_id=20725),
                _osl(
                    "SUB001-SUBC00002_00-7AAADDCVWBBFRN2A",
                    retail_pct=100,
                    end=None,
                    entitled_to="SUB001-SUBC00002_00-7AAADDCVWBBFRN2A",
                    branding="PS_PLUS_DOWNLOAD",
                ),
            ],
            "skuRelevancy": [
                {
                    "skuId": "UP0001-PPSA01876_00-FC6EDSTANDARD000-U003",
                    "offerAvailability": [
                        {
                            "offerId": "OFFER-PROD-20725_75",
                            "startDate": "2026-12-21T08:00:00Z",
                            "endDate": "2027-01-09T07:59:00Z",
                        },
                        {
                            "offerId": "SUB001-SUBC00002_00-7AAADDCVWBBFRN2A",
                            "startDate": "2024-03-07T15:10:00Z",
                        },
                    ],
                }
            ],
        }

        parsed = parse_sku_and_offers(skus, offers, NOW)
        self.assertEqual(parsed["primary_sku_id"], "UP0001-PPSA01876_00-FC6EDSTANDARD000-U003")
        self.assertFalse(parsed["is_free"])
        self.assertEqual(parsed["original_price_cents"], 5999)
        self.assertEqual(parsed["discount_pct"], 75)
        self.assertEqual(parsed["final_price_cents"], 1499)
        self.assertEqual(parsed["plus_discount_pct"], 75)
        self.assertEqual(parsed["plus_final_price_cents"], 1499)
        self.assertEqual(parsed["promo_id"], 20725)
        self.assertEqual(
            parsed["subscription_brands"],
            ["PS_PLUS_DOWNLOAD", "PS_PLUS_STREAM", "UBISOFT_PLUS"],
        )

    def test_filters_entitlement_gated_and_trial_skus(self) -> None:
        # Matches The Last of Us Remastered (operator=TRUE Pre-Order) + Dead Island 2 (TRIAL demo)
        skus = [
            {
                "id": "SKU-PREORD",
                "price": 0,
                "type": "STANDARD",
                "storeFronts": ["PS4", "WEB_STORE"],
                "eligibilities": [{"operator": "TRUE", "operand": "IS_ACTIVE", "name": "Pre-Order"}],
                "entitlements": [{"featureType": "FULL_GAME"}],
            },
            {
                "id": "SKU-DEMO",
                "price": 0,
                "type": "STANDARD",
                "storeFronts": ["PS5", "WEB_STORE"],
                "eligibilities": [],
                "entitlements": [{"featureType": "TRIAL"}],
            },
            {
                "id": "SKU-RETAIL",
                "price": 1999,
                "type": "STANDARD",
                "storeFronts": ["PS4", "WEB_STORE"],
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
        self.assertFalse(parsed["is_free"])
        self.assertEqual(parsed["original_price_cents"], 1999)
        self.assertEqual(parsed["subscription_brands"], ["PS_PLUS_CLASSICS"])
        self.assertEqual(parsed["subscription_collection_ids"], ["SUB001-SUBC00002_00-PBJ490HY1ZXGMFRV"])

    def test_stacked_plus_discount_matches_sony_rounding(self) -> None:
        skus = [
            {
                "id": "EB1737-PPSA37088_00-0361230927179686-U001",
                "price": 1449,
                "type": "STANDARD",
                "storeFronts": ["PS5", "WEB_STORE"],
                "entitlements": [],
            }
        ]
        offers = {
            "osls": [
                _osl("OFFER-PROD-20900_25", retail_pct=25, promo_id=20900),
                _osl(
                    "OFFER-PROD-20900-PSP_25",
                    retail_pct=25,
                    promo_id=20900,
                    entitled_to="IP9101-NPIA90005_00-PLUS00",
                    branding="PS_PLUS",
                    stack_only=True,
                ),
            ],
            "skuRelevancy": [
                {
                    "skuId": "EB1737-PPSA37088_00-0361230927179686-U001",
                    "offerAvailability": [
                        {"offerId": "OFFER-PROD-20900_25", "startDate": "2026-12-21T08:00:00Z", "endDate": "2027-01-09T07:59:00Z"},
                        {"offerId": "OFFER-PROD-20900-PSP_25", "startDate": "2026-12-21T08:00:00Z", "endDate": "2027-01-09T07:59:00Z"},
                    ],
                }
            ],
        }
        parsed = parse_sku_and_offers(skus, offers, NOW)
        self.assertEqual(parsed["discount_pct"], 25)
        self.assertEqual(parsed["final_price_cents"], 1086)
        self.assertEqual(parsed["plus_discount_pct"], 50)
        self.assertEqual(parsed["plus_final_price_cents"], 724)

    def test_standalone_plus_discount_only(self) -> None:
        skus = [{"id": "SKU1", "price": 1699, "type": "STANDARD", "storeFronts": ["WEB_STORE"], "entitlements": []}]
        offers = {
            "osls": [
                _osl(
                    "OFFER-PROD-21194_10",
                    retail_pct=10,
                    promo_id=21194,
                    entitled_to="IP9101-NPIA90005_00-PLUS00",
                    branding="PS_PLUS",
                ),
            ],
            "skuRelevancy": [
                {
                    "skuId": "SKU1",
                    "offerAvailability": [
                        {"offerId": "OFFER-PROD-21194_10", "startDate": "2026-12-21T08:00:00Z", "endDate": "2027-01-09T07:59:00Z"},
                    ],
                }
            ],
        }
        parsed = parse_sku_and_offers(skus, offers, NOW)
        self.assertEqual(parsed["discount_pct"], 0)
        self.assertEqual(parsed["final_price_cents"], 1699)
        self.assertEqual(parsed["plus_discount_pct"], 10)
        self.assertEqual(parsed["plus_final_price_cents"], 1529)
        self.assertEqual(parsed["promo_id"], 21194)

    def test_parse_concept_splits_slices_and_fixes_media_platforms_vr_ratings(self) -> None:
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
                "id": "P1",
                "titleId": "PPSA01467_00",
                "targetPlatforms": ["PS5"],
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
        g, m, p, s, r = (
            slices["game"],
            slices["media"],
            slices["pricing"],
            slices["subscriptions"],
            slices["ratings"],
        )

        # Game fixes: cross-gen from titleIds, is_coming_soon, VR/PSVR2/PS5 Pro, normalized ESRB
        self.assertTrue(g["ps4"])
        self.assertTrue(g["ps5"])
        self.assertTrue(g["is_coming_soon"])
        self.assertTrue(g["vr_supported"])
        self.assertTrue(g["psvr2_supported"])
        self.assertTrue(g["remote_play"])
        self.assertTrue(g["ps5_pro_enhanced"])
        self.assertEqual(g["content_rating"], "ESRB_MATURE")
        self.assertEqual(g["short_description"], "Be Greater.")

        # Media fallback from defaultProduct.media
        self.assertEqual(m["master_image_url"], "https://img/master.png")
        self.assertEqual(m["background_image_url"], "https://img/bg.png")
        self.assertEqual(m["screenshot_urls"], ["https://img/ss1.jpg"])
        self.assertEqual(m["trailer_urls"], ["https://vid/t1.mp4"])
        self.assertEqual(m["trailer_hls_urls"], ["https://vid/t1.m3u8"])

        # Ratings fix: 0 total -> NULL score
        self.assertIsNone(r["star_rating_score"])
        self.assertEqual(r["star_rating_total"], 0)

        # Independent pricing, subscriptions & ratings hashes are deterministic
        self.assertNotIn("subscription_brands", p)
        self.assertEqual(s["subscription_brands"], [])
        slices2 = parse_concept(raw, datetime(2026, 12, 24, 0, 0, 0, tzinfo=timezone.utc))
        self.assertEqual(p["pricing_hash"], slices2["pricing"]["pricing_hash"])
        self.assertEqual(s["subscriptions_hash"], slices2["subscriptions"]["subscriptions_hash"])
        self.assertEqual(r["ratings_hash"], slices2["ratings"]["ratings_hash"])

    def test_parse_concept_error_record(self) -> None:
        raw = {"id": 999999999, "country": "US", "language": "en", "revisionIds": {}, "errorCode": 3166081}
        slices = parse_concept(raw, NOW)
        self.assertFalse(slices["game"]["fetch_success"])
        self.assertEqual(slices["game"]["error_code"], 3166081)
        self.assertEqual(len(slices["pricing"]["pricing_hash"]), 64)
        self.assertEqual(len(slices["subscriptions"]["subscriptions_hash"]), 64)
        self.assertEqual(len(slices["ratings"]["ratings_hash"]), 64)

    def test_parse_bundle_product_entitlement_concept_ids(self) -> None:
        raw = {
            "id": "UP0001-CUSA15717_00-FARCRY3456BUNDLE",
            "conceptId": 233961,
            "titleId": "CUSA15717_00",
            "name": "FAR CRY ANTHOLOGY BUNDLE",
            "topCategory": "GAME",
            "storeClassification": "GAME",
            "storeDisplayClassification": "GAME_BUNDLE",
            "edition": {"name": "", "type": "STANDARD", "features": ["Far Cry 3", "Far Cry 4", "Far Cry 5", "Far Cry 6"]},
            "isDefaultProduct": False,
            "storeFronts": ["PS5", "PS4", "WEB_STORE"],
            "targetPlatforms": ["PS4", "PS5"],
            "skus": [
                {
                    "id": "UP0001-CUSA15717_00-FARCRY3456BUNDLE-U002",
                    "price": 14999,
                    "type": "STANDARD",
                    "storeFronts": ["PS5", "PS4", "WEB_STORE"],
                    "entitlements": [
                        {"id": "E1", "featureType": "FULL_GAME", "conceptId": 231486},
                        {"id": "E2", "featureType": "FULL_GAME", "conceptId": 201624},
                        {"id": "E3", "featureType": "FULL_GAME", "conceptId": 221692},
                        {"id": "E4", "featureType": "FULL_GAME", "conceptId": 233961},
                    ],
                }
            ],
            "offers": {"osls": [], "skuRelevancy": []},
        }
        row = parse_product(raw, concept_id=233961, now=NOW)
        self.assertEqual(row["entitlement_full_game_concept_ids"], [201624, 221692, 231486, 233961])
        self.assertEqual(row["original_price_cents"], 14999)


if __name__ == "__main__":
    unittest.main()
