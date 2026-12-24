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
    campaign_id: str | None = None,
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
    if campaign_id is not None:
        meta["campaignId"] = campaign_id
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
                "entitlements": [{"featureType": "DISC_REQUIRED"}],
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
                "lowestRecentPrice": {"numberOfDays": 30, "price": 5999},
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
                _osl(
                    "OFFER-PROD-20725_75",
                    retail_pct=75,
                    promo_id=20725,
                    campaign_id="PROMO-PROD-00020725",
                ),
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
        self.assertEqual(parsed["promo_campaign_id"], "PROMO-PROD-00020725")
        self.assertEqual(
            parsed["subscription_brands"],
            ["PS_PLUS_DOWNLOAD", "PS_PLUS_STREAM", "UBISOFT_PLUS"],
        )
        self.assertEqual(parsed["download_size_bytes"], 119448403968)
        self.assertEqual(parsed["spoken_languages_count"], 2)
        self.assertEqual(parsed["screen_languages_count"], 3)

    def test_stacked_plus_discount_matches_sony_rounding(self) -> None:
        skus = [
            {
                "id": "EB1737-PPSA37088_00-0361230927179686-U001",
                "displayPrice": "$14.49",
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
        skus = [
            {
                "id": "UB1249-PPSA39919_00-0391440346325945-U002",
                "displayPrice": "$16.99",
                "price": 1699,
                "type": "STANDARD",
                "storeFronts": ["PS5", "WEB_STORE"],
                "entitlements": [],
            }
        ]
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
                    "skuId": "UB1249-PPSA39919_00-0391440346325945-U002",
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

    def test_expired_offer_ignored(self) -> None:
        skus = [{"id": "SKU1", "price": 1999, "type": "STANDARD", "storeFronts": ["WEB_STORE"], "entitlements": []}]
        offers = {
            "osls": [_osl("OLD", retail_pct=50, start="2026-01-01T00:00:00Z", end="2026-02-01T00:00:00Z")],
            "skuRelevancy": [
                {"skuId": "SKU1", "offerAvailability": [{"offerId": "OLD", "startDate": "2026-01-01T00:00:00Z", "endDate": "2026-02-01T00:00:00Z"}]}
            ],
        }
        parsed = parse_sku_and_offers(skus, offers, NOW)
        self.assertEqual(parsed["discount_pct"], 0)
        self.assertEqual(parsed["final_price_cents"], 1999)
        self.assertIsNone(parsed["promo_id"])

    def test_parse_concept_error_record(self) -> None:
        raw = {"id": 999999999, "country": "US", "language": "en", "revisionIds": {}, "errorCode": 3166081}
        row = parse_concept(raw, NOW)
        self.assertEqual(row["concept_id"], 999999999)
        self.assertFalse(row["fetch_success"])
        self.assertEqual(row["error_code"], 3166081)
        self.assertEqual(row["title_ids"], [])
        self.assertTrue(len(row["content_hash"]) == 64)

    def test_parse_concept_and_hash_determinism(self) -> None:
        raw = {
            "id": 233961,
            "name": "FAR CRY 6",
            "nameEn": "FAR CRY 6",
            "publisherName": "Ubisoft",
            "type": "GAME",
            "country": "US",
            "language": "en",
            "titleIds": ["PPSA01876_00", "CUSA15717_00"],
            "releaseDate": {"date": "2021-10-07T04:00:00Z", "localizedDate": "10/07/2021"},
            "descriptions": [{"type": "LONG", "desc": "Long desc"}],
            "categorizedProducts": [
                {"topCategory": "GAME", "ids": ["P1", "P2"]},
                {"topCategory": "ADD_ON", "ids": ["A1"]},
            ],
            "starRating": {
                "total": "100",
                "score": "4.50",
                "count": [{"score": 5, "count": 75}, {"score": 1, "count": 25}],
            },
            "defaultProduct": {
                "id": "P1",
                "titleId": "PPSA01876_00",
                "descriptions": [{"type": "SHORT", "desc": "Short tagline"}],
                "targetPlatforms": ["PS4", "PS5"],
                "skus": [{"id": "S1", "price": 5999, "displayPrice": "$59.99", "type": "STANDARD", "storeFronts": ["WEB_STORE"], "entitlements": []}],
                "offers": {"osls": [], "skuRelevancy": []},
                "firstPrice": {"price": 5999, "startDate": "2021-09-13T00:00:00Z"},
            },
        }
        row1 = parse_concept(raw, NOW)
        row2 = parse_concept(raw, datetime(2026, 12, 24, 0, 0, 0, tzinfo=timezone.utc))
        self.assertTrue(row1["fetch_success"])
        self.assertEqual(row1["short_description"], "Short tagline")
        self.assertEqual(row1["game_product_count"], 2)
        self.assertEqual(row1["addon_product_count"], 1)
        self.assertEqual(row1["title_ids"], ["CUSA15717_00", "PPSA01876_00"])
        self.assertEqual(row1["star_5_count"], 75)
        self.assertEqual(row1["star_rating_total"], 100)
        self.assertEqual(row1["content_hash"], row2["content_hash"])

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
                    "displayPrice": "$149.99",
                    "price": 14999,
                    "type": "STANDARD",
                    "storeFronts": ["PS5", "PS4", "WEB_STORE"],
                    "entitlements": [
                        {"id": "E1", "featureType": "FULL_GAME", "conceptId": 231486},
                        {"id": "E2", "featureType": "FULL_GAME", "conceptId": 201624},
                        {"id": "E3", "featureType": "FULL_GAME", "conceptId": 221692},
                        {"id": "E4", "featureType": "FULL_GAME", "conceptId": 233961},
                        {"id": "E5", "featureType": "NOT_APPLICABLE"},
                    ],
                }
            ],
            "offers": {"osls": [], "skuRelevancy": []},
        }
        row = parse_product(raw, concept_id=233961, now=NOW)
        self.assertEqual(row["entitlement_full_game_concept_ids"], [201624, 221692, 231486, 233961])
        self.assertEqual(row["original_price_cents"], 14999)
        self.assertEqual(row["final_price_cents"], 14999)


if __name__ == "__main__":
    unittest.main()
