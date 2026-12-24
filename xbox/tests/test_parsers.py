from __future__ import annotations

import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from xbox_scraper.parsers import (
    parse_missing_product,
    parse_pricing_and_subscriptions,
    parse_product,
)

NOW = datetime(2026, 12, 23, 18, 0, 0, tzinfo=timezone.utc)


def _avail(
    avail_id: str,
    *,
    actions: list[str] | None = None,
    msrp: float = 59.99,
    list_price: float = 59.99,
    currency: str = "USD",
    start: str = "2026-12-01T00:00:00Z",
    end: str = "9998-12-30T00:00:00Z",
    platforms: list[str] | None = None,
    remediation_required: bool | None = None,
    remediation_ids: list[str] | None = None,
) -> dict:
    return {
        "AvailabilityId": avail_id,
        "Actions": actions or ["Details", "Fulfill", "Purchase", "Browse"],
        "Conditions": {
            "StartDate": start,
            "EndDate": end,
            "ClientConditions": {
                "AllowedPlatforms": [
                    {"PlatformName": p} for p in (platforms or ["Windows.Xbox", "Windows.Desktop"])
                ]
            },
        },
        "OrderManagementData": {
            "Price": {
                "MSRP": msrp,
                "ListPrice": list_price,
                "CurrencyCode": currency,
            }
        },
        "RemediationRequired": remediation_required,
        "Remediations": [
            {"BigId": bid, "Type": "Upsell"} for bid in (remediation_ids or [])
        ],
    }


class TestParsers(unittest.TestCase):
    def test_discounted_gamepass_game_ignores_trial_and_extracts_subs(self) -> None:
        dsas = [
            {
                "Sku": {
                    "SkuId": "0011",
                    "SkuType": "trial",
                    "Properties": {"IsTrial": True, "IsPreOrder": False, "IsBundle": False},
                },
                "Availabilities": [
                    _avail("AV-TRIAL", msrp=0.0, list_price=0.0),
                ],
            },
            {
                "Sku": {
                    "SkuId": "0010",
                    "SkuType": "full",
                    "Properties": {
                        "IsTrial": False,
                        "IsPreOrder": False,
                        "IsBundle": False,
                        "Packages": [
                            {
                                "MaxDownloadSizeInBytes": 5865734144,
                                "Languages": ["en-us", "fr-fr"],
                                "PlatformDependencies": [{"PlatformName": "Windows.Xbox"}],
                            },
                            {
                                "MaxDownloadSizeInBytes": 5434789888,
                                "Languages": ["en-us", "es-es"],
                                "PlatformDependencies": [{"PlatformName": "Windows.Desktop"}],
                            },
                        ],
                    },
                },
                "Availabilities": [
                    _avail(
                        "AV-SALE",
                        msrp=34.99,
                        list_price=27.99,
                        start="2026-12-16T20:00:00Z",
                        end="2027-01-07T09:59:59Z",
                    ),
                    _avail(
                        "AV-GP-CONSOLE",
                        msrp=0.0,
                        list_price=0.0,
                        start="2026-12-16T20:00:00Z",
                        end="2027-01-07T09:59:59Z",
                        remediation_required=True,
                        remediation_ids=["CFQ7TTC0K6L8"],
                    ),
                    _avail(
                        "AV-GP-PC",
                        msrp=0.0,
                        list_price=0.0,
                        start="2026-12-16T20:00:00Z",
                        end="2027-01-07T09:59:59Z",
                        remediation_required=True,
                        remediation_ids=["CFQ7TTC0KGQ8"],
                    ),
                    _avail(
                        "AV-GP-PREM",
                        msrp=0.0,
                        list_price=0.0,
                        start="2026-12-16T20:00:00Z",
                        end="2027-01-07T09:59:59Z",
                        remediation_required=True,
                        remediation_ids=["CFQ7TTC0P85B"],
                    ),
                    # Expired sale should be ignored
                    _avail(
                        "AV-OLD",
                        msrp=34.99,
                        list_price=10.00,
                        start="2026-01-01T00:00:00Z",
                        end="2026-01-10T00:00:00Z",
                    ),
                ],
            },
        ]

        parsed = parse_pricing_and_subscriptions(
            dsas,
            preferred_sku_id="0010",
            now=NOW,
            sigl_brands={"GAME_PASS_CONSOLE", "GAME_PASS_ALL"},
        )
        self.assertEqual(parsed["primary_sku_id"], "0010")
        self.assertEqual(parsed["primary_availability_id"], "AV-SALE")
        self.assertFalse(parsed["is_free"])
        self.assertEqual(parsed["original_price_cents"], 3499)
        self.assertEqual(parsed["final_price_cents"], 2799)
        self.assertEqual(parsed["discount_pct"], 20)
        self.assertEqual(parsed["promo_start_at"], "2026-12-16T20:00:00Z")
        self.assertEqual(parsed["promo_end_at"], "2027-01-07T09:59:59Z")
        self.assertTrue(parsed["in_game_pass"])
        self.assertFalse(parsed["in_ea_play"])
        self.assertEqual(
            parsed["subscription_brands"],
            ["GAME_PASS_ALL", "GAME_PASS_CONSOLE", "GAME_PASS_PC", "GAME_PASS_PREMIUM"],
        )
        self.assertEqual(
            parsed["subscription_pass_ids"],
            ["CFQ7TTC0K6L8", "CFQ7TTC0KGQ8", "CFQ7TTC0P85B"],
        )
        self.assertEqual(parsed["download_size_bytes"], 5865734144)
        self.assertEqual(parsed["supported_languages_count"], 3)

    def test_member_only_discount_without_public_sale(self) -> None:
        dsas = [
            {
                "Sku": {"SkuId": "0010", "SkuType": "full", "Properties": {}},
                "Availabilities": [
                    _avail("AV-REG", msrp=59.99, list_price=59.99),
                    _avail(
                        "AV-EA-DISC",
                        msrp=59.99,
                        list_price=53.99,
                        remediation_required=True,
                        remediation_ids=["CFQ7TTC0K5DH"],
                    ),
                ],
            }
        ]
        parsed = parse_pricing_and_subscriptions(dsas, "0010", NOW)
        self.assertEqual(parsed["original_price_cents"], 5999)
        self.assertEqual(parsed["final_price_cents"], 5999)
        self.assertEqual(parsed["discount_pct"], 0)
        self.assertIsNone(parsed["promo_end_at"])
        self.assertEqual(parsed["member_final_price_cents"], 5399)
        self.assertEqual(parsed["member_discount_pct"], 10)
        self.assertEqual(parsed["member_discount_brands"], ["EA_PLAY"])

    def test_free_to_play_game_pricing(self) -> None:
        dsas = [
            {
                "Sku": {"SkuId": "0001", "SkuType": "full", "Properties": {}},
                "Availabilities": [
                    _avail("AV-F2P", msrp=0.0, list_price=0.0),
                    _avail(
                        "AV-ULT",
                        msrp=0.0,
                        list_price=0.0,
                        remediation_required=True,
                        remediation_ids=["CFQ7TTC0KHS0"],
                    ),
                ],
            }
        ]
        parsed = parse_pricing_and_subscriptions(dsas, "0001", NOW)
        self.assertTrue(parsed["is_free"])
        self.assertEqual(parsed["original_price_cents"], 0)
        self.assertEqual(parsed["final_price_cents"], 0)
        self.assertEqual(parsed["discount_pct"], 0)
        self.assertEqual(parsed["subscription_brands"], ["GAME_PASS_ULTIMATE"])
        self.assertTrue(parsed["in_game_pass"])

    def test_parse_product_full_slices_media_ratings_ids_and_determinism(self) -> None:
        raw = {
            "ProductId": "9p3j32ctxlrz",
            "ProductType": "Game",
            "ProductKind": "Game",
            "ProductFamily": "Games",
            "PreferredSkuId": "0010",
            "IsMicrosoftProduct": False,
            "LastModifiedDate": "2026-12-20T12:00:00Z",
            "AlternateIds": [
                {"IdType": "XboxTitleId", "Value": "1828326430"},
                {"IdType": "LegacyXboxProductId", "Value": "legacy-guid-1"},
            ],
            "Properties": {
                "Category": "Action & adventure",
                "Categories": ["Action & adventure", "Role playing"],
                "Subcategory": "Action RPG",
                "ProductGroupId": "grp-elden",
                "ProductGroupName": "ELDEN RING",
                "PackageFamilyName": "BandaiNamco.EldenRing",
                "XboxConsoleGenCompatible": ["ConsoleGen8", "ConsoleGen9"],
                "XboxConsoleGenOptimized": ["ConsoleGen9"],
                "XboxLiveGoldRequired": True,
                "HasAddOns": True,
                "IsDemo": False,
                "RevisionId": "rev-1",
                "Attributes": [
                    {"Name": "SinglePlayer", "Minimum": None, "Maximum": None},
                    {"Name": "XblOnlineMultiPlayer", "Minimum": 2, "Maximum": 6},
                    {"Name": "XblOnlineCoop", "Minimum": 2, "Maximum": 4},
                    {"Name": "ConsoleGen9Optimized", "Minimum": None, "Maximum": None},
                    {"Name": "ConsoleCrossGen", "Minimum": None, "Maximum": None},
                    {"Name": "Capability4k", "Minimum": None, "Maximum": None},
                    {"Name": "CapabilityHDR", "Minimum": None, "Maximum": None},
                    {"Name": "60fps", "Minimum": None, "Maximum": None},
                    {"Name": "RayTracing", "Minimum": None, "Maximum": None},
                    {"Name": "XblAchievements", "Minimum": None, "Maximum": None},
                    {"Name": "XblCloudSaves", "Minimum": None, "Maximum": None},
                ],
            },
            "LocalizedProperties": [
                {
                    "ProductTitle": "ELDEN RING",
                    "ShortTitle": "ELDEN RING",
                    "DeveloperName": "FromSoftware, Inc.",
                    "PublisherName": "Bandai Namco Entertainment",
                    "ShortDescription": "Rise, Tarnished.",
                    "ProductDescription": "Full RPG description.",
                    "Franchises": ["ELDEN RING"],
                    "Images": [
                        {
                            "ImagePurpose": "BoxArt",
                            "Uri": "//store-images.s-microsoft.com/box-small.jpg",
                            "Width": 540,
                            "Height": 540,
                        },
                        {
                            "ImagePurpose": "BoxArt",
                            "Uri": "//store-images.s-microsoft.com/box-large.jpg",
                            "Width": 2160,
                            "Height": 2160,
                        },
                        {
                            "ImagePurpose": "Poster",
                            "Uri": "//store-images.s-microsoft.com/poster.jpg",
                            "Width": 1440,
                            "Height": 2160,
                        },
                        {
                            "ImagePurpose": "Screenshot",
                            "Uri": "//store-images.s-microsoft.com/ss1.jpg",
                            "Width": 1920,
                            "Height": 1080,
                        },
                        {
                            "ImagePurpose": "Screenshot",
                            "Uri": "//store-images.s-microsoft.com/ss2.jpg",
                            "Width": 1920,
                            "Height": 1080,
                        },
                    ],
                    "CMSVideos": [
                        {
                            "HLS": "https://cdn.example/trailer.m3u8",
                            "DASH": "https://cdn.example/trailer.mpd",
                        }
                    ],
                    "Videos": [],
                }
            ],
            "MarketProperties": [
                {
                    "OriginalReleaseDate": "2022-02-25T00:00:00.0000000Z",
                    "MinimumUserAge": 17,
                    "ContentRatings": [
                        {
                            "RatingSystem": "ESRB",
                            "RatingId": "ESRB:M",
                            "RatingDescriptors": ["ESRB:BloGor", "ESRB:Vio"],
                            "InteractiveElements": ["ESRB:UseInt"],
                        }
                    ],
                    "RelatedProducts": [
                        {"RelatedProductId": "9P1BUNDLE001", "RelationshipType": "Bundle"},
                        {"RelatedProductId": "9P1ADDON0001", "RelationshipType": "AddOn"},
                        {"RelatedProductId": "9P1PARENT001", "RelationshipType": "Parent"},
                    ],
                    "UsageData": [
                        {"AggregateTimeSpan": "7Days", "AverageRating": 4.8, "RatingCount": 12},
                        {"AggregateTimeSpan": "30Days", "AverageRating": 4.6, "RatingCount": 84},
                        {"AggregateTimeSpan": "AllTime", "AverageRating": 4.4, "RatingCount": 28498},
                    ],
                }
            ],
            "DisplaySkuAvailabilities": [
                {
                    "Sku": {
                        "SkuId": "0010",
                        "SkuType": "full",
                        "Properties": {
                            "IsBundle": True,
                            "BundledSkus": [{"BigId": "9NBASEGAME01"}],
                        },
                    },
                    "Availabilities": [
                        _avail(
                            "AV-ER",
                            msrp=59.99,
                            list_price=38.99,
                            platforms=["Windows.Xbox"],
                            start="2026-12-16T20:00:00Z",
                            end="2027-01-07T09:59:59Z",
                        )
                    ],
                }
            ],
        }

        slices = parse_product(raw, NOW)
        g, m, p, s, r = (
            slices["game"],
            slices["media"],
            slices["pricing"],
            slices["subscriptions"],
            slices["ratings"],
        )

        self.assertEqual(g["product_id"], "9P3J32CTXLRZ")
        self.assertTrue(g["fetch_success"])
        self.assertEqual(g["developer_name"], "FromSoftware, Inc.")
        self.assertEqual(g["content_rating"], "ESRB_MATURE")
        self.assertEqual(g["xbox_title_ids"], ["1828326430"])
        self.assertEqual(g["default_xbox_title_id"], "1828326430")
        self.assertTrue(g["xbox_one"])
        self.assertTrue(g["xbox_series_xs"])
        self.assertFalse(g["pc"])
        self.assertTrue(g["series_xs_optimized"])
        self.assertTrue(g["smart_delivery"])
        self.assertTrue(g["supports_4k"])
        self.assertTrue(g["supports_hdr"])
        self.assertTrue(g["supports_60fps"])
        self.assertTrue(g["supports_ray_tracing"])
        self.assertTrue(g["single_player"])
        self.assertTrue(g["online_multiplayer"])
        self.assertTrue(g["online_coop"])
        self.assertEqual(g["max_offline_players"], 1)
        self.assertEqual(g["max_online_players"], 6)
        self.assertTrue(g["is_bundle"])
        self.assertEqual(g["bundled_product_ids"], ["9NBASEGAME01"])
        self.assertEqual(g["bundle_product_ids"], ["9P1BUNDLE001"])
        self.assertEqual(g["addon_product_ids"], ["9P1ADDON0001"])
        self.assertEqual(g["parent_product_ids"], ["9P1PARENT001"])

        # Media picks largest BoxArt and normalizes protocol-relative URLs
        self.assertEqual(m["box_art_url"], "https://store-images.s-microsoft.com/box-large.jpg")
        self.assertEqual(m["poster_url"], "https://store-images.s-microsoft.com/poster.jpg")
        self.assertEqual(
            m["screenshot_urls"],
            [
                "https://store-images.s-microsoft.com/ss1.jpg",
                "https://store-images.s-microsoft.com/ss2.jpg",
            ],
        )
        self.assertEqual(m["trailer_hls_urls"], ["https://cdn.example/trailer.m3u8"])
        self.assertEqual(m["trailer_dash_urls"], ["https://cdn.example/trailer.mpd"])

        # Pricing
        self.assertEqual(p["original_price_cents"], 5999)
        self.assertEqual(p["final_price_cents"], 3899)
        self.assertEqual(p["discount_pct"], 35)

        # Ratings across all three spans
        self.assertEqual(r["star_rating_score"], 4.4)
        self.assertEqual(r["star_rating_total"], 28498)
        self.assertEqual(r["rating_30d_score"], 4.6)
        self.assertEqual(r["rating_30d_total"], 84)
        self.assertEqual(r["rating_7d_score"], 4.8)
        self.assertEqual(r["rating_7d_total"], 12)

        # Deterministic hashes across timestamps
        slices_later = parse_product(raw, datetime(2026, 12, 24, 0, 0, 0, tzinfo=timezone.utc))
        self.assertEqual(p["pricing_hash"], slices_later["pricing"]["pricing_hash"])
        self.assertEqual(s["subscriptions_hash"], slices_later["subscriptions"]["subscriptions_hash"])
        self.assertEqual(r["ratings_hash"], slices_later["ratings"]["ratings_hash"])

    def test_sentinel_release_date_and_zero_ratings(self) -> None:
        raw = {
            "ProductId": "9N74KFV7253H",
            "LocalizedProperties": [{"ProductTitle": "MySims"}],
            "MarketProperties": [
                {
                    "OriginalReleaseDate": "9998-12-30T00:00:00.0000000Z",
                    "UsageData": [
                        {"AggregateTimeSpan": "AllTime", "AverageRating": 0.0, "RatingCount": 0}
                    ],
                }
            ],
            "Properties": {},
            "DisplaySkuAvailabilities": [],
        }
        slices = parse_product(raw, NOW)
        self.assertIsNone(slices["game"]["release_date"])
        self.assertTrue(slices["game"]["is_coming_soon"])
        self.assertIsNone(slices["ratings"]["star_rating_score"])
        self.assertEqual(slices["ratings"]["star_rating_total"], 0)

    def test_parse_missing_product(self) -> None:
        slices = parse_missing_product("9zzzzzzzzzzz", NOW)
        self.assertEqual(slices["game"]["product_id"], "9ZZZZZZZZZZZ")
        self.assertFalse(slices["game"]["fetch_success"])
        self.assertEqual(len(slices["pricing"]["pricing_hash"]), 64)
        self.assertEqual(len(slices["subscriptions"]["subscriptions_hash"]), 64)
        self.assertEqual(len(slices["ratings"]["ratings_hash"]), 64)


if __name__ == "__main__":
    unittest.main()
