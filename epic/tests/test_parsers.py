from __future__ import annotations

import json
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from epic_scraper.bq_store import (
    EPIC_GAMES_STAGING_SCHEMA,
    EPIC_MEDIA_SCHEMA,
    EPIC_OFFERS_STAGING_SCHEMA,
    EPIC_PRICING_SCHEMA,
    EPIC_RANKINGS_SCHEMA,
    EPIC_RATINGS_SCHEMA,
    EPIC_SANDBOXES_STAGING_SCHEMA,
    EPIC_TAGS_SCHEMA,
)
from epic_scraper.parsers import (
    extract_free_giveaways,
    extract_product_slug,
    parse_iso_ts,
    parse_offer,
    parse_sandbox_enrichment,
    parse_tag,
    strip_epic_markdown,
)


class TestParsers(unittest.TestCase):
    def setUp(self) -> None:
        self.now = datetime(2026, 12, 24, 18, 0, 0, tzinfo=timezone.utc)

    def test_parse_iso_ts_filters_epic_sentinel_dates(self) -> None:
        self.assertIsNone(parse_iso_ts("2099-12-29T05:00:00.000Z"))
        self.assertIsNone(parse_iso_ts("2060-12-08T16:00:00.000Z"))
        self.assertIsNotNone(parse_iso_ts("2099-12-29T05:00:00.000Z", allow_sentinel=True))
        dt = parse_iso_ts("2023-10-27T04:00:00.000Z")
        self.assertEqual(dt, datetime(2023, 10, 27, 4, 0, 0, tzinfo=timezone.utc))

    def test_strip_epic_markdown(self) -> None:
        raw = (
            "<!--textBlock-->\n<!--title-->\n# About This Game\n<!--text-->\n"
            "Explore [Bright Falls](https://example.com)!\n"
            "<!--image-->\n![gif](https://cdn1.epicgames.com/test.gif)\n\n\nNext line."
        )
        cleaned = strip_epic_markdown(raw)
        self.assertEqual(cleaned, "About This Game\n\nExplore Bright Falls!\n\nNext line.")

    def test_extract_product_slug_priority(self) -> None:
        raw = {
            "productSlug": None,
            "urlSlug": "145802a90bf84e338c077f2ee7a91e9e",
            "catalogNs": {
                "mappings": [
                    {"pageSlug": "palworld-soundtrack-4dadea", "pageType": "offer"},
                    {"pageSlug": "palworld-e691bb", "pageType": "productHome"},
                ]
            },
            "offerMappings": [
                {"pageSlug": "palworld-deluxe-123456", "pageType": "offer"},
            ],
        }
        pslug, uslug, url = extract_product_slug(raw)
        self.assertEqual(pslug, "palworld-e691bb")
        self.assertEqual(uslug, "palworld-deluxe-123456")
        self.assertEqual(url, "https://store.epicgames.com/en-US/p/palworld-e691bb")

    def test_extract_free_giveaways_active_and_upcoming(self) -> None:
        elements = [
            {
                "id": "offer-active",
                "namespace": "vault-ns",
                "catalogNs": {"mappings": [{"pageSlug": "sea-of-stars", "pageType": "productHome"}]},
                "promotions": {
                    "promotionalOffers": [
                        {
                            "promotionalOffers": [
                                {
                                    "startDate": "2026-12-24T16:00:00.000Z",
                                    "endDate": "2026-12-25T16:00:00.000Z",
                                    "discountSetting": {"discountType": "PERCENTAGE", "discountPercentage": 0},
                                }
                            ]
                        }
                    ],
                    "upcomingPromotionalOffers": [],
                },
            },
            {
                "id": "offer-upcoming",
                "namespace": "vault-ns",
                "promotions": {
                    "promotionalOffers": [],
                    "upcomingPromotionalOffers": [
                        {
                            "promotionalOffers": [
                                {
                                    "startDate": "2026-12-25T16:00:00.000Z",
                                    "endDate": "2026-12-26T16:00:00.000Z",
                                    "discountSetting": {"discountType": "PERCENTAGE", "discountPercentage": 0},
                                }
                            ]
                        }
                    ],
                },
            },
        ]
        by_id, by_slug = extract_free_giveaways(elements, self.now)
        self.assertTrue(by_id["offer-active"]["is_free_giveaway_active"])
        self.assertEqual(by_id["offer-active"]["free_giveaway_end_at"], "2026-12-25T16:00:00Z")
        self.assertIn("sea-of-stars", by_slug)
        self.assertFalse(by_id["offer-upcoming"]["is_free_giveaway_active"])
        self.assertEqual(by_id["offer-upcoming"]["upcoming_free_giveaway_start_at"], "2026-12-25T16:00:00Z")

    def test_parse_offer_full_fields_and_inverted_discount(self) -> None:
        raw_offer = {
            "id": "a7364ebfa54147f1b90f78a81c8093f7",
            "namespace": "c4763f236d08423eb47b4c3008779c84",
            "title": "Alan Wake 2",
            "description": "Saga Anderson investigates ritualistic murders.",
            "longDescription": "<!--textBlock-->\n# Solve a Mystery\nDark horror story.",
            "offerType": "BASE_GAME",
            "status": "ACTIVE",
            "creationDate": "2023-05-18T20:03:10.889Z",
            "lastModifiedDate": "2026-12-10T16:00:42.248Z",
            "releaseDate": "2023-10-27T04:00:00.000Z",
            "pcReleaseDate": "2023-10-27T04:00:00.000Z",
            "effectiveDate": "2023-10-27T04:00:00.000Z",
            "viewableDate": "2023-10-27T04:00:00.000Z",
            "expiryDate": None,
            "isCodeRedemptionOnly": False,
            "prePurchase": None,
            "refundType": "SELF_REFUNDABLE",
            "countriesBlacklist": ["RU", "BY"],
            "allowPurchaseForPartialOwned": True,
            "linkedOfferId": None,
            "allDependNsOfferIds": None,
            "productSlug": "alan-wake-2",
            "urlSlug": "alan-wake-2",
            "developerDisplayName": "Remedy Entertainment",
            "publisherDisplayName": "Epic Games Publishing",
            "seller": {"id": "o-seller", "name": "Epic Games Publishing"},
            "categories": [{"path": "games"}, {"path": "games/edition/base"}],
            "tags": [
                {"id": "1218", "name": "Horror", "groupName": "genre"},
                {"id": "1370", "name": "Single Player", "groupName": "feature"},
                {"id": "19847", "name": "Achievements", "groupName": "epicfeature"},
                {"id": "21894", "name": "Cloud Saves", "groupName": "epicfeature"},
                {"id": "9547", "name": "Windows", "groupName": "platform"},
                {"id": "21140", "name": "Amazing Storytelling", "groupName": "usersay"},
                {"id": "24570", "name": "Holiday Sale", "groupName": "event"},
            ],
            "customAttributes": [{"key": "isBlockchainUsed", "value": "false"}],
            "items": [{"id": "item-1", "namespace": "c4763f236d08423eb47b4c3008779c84"}],
            "catalogNs": {
                "mappings": [{"pageSlug": "alan-wake-2", "pageType": "productHome"}],
                "ageGatings": [
                    {
                        "ageControl": 18,
                        "descriptor": "Violence",
                        "gameRating": "PEGI 18",
                        "ratingSystem": "PEGI",
                        "title": "PEGI 18",
                    },
                    {
                        "ageControl": 17,
                        "descriptor": "Intense Violence,Blood and Gore,Strong Language",
                        "elements": "In-Game Purchases",
                        "gameRating": "Mature 17+",
                        "ratingSystem": "ESRB",
                        "title": "Mature 17+",
                    },
                ],
            },
            "keyImages": [
                {"type": "OfferImageTall", "url": "https://cdn1.epicgames.com/tall.jpg"},
                {"type": "OfferImageWide", "url": "https://cdn1.epicgames.com/wide.jpg"},
                {"type": "ProductLogo", "url": "https://cdn1.epicgames.com/logo.png"},
                {"type": "featuredMedia", "url": "https://cdn2.unrealengine.com/shot1.jpg"},
                {
                    "type": "heroCarouselVideo",
                    "url": "com.epicgames.video://7c687315-1bc1-409a-a9d4-8cef16cdeb06?cover=https%3A%2F%2Fcdn2.unrealengine.com%2Fcover.jpg",
                },
            ],
            "price": {
                "totalPrice": {
                    "discountPrice": 1499,
                    "originalPrice": 4999,
                    "voucherDiscount": 0,
                    "discount": 3500,
                    "currencyCode": "USD",
                },
                "lineOffers": [
                    {
                        "appliedRules": [
                            {
                                "id": "rule-1",
                                "endDate": "2027-01-07T16:00:00.000Z",
                                "discountSetting": {"discountType": "PERCENTAGE", "discountPercentage": 30},
                            }
                        ]
                    }
                ],
            },
            "promotions": None,
        }
        ranking = {
            "top_sellers_rank": 5,
            "most_played_rank": None,
            "is_featured_discount": True,
            "storefront_collections": ["module-content/list-top-sellers", "games-on-sale"],
        }

        slices = parse_offer(raw_offer, self.now, ranking=ranking)
        game = slices["game"]
        media = slices["media"]
        pricing = slices["pricing"]
        rk = slices["rankings"]

        # Game metadata
        self.assertTrue(game["is_base_game"])
        self.assertFalse(game["is_dlc"])
        self.assertFalse(game["is_coming_soon"])
        self.assertTrue(game["is_windows"])
        self.assertFalse(game["is_macos"])
        self.assertTrue(game["is_single_player"])
        self.assertTrue(game["has_achievements"])
        self.assertTrue(game["has_cloud_saves"])
        self.assertEqual(game["genres"], ["Horror"])
        self.assertEqual(game["usersay_tags"], ["Amazing Storytelling"])
        self.assertEqual(game["content_rating"], "ESRB_MATURE")
        self.assertEqual(game["minimum_user_age"], 17)
        self.assertEqual(game["content_descriptors"], ["Intense Violence", "Blood and Gore", "Strong Language"])
        self.assertEqual(game["interactive_elements"], ["In-Game Purchases"])
        self.assertEqual(game["long_description_text"], "Solve a Mystery\nDark horror story.")
        self.assertEqual(game["catalog_item_ids"], ["item-1"])

        # Media
        self.assertEqual(media["tall_image_url"], "https://cdn1.epicgames.com/tall.jpg")
        self.assertEqual(media["logo_url"], "https://cdn1.epicgames.com/logo.png")
        self.assertEqual(media["screenshot_urls"], ["https://cdn2.unrealengine.com/shot1.jpg"])
        self.assertEqual(media["video_ids"], ["7c687315-1bc1-409a-a9d4-8cef16cdeb06"])
        self.assertEqual(media["video_cover_urls"], ["https://cdn2.unrealengine.com/cover.jpg"])

        # Pricing: 70% off (NOT Epic's inverted 30), endDate recovered from appliedRules
        self.assertEqual(pricing["original_price_cents"], 4999)
        self.assertEqual(pricing["final_price_cents"], 1499)
        self.assertEqual(pricing["discount_pct"], 70)
        self.assertTrue(pricing["is_discounted"])
        self.assertFalse(pricing["is_free"])
        self.assertEqual(pricing["promo_end_at"], "2027-01-07T16:00:00Z")

        # Rankings
        self.assertEqual(rk["top_sellers_rank"], 5)
        self.assertTrue(rk["is_featured_discount"])
        self.assertEqual(rk["storefront_collections"], ["games-on-sale", "module-content/list-top-sellers"])

    def test_parse_offer_sentinel_date_marks_coming_soon(self) -> None:
        raw = {
            "id": "tba-1",
            "namespace": "ns-tba",
            "title": "Future Game",
            "releaseDate": "2099-12-29T05:00:00.000Z",
            "effectiveDate": "2099-12-29T05:00:00.000Z",
            "offerType": "BASE_GAME",
        }
        slices = parse_offer(raw, self.now)
        self.assertIsNone(slices["game"]["release_date"])
        self.assertIsNone(slices["game"]["effective_date"])
        self.assertTrue(slices["game"]["is_coming_soon"])

    def test_parse_sandbox_enrichment_and_empty_requirements_cleanup(self) -> None:
        bundle = {
            "namespace": "c4763f236d08423eb47b4c3008779c84",
            "ratings_polls": {
                "averageRating": 4.8,
                "pollResult": [
                    {"id": 26, "pollDefinitionId": 13, "total": 8129, "localizations": {"text": "Extremely Fun"}},
                    {"id": 75, "pollDefinitionId": 6, "total": 8925, "localizations": {"text": "Yes"}},
                ],
            },
            "achievements": {
                "productId": "bb39232a9dab49969c3eb7fe994b2843",
                "sandboxId": "c4763f236d08423eb47b4c3008779c84",
                "totalAchievements": 88,
                "totalProductXP": 1360,
                "achievementSets": [
                    {"achievementSetId": "base", "isBase": True, "totalAchievements": 66, "totalXP": 1000},
                    {"achievementSetId": "dlc", "isBase": False, "totalAchievements": 22, "totalXP": 360},
                ],
            },
            "sandbox_product": {
                "configuration": [
                    {
                        "__typename": "StoreConfiguration",
                        "configs": {
                            "criticReviews": {"openCritic": True},
                            "supportedAudio": ["English", "French"],
                            "supportedText": ["English", "Japanese", "Polish"],
                            "socialLinks": [
                                {"platform": "homepage", "url": "https://alanwake.com/"},
                                {"platform": "twitter", "url": "https://twitter.com/alanwake"},
                            ],
                            "technicalRequirements": {
                                "windows": [
                                    {"title": "Windows Memory", "minimum": "16 GB", "recommended": "16 GB"},
                                    {"title": "OS version", "minimum": "", "recommended": ""},
                                ],
                                "macos": None,
                            },
                        },
                    },
                    {"__typename": "HomeConfiguration"},
                ]
            },
        }
        res = parse_sandbox_enrichment("c4763f236d08423eb47b4c3008779c84", bundle, self.now)
        sb = res["sandbox"]
        rt = res["ratings"]

        self.assertTrue(sb["fetch_success"])
        self.assertEqual(sb["eos_product_id"], "bb39232a9dab49969c3eb7fe994b2843")
        self.assertEqual(sb["supported_languages_count"], 4)
        self.assertTrue(sb["has_open_critic"])
        self.assertEqual(sb["homepage_url"], "https://alanwake.com/")
        self.assertEqual(sb["total_achievements"], 88)
        self.assertEqual(sb["base_achievements"], 66)
        self.assertEqual(sb["dlc_achievements"], 22)
        self.assertEqual(sb["dlc_xp"], 360)
        win_reqs = json.loads(sb["windows_requirements_json"])
        self.assertEqual(len(win_reqs), 1)
        self.assertEqual(win_reqs[0]["title"], "Windows Memory")
        self.assertIsNone(sb["macos_requirements_json"])

        self.assertEqual(rt["average_rating"], 4.8)
        self.assertEqual(rt["poll_max_votes"], 8925)
        self.assertEqual(rt["poll_total_votes"], 17054)
        self.assertEqual(rt["poll_count"], 2)
        self.assertEqual(rt["top_poll_tags"], ["6:Yes", "13:Extremely Fun"])

    def test_parse_tag(self) -> None:
        row = parse_tag({"id": "1218", "name": "Horror", "groupName": "genre", "status": "ACTIVE"}, self.now)
        self.assertEqual(row["tag_id"], "1218")
        self.assertEqual(row["group_name"], "genre")
        self.assertEqual(set(row.keys()), {f.name for f in EPIC_TAGS_SCHEMA})

    def test_parser_outputs_match_bigquery_staging_schemas_exactly(self) -> None:
        offer_slices = parse_offer(
            {"id": "o1", "namespace": "ns1", "title": "Test Game", "offerType": "BASE_GAME"},
            self.now,
        )
        self.assertEqual(
            set(offer_slices["offer"].keys()) | {"source"},
            {f.name for f in EPIC_OFFERS_STAGING_SCHEMA},
        )
        self.assertEqual(set(offer_slices["game"].keys()), {f.name for f in EPIC_GAMES_STAGING_SCHEMA})
        self.assertEqual(set(offer_slices["media"].keys()), {f.name for f in EPIC_MEDIA_SCHEMA})
        self.assertEqual(set(offer_slices["pricing"].keys()), {f.name for f in EPIC_PRICING_SCHEMA})
        self.assertEqual(set(offer_slices["rankings"].keys()), {f.name for f in EPIC_RANKINGS_SCHEMA})

        sb_slices = parse_sandbox_enrichment(
            "ns1",
            {"namespace": "ns1", "ratings_polls": None, "achievements": None, "sandbox_product": None},
            self.now,
        )
        self.assertEqual(set(sb_slices["sandbox"].keys()), {f.name for f in EPIC_SANDBOXES_STAGING_SCHEMA})
        self.assertEqual(set(sb_slices["ratings"].keys()), {f.name for f in EPIC_RATINGS_SCHEMA})


if __name__ == "__main__":
    unittest.main()
