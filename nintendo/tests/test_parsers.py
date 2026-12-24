from __future__ import annotations

import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from nintendo_scraper.parsers import (
    find_product_node_in_next_data,
    normalize_esrb_rating,
    parse_algolia_hit,
    parse_detail_product,
    parse_missing_detail,
    resolve_image_url,
    resolve_video_urls,
)

NOW = datetime(2026, 12, 23, 18, 0, 0, tzinfo=timezone.utc)


class TestNintendoParsers(unittest.TestCase):
    def test_parse_algolia_hit_discounted_switch_game_and_hash_determinism(self) -> None:
        hit = {
            "objectID": "7100000964",
            "sku": "7100000964",
            "nsuid": "70010000000964",
            "urlKey": "minecraft-switch",
            "url": "/us/store/products/minecraft-switch/",
            "title": "Minecraft",
            "platform": "Nintendo Switch",
            "platformCode": "NINTENDO_SWITCH",
            "corePlatforms": ["Nintendo Switch"],
            "releaseDate": "2018-06-20T00:00:00.000Z",
            "releaseDateDisplay": None,
            "availability": ["Available now"],
            "editions": ["Digital", "Games with DLC"],
            "hasDlc": True,
            "isOnlyDlc": False,
            "isUpgrade": False,
            "dlcType": None,
            "demoNsuid": None,
            "softwareDeveloper": "Mojang",
            "softwarePublisher": "Mojang",
            "description": "Build, explore, and survive in Minecraft.",
            "franchises": ["Minecraft"],
            "gameGenreLabels": ["Action", "Adventure"],
            "gameFeatureLabels": ["Choose your difficulty"],
            "waysToPlayLabels": ["Online co-op", "Cross-platform play"],
            "gameAccessibilityTagLabels": ["Stereo Sound"],
            "playModes": ["TV mode", "Tabletop mode", "Handheld mode", "3001", "3002"],
            "playerCount": "4+",
            "nsoFeatures": ["Save Data Cloud", "Online Play"],
            "nsoFeaturesFilter": ["Save Data Cloud", "Online Play"],
            "contentRatingCode": "E10",
            "contentRating": {"code": "e10", "label": "Everyone 10+", "system": "ESRB"},
            "contentDescriptors": [
                {"label": "Fantasy Violence", "type": "CONTENT_DESCRIPTOR"},
                {"label": "In-Game Purchases", "type": "INTERACTIVE_ELEMENT"},
            ],
            "stockStatus": "IN_STOCK",
            "isSalableQty": True,
            "exclusive": False,
            "featuredProduct": True,
            "topLevelCategory": "Games",
            "topLevelFilters": ["Deals", "Games with DLC"],
            "_collections": ["Best sellers"],
            "popularityRank": 7,
            "trendingRank": 4,
            "notBadScore": 0.1103,
            "priceRange": "$20 - $39.99",
            "price": {
                "finalPrice": 22.49,
                "regPrice": 29.99,
                "discounted": True,
                "salePrice": 22.49,
                "amountOff": 7.5,
                "percentOff": 25.01,
            },
            "eshopDetails": {
                "productType": "TITLE",
                "isPreorderable": False,
                "isPurchasable": True,
                "regularPrice": 29.99,
                "discountPrice": 22.49,
                "discountPriceStart": "2026-12-21T17:00:00Z",
                "discountPriceEnd": "2027-01-04T07:59:59Z",
                "currency": "USD",
            },
            "productImage": "store/software/switch/70010000000964/hero123",
            "productImageSquare": "https://assets.nintendo.com/image/fetch/q_auto/f_auto/square.jpg",
            "productGallery": [
                {"publicId": "/store/software/switch/70010000000964/Video/vid1", "resourceType": "video"},
                {"publicId": "store/software/switch/70010000000964/ss1", "resourceType": "image"},
                {"publicId": "store/software/switch/70010000000964/ss2", "resourceType": "image"},
            ],
            "_highlightResult": {"title": {"value": "<em>Minecraft</em>"}},
        }

        parsed = parse_algolia_hit(hit, NOW)
        prod, game, media, pricing, rankings = (
            parsed["product"],
            parsed["game"],
            parsed["media"],
            parsed["pricing"],
            parsed["rankings"],
        )

        self.assertEqual(prod["sku"], "7100000964")
        self.assertEqual(prod["nsuid"], "70010000000964")
        self.assertEqual(prod["url_key"], "minecraft-switch")

        self.assertTrue(game["is_switch"])
        self.assertFalse(game["is_switch2"])
        self.assertTrue(game["is_digital"])
        self.assertFalse(game["is_physical"])
        self.assertFalse(game["is_dlc"])
        self.assertTrue(game["has_dlc"])
        self.assertFalse(game["is_coming_soon"])
        self.assertEqual(game["store_url"], "https://www.nintendo.com/us/store/products/minecraft-switch/")
        self.assertEqual(game["play_modes"], ["TV mode", "Tabletop mode", "Handheld mode"])
        self.assertEqual(game["content_rating"], "ESRB_EVERYONE_10")
        self.assertEqual(game["content_descriptors"], ["Fantasy Violence"])
        self.assertEqual(game["interactive_elements"], ["In-Game Purchases"])
        self.assertTrue(game["nso_save_data_cloud"])
        self.assertTrue(game["nso_online_play"])
        self.assertFalse(game["nso_voucher_eligible"])
        self.assertNotIn("_highlightResult", game["algolia_raw_json"])

        self.assertEqual(
            media["hero_image_url"],
            "https://assets.nintendo.com/image/upload/f_auto/q_auto/store/software/switch/70010000000964/hero123",
        )
        self.assertEqual(
            media["square_image_url"],
            "https://assets.nintendo.com/image/fetch/q_auto/f_auto/square.jpg",
        )
        self.assertEqual(
            media["screenshot_urls"],
            [
                "https://assets.nintendo.com/image/upload/f_auto/q_auto/store/software/switch/70010000000964/ss1",
                "https://assets.nintendo.com/image/upload/f_auto/q_auto/store/software/switch/70010000000964/ss2",
            ],
        )
        self.assertEqual(
            media["trailer_mp4_urls"],
            ["https://assets.nintendo.com/video/upload/store/software/switch/70010000000964/Video/vid1.mp4"],
        )
        self.assertEqual(
            media["trailer_hls_urls"],
            ["https://assets.nintendo.com/video/upload/sp_full_hd/store/software/switch/70010000000964/Video/vid1.m3u8"],
        )

        self.assertEqual(pricing["currency_code"], "USD")
        self.assertFalse(pricing["is_free"])
        self.assertTrue(pricing["is_discounted"])
        self.assertEqual(pricing["original_price_cents"], 2999)
        self.assertEqual(pricing["final_price_cents"], 2249)
        self.assertEqual(pricing["sale_price_cents"], 2249)
        self.assertEqual(pricing["amount_off_cents"], 750)
        self.assertEqual(pricing["discount_pct"], 25)
        self.assertEqual(pricing["promo_start_at"], "2026-12-21T17:00:00Z")
        self.assertEqual(pricing["promo_end_at"], "2027-01-04T07:59:59Z")

        self.assertEqual(rankings["popularity_rank"], 7)
        self.assertEqual(rankings["trending_rank"], 4)
        self.assertEqual(rankings["not_bad_score"], 0.1103)
        self.assertTrue(rankings["featured_product"])

        # Deterministic hashes across timestamps
        later = parse_algolia_hit(hit, datetime(2026, 12, 24, 0, 0, 0, tzinfo=timezone.utc))
        self.assertEqual(pricing["pricing_hash"], later["pricing"]["pricing_hash"])
        self.assertEqual(rankings["rankings_hash"], later["rankings"]["rankings_hash"])

    def test_parse_algolia_hit_physical_collector_without_nsuid_or_eshop_details(self) -> None:
        hit = {
            "objectID": "128779",
            "sku": "128779",
            "nsuid": None,
            "urlKey": "the-duskbloods-collectors-edition-128779",
            "url": "/us/store/products/the-duskbloods-collectors-edition-128779/",
            "title": "The Duskbloods Collector's Edition",
            "platform": "Nintendo Switch 2",
            "platformCode": "NINTENDO_SWITCH_2",
            "corePlatforms": ["Nintendo Switch 2"],
            "releaseDate": "2027-03-18T00:00:00.000Z",
            "availability": ["Pre-order", "Coming soon"],
            "editions": ["Physical", "Special edition"],
            "isSalableQty": True,
            "price": {"finalPrice": 189.99, "regPrice": 189.99, "discounted": False},
            "eshopDetails": None,
        }
        parsed = parse_algolia_hit(hit, NOW)
        self.assertIsNone(parsed["product"]["nsuid"])
        self.assertTrue(parsed["game"]["is_switch2"])
        self.assertFalse(parsed["game"]["is_switch"])
        self.assertTrue(parsed["game"]["is_physical"])
        self.assertTrue(parsed["game"]["is_preorder"])
        self.assertTrue(parsed["game"]["is_coming_soon"])
        self.assertEqual(parsed["pricing"]["original_price_cents"], 18999)
        self.assertEqual(parsed["pricing"]["final_price_cents"], 18999)
        self.assertEqual(parsed["pricing"]["currency_code"], "USD")
        self.assertTrue(parsed["pricing"]["is_purchasable"])

    def test_parse_algolia_hit_free_dlc_bundle_upgrade(self) -> None:
        hit = {
            "objectID": "7500084948",
            "sku": "7500084948",
            "nsuid": "70050000084948",
            "urlKey": "dragon-spira-upgrade",
            "title": "Dragon Spira Upgrade Pack",
            "platform": "Nintendo Switch 2",
            "editions": ["Digital", "DLC", "Upgrade pack"],
            "dlcType": "ROM Bundle",
            "isOnlyDlc": True,
            "isUpgrade": True,
            "price": {"finalPrice": 0, "regPrice": 0, "discounted": False},
            "eshopDetails": {"regularPrice": 0, "currency": "USD", "isPurchasable": True},
        }
        parsed = parse_algolia_hit(hit, NOW)
        self.assertTrue(parsed["game"]["is_dlc"])
        self.assertTrue(parsed["game"]["is_only_dlc"])
        self.assertTrue(parsed["game"]["is_bundle"])
        self.assertTrue(parsed["game"]["is_upgrade"])
        self.assertTrue(parsed["pricing"]["is_free"])
        self.assertEqual(parsed["pricing"]["final_price_cents"], 0)
        self.assertEqual(parsed["pricing"]["discount_pct"], 0)

    def test_find_and_parse_detail_product_base_game_and_upgrade_pack(self) -> None:
        next_data = {
            "pageProps": {
                "initialApolloState": {
                    'Product:{"sku":"7700000041"}': {
                        "__typename": "Product",
                        "sku": "7700000041",
                        "name": "Expansion Pass",
                    },
                    'Product:{"sku":"7100000025"}': {
                        "__typename": "Product",
                        "sku": "7100000025",
                        "nsuid": "70010000000025",
                        "urlKey": "the-legend-of-zelda-breath-of-the-wild-switch",
                        "softwareDeveloper": "Nintendo EPD",
                        "softwarePublisher": "Nintendo",
                        "headline": "STEP INTO A WORLD OF ADVENTURE",
                        "description": "Full BotW description.",
                        'description({"html":true})': "<p>Full BotW description.</p>",
                        "applicationId": "01007EF00011E000",
                        "productCode": "HACPAAAAA",
                        "edition": "Standard Edition",
                        "softwareDetails": {
                            "rights": [{"isLendable": True, "titleId": "01007ef00011e000"}],
                            "romSizes": [
                                {"platform": "HAC", "totalRomSize": "15480127488", "estimatedRomSize": None},
                                {"platform": "BEE", "totalRomSize": "15546187776", "estimatedRomSize": None},
                            ],
                        },
                        "supportedLanguages": ["English", "Japanese", "French"],
                        "numberOfPlayers": {
                            "system": {"min": 1, "max": None},
                            "local": {"min": 1, "max": 4},
                            "online": {"min": 2, "max": 8},
                        },
                        "compatibility": {
                            "status": "PLAYABLE",
                            "caption": "Supported – Game behavior is consistent with Nintendo Switch.",
                        },
                        "freeWithExNso": False,
                        "requiresSubscription": False,
                        "voucherNsuid": "70020000000061",
                        "miscNetworkDescriptions": "Supports amiibo",
                        "downloadableContents": [
                            {"__ref": 'Product:{"sku":"7700000041"}'},
                            {"__ref": 'Product:{"sku":"7500000183"}'},
                        ],
                        "baseSoftware": [],
                        "softwareContents": [],
                        "variations": [
                            {"product": {"__ref": 'Product:{"sku":"7100000025"}'}},
                            {"product": {"__ref": 'Product:{"sku":"7100096817"}'}},
                        ],
                    },
                }
            }
        }

        node = find_product_node_in_next_data(next_data, sku="7100000025")
        self.assertIsNotNone(node)
        detail = parse_detail_product("7100000025", node, NOW)  # type: ignore[arg-type]

        self.assertTrue(detail["detail_fetch_success"])
        self.assertEqual(detail["application_id"], "01007ef00011e000")
        self.assertEqual(detail["title_ids"], ["01007ef00011e000"])
        self.assertEqual(detail["product_code"], "HACPAAAAA")
        self.assertEqual(detail["download_size_switch_bytes"], 15480127488)
        self.assertEqual(detail["download_size_switch2_bytes"], 15546187776)
        self.assertEqual(detail["download_size_bytes"], 15546187776)
        self.assertEqual(detail["supported_languages_count"], 3)
        self.assertEqual(detail["max_system_players"], 1)
        self.assertEqual(detail["max_local_players"], 4)
        self.assertEqual(detail["max_online_players"], 8)
        self.assertTrue(detail["is_virtual_game_card_lendable"])
        self.assertEqual(detail["switch2_compatibility_status"], "PLAYABLE")
        self.assertEqual(detail["dlc_skus"], ["7700000041", "7500000183"])
        self.assertEqual(detail["variation_skus"], ["7100096817"])
        self.assertEqual(detail["voucher_nsuid"], "70020000000061")

    def test_parse_detail_upgrade_pack_falls_back_to_rights_title_id_and_estimated_rom(self) -> None:
        node = {
            "sku": "7500084948",
            "nsuid": "70050000084948",
            "applicationId": None,
            "productCode": "HACMBS9FA",
            "freeWithExNso": True,
            "softwareDetails": {
                "rights": [{"isLendable": True, "titleId": "0100edc02609b005"}],
                "romSizes": [
                    {"platform": "HAC", "totalRomSize": None, "estimatedRomSize": "262144000"},
                    {"platform": "BEE", "totalRomSize": "3145728", "estimatedRomSize": "524288000"},
                ],
            },
            "baseSoftware": [{"__ref": 'Product:{"sku":"7100111552"}'}],
            "softwareContents": [
                {"__ref": 'Product:{"sku":"7100032443"}'},
                {"__ref": 'Product:{"sku":"7100037677"}'},
            ],
        }
        detail = parse_detail_product("7500084948", node, NOW)
        self.assertEqual(detail["application_id"], "0100edc02609b005")
        self.assertEqual(detail["title_ids"], ["0100edc02609b005"])
        self.assertEqual(detail["download_size_switch_bytes"], 262144000)
        self.assertEqual(detail["download_size_switch2_bytes"], 3145728)
        self.assertEqual(detail["download_size_bytes"], 262144000)
        self.assertTrue(detail["free_with_ex_nso"])
        self.assertEqual(detail["base_software_skus"], ["7100111552"])
        self.assertEqual(detail["bundled_skus"], ["7100032443", "7100037677"])

    def test_parse_missing_detail_and_helpers(self) -> None:
        missing = parse_missing_detail("7100999999", NOW, reason="http_404")
        self.assertFalse(missing["detail_fetch_success"])
        self.assertIn("http_404", missing["detail_raw_json"])

        self.assertEqual(normalize_esrb_rating("E"), "ESRB_EVERYONE")
        self.assertEqual(normalize_esrb_rating("e-e10"), "ESRB_EVERYONE_10")
        self.assertEqual(normalize_esrb_rating("t-m"), "ESRB_MATURE")
        self.assertEqual(resolve_image_url("//cdn.example/a.jpg"), "https://cdn.example/a.jpg")
        mp4, hls = resolve_video_urls("/store/software/switch/vid.mp4")
        self.assertEqual(mp4, "https://assets.nintendo.com/video/upload/store/software/switch/vid.mp4")
        self.assertEqual(hls, "https://assets.nintendo.com/video/upload/sp_full_hd/store/software/switch/vid.m3u8")


if __name__ == "__main__":
    unittest.main()
