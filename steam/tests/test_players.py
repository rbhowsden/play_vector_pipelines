"""Unit tests for Steam player summaries, owned games, and friends list client."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from steam_scraper.http_client import SteamApiError  # noqa: E402
from steam_scraper.players import (  # noqa: E402
    GET_FRIEND_LIST_URL,
    GET_OWNED_GAMES_URL,
    GET_PLAYER_SUMMARIES_URL,
    PlayersClient,
    parse_friend,
    parse_owned_game,
    parse_player_summary,
)


class TestPlayersClient(unittest.TestCase):
    def test_parse_player_summary_public_and_private(self) -> None:
        pub = parse_player_summary(
            {
                "steamid": "76561198016195232",
                "communityvisibilitystate": 3,
                "profilestate": 1,
                "personaname": "Hetman",
                "profileurl": "https://steamcommunity.com/profiles/76561198016195232/",
                "avatarhash": "22a52bcb",
                "personastate": 0,
                "realname": "Mateusz",
                "primaryclanid": "103582791429753447",
                "timecreated": 1258317507,
                "loccountrycode": "PL",
                "locstatecode": "69",
            }
        )
        self.assertTrue(pub.is_profile_public)
        self.assertEqual(pub.community_visibility_state, 3)
        self.assertEqual(pub.time_created_unix, 1258317507)
        self.assertEqual(pub.loc_country_code, "PL")

        priv = parse_player_summary(
            {
                "steamid": "76561198023237811",
                "communityvisibilitystate": 1,
                "profilestate": 1,
                "personaname": "Mr.Heisenberg",
                "commentpermission": 2,
                "timecreated": 0,
            }
        )
        self.assertFalse(priv.is_profile_public)
        self.assertEqual(priv.community_visibility_state, 1)
        self.assertIsNone(priv.time_created_unix)
        self.assertIsNone(priv.loc_country_code)

    def test_fetch_player_summaries_batches_and_deduplicates(self) -> None:
        http = MagicMock()
        http.get_json.side_effect = [
            {
                "response": {
                    "players": [
                        {"steamid": "1", "communityvisibilitystate": 3},
                        {"steamid": "2", "communityvisibilitystate": 1},
                    ]
                }
            },
            {
                "response": {
                    "players": [
                        {"steamid": "3", "communityvisibilitystate": 3},
                    ]
                }
            },
        ]
        client = PlayersClient(http)
        res = client.fetch_player_summaries(["1", "2", "1", "3"], batch_size=2)

        self.assertEqual([p.steamid for p in res], ["1", "2", "3"])
        self.assertEqual(http.get_json.call_count, 2)
        first_call = http.get_json.call_args_list[0]
        self.assertEqual(first_call.args[0], GET_PLAYER_SUMMARIES_URL)
        self.assertEqual(first_call.kwargs["params"]["steamids"], "1,2")
        self.assertTrue(first_call.kwargs["include_key"])

        with self.assertRaises(ValueError):
            client.fetch_player_summaries(["1"], batch_size=101)

    def test_fetch_owned_games_public_private_and_empty(self) -> None:
        http = MagicMock()
        http.get_json.side_effect = [
            {
                "response": {
                    "game_count": 2,
                    "games": [
                        {
                            "appid": 620,
                            "playtime_forever": 420,
                            "playtime_2weeks": 30,
                            "playtime_windows_forever": 400,
                            "playtime_deck_forever": 20,
                            "rtime_last_played": 1700000000,
                        },
                        {
                            "appid": 730,
                            "playtime_forever": 0,
                            "rtime_last_played": 0,
                        },
                    ],
                }
            },
            {"response": {}},
            {"response": {"game_count": 0}},
        ]
        client = PlayersClient(http)

        pub = client.fetch_owned_games("76561198016195232")
        self.assertTrue(pub.is_public)
        self.assertEqual(pub.game_count, 2)
        self.assertEqual(len(pub.games), 2)
        self.assertEqual(pub.games[0].appid, 620)
        self.assertEqual(pub.games[0].playtime_deck_forever, 20)
        self.assertEqual(pub.games[0].rtime_last_played_unix, 1700000000)
        self.assertIsNone(pub.games[1].rtime_last_played_unix)
        self.assertEqual(http.get_json.call_args_list[0].args[0], GET_OWNED_GAMES_URL)
        self.assertEqual(http.get_json.call_args_list[0].kwargs["params"]["include_played_free_games"], 1)

        priv = client.fetch_owned_games("76561198023237811")
        self.assertFalse(priv.is_public)
        self.assertEqual(priv.game_count, 0)
        self.assertEqual(priv.games, [])

        empty_pub = client.fetch_owned_games("76561198999999999")
        self.assertTrue(empty_pub.is_public)
        self.assertEqual(empty_pub.game_count, 0)
        self.assertEqual(empty_pub.games, [])

    def test_fetch_friend_list_public_401_private_and_403_raises(self) -> None:
        http = MagicMock()
        http.get_json.side_effect = [
            {
                "friendslist": {
                    "friends": [
                        {
                            "steamid": "76561198000000001",
                            "relationship": "friend",
                            "friend_since": 1542312345,
                        },
                        {
                            "steamid": "76561198000000002",
                            "relationship": "friend",
                            "friend_since": 0,
                        },
                    ]
                }
            },
            SteamApiError("HTTP 401 Unauthorized", status_code=401),
            SteamApiError("HTTP 403 Forbidden", status_code=403),
        ]
        client = PlayersClient(http)

        pub = client.fetch_friend_list("76561198016195232")
        self.assertTrue(pub.is_public)
        self.assertEqual(len(pub.friends), 2)
        self.assertEqual(pub.friends[0].friend_since_unix, 1542312345)
        self.assertIsNone(pub.friends[1].friend_since_unix)
        self.assertEqual(http.get_json.call_args_list[0].args[0], GET_FRIEND_LIST_URL)

        priv = client.fetch_friend_list("76561198023237811")
        self.assertFalse(priv.is_public)
        self.assertEqual(priv.friends, [])

        with self.assertRaises(SteamApiError):
            client.fetch_friend_list("76561198016195232")

    def test_parsers_reject_missing_required_keys(self) -> None:
        with self.assertRaises(SteamApiError):
            parse_player_summary({})
        with self.assertRaises(SteamApiError):
            parse_owned_game("123", {})
        with self.assertRaises(SteamApiError):
            parse_friend("123", {})


if __name__ == "__main__":
    unittest.main()
