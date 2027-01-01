"""Unit tests for Steam player summary, owned games, and friends list parsing."""

from __future__ import annotations

import unittest
from unittest.mock import MagicMock

from steam_scraper.http_client import SteamApiError
from steam_scraper.players import PlayersClient, parse_player_summary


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
        self.assertIsNone(priv.time_created_unix)
        self.assertIsNone(priv.loc_country_code)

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
        self.assertEqual(pub.games[0].playtime_deck_forever, 20)
        self.assertEqual(pub.games[0].rtime_last_played_unix, 1700000000)
        self.assertIsNone(pub.games[1].rtime_last_played_unix)
        self.assertEqual(http.get_json.call_args_list[0].kwargs["params"]["include_played_free_games"], 1)

        priv = client.fetch_owned_games("76561198023237811")
        self.assertFalse(priv.is_public)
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
                        {"steamid": "76561198000000001", "relationship": "friend", "friend_since": 1542312345},
                        {"steamid": "76561198000000002", "relationship": "friend", "friend_since": 0},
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

        priv = client.fetch_friend_list("76561198023237811")
        self.assertFalse(priv.is_public)
        self.assertEqual(priv.friends, [])

        with self.assertRaises(SteamApiError):
            client.fetch_friend_list("76561198016195232")


if __name__ == "__main__":
    unittest.main()
