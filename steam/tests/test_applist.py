"""Unit tests for SteamHttpClient and AppListClient."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from steam_scraper.applist import AppListClient, AppListFilters
from steam_scraper.http_client import SteamApiError, SteamHttpClient, redact_secrets


def _mock_response(status_code: int, payload: dict | None = None, headers: dict | None = None, text: str = ""):
    resp = MagicMock()
    resp.status_code = status_code
    resp.headers = headers or {}
    resp.text = text
    if payload is not None:
        resp.json.return_value = payload
    else:
        resp.json.side_effect = ValueError("not json")
    return resp


class TestHttpClient(unittest.TestCase):
    def test_redact_secrets_masks_query_key_and_literal_secret(self) -> None:
        raw = "GET https://api.steampowered.com/IStoreService/GetAppList/v1/?max_results=10&key=SUPERSECRET123&foo=1"
        redacted = redact_secrets(raw, "SUPERSECRET123")
        self.assertNotIn("SUPERSECRET123", redacted)
        self.assertIn("key=REDACTED", redacted)

    def test_retries_on_429_and_honors_retry_after(self) -> None:
        session = MagicMock()
        session.headers = {}
        session.get.side_effect = [
            _mock_response(429, headers={"Retry-After": "3"}),
            _mock_response(200, payload={"response": {"apps": []}}),
        ]
        sleeps: list[float] = []
        client = SteamHttpClient(
            "SECRET_KEY",
            min_interval_seconds=0,
            session=session,
            sleep_fn=sleeps.append,
        )
        data = client.get_json("https://api.steampowered.com/test")
        self.assertEqual(data, {"response": {"apps": []}})
        self.assertEqual(sleeps, [3.0])

    def test_403_fails_fast_without_leaking_key(self) -> None:
        session = MagicMock()
        session.headers = {}
        session.get.return_value = _mock_response(403, text="Forbidden for SECRET_KEY")
        sleeps: list[float] = []
        client = SteamHttpClient(
            "SECRET_KEY",
            min_interval_seconds=0,
            session=session,
            sleep_fn=sleeps.append,
        )
        with self.assertRaises(SteamApiError) as ctx:
            client.get_json("https://api.steampowered.com/test")
        self.assertEqual(ctx.exception.status_code, 403)
        self.assertNotIn("SECRET_KEY", str(ctx.exception))
        self.assertEqual(sleeps, [])

    def test_adaptive_pacing_slows_on_429_and_recovers_after_clean_streak(self) -> None:
        session = MagicMock()
        session.headers = {}
        session.get.side_effect = [
            _mock_response(429, headers={"Retry-After": "1"}),
            _mock_response(429, headers={"Retry-After": "1"}),
            _mock_response(200, payload={"ok": 1}),
            _mock_response(200, payload={"ok": 2}),
            _mock_response(200, payload={"ok": 3}),
            _mock_response(200, payload={"ok": 4}),
        ]
        now = [0.0]

        def fake_sleep(seconds: float) -> None:
            now[0] += seconds

        client = SteamHttpClient(
            "SECRET_KEY",
            min_interval_seconds=1.0,
            max_interval_seconds=5.0,
            backoff_factor=1.5,
            soft_backoff_step_seconds=0.25,
            recovery_streak=3,
            recovery_factor=0.8,
            session=session,
            sleep_fn=fake_sleep,
            clock_fn=lambda: now[0],
        )

        # Call 1 hits attempt-0 429 (+0.25 -> 1.25s) then attempt-1 429 (*1.5 -> 1.875s).
        client.get_json("https://api.steampowered.com/test")
        self.assertEqual(client.current_interval_seconds, 1.875)

        # Next 2 clean calls stay at 1.875s; 3rd clean call triggers *0.8 recovery -> 1.5s.
        client.get_json("https://api.steampowered.com/test")
        self.assertEqual(client.current_interval_seconds, 1.875)
        client.get_json("https://api.steampowered.com/test")
        self.assertEqual(client.current_interval_seconds, 1.875)
        client.get_json("https://api.steampowered.com/test")
        self.assertEqual(client.current_interval_seconds, 1.5)


class TestAppListClient(unittest.TestCase):
    def test_paginates_and_deduplicates_apps(self) -> None:
        http = MagicMock()
        http.get_json.side_effect = [
            {
                "response": {
                    "apps": [
                        {"appid": 10, "name": "CS", "last_modified": 100, "price_change_number": 1},
                        {"appid": 20, "name": "TFC", "last_modified": 200, "price_change_number": 2},
                    ],
                    "have_more_results": True,
                    "last_appid": 20,
                }
            },
            {
                "response": {
                    "apps": [
                        # Duplicate appid with newer last_modified should win
                        {"appid": 20, "name": "TFC Updated", "last_modified": 250, "price_change_number": 3},
                        {"appid": 30, "name": "DoD", "last_modified": 300, "price_change_number": 4},
                    ],
                    "have_more_results": False,
                }
            },
        ]

        client = AppListClient(http)
        apps = client.fetch_apps(
            filters=AppListFilters(
                include_games=True,
                include_dlc=False,
                include_software=False,
                include_videos=False,
                include_hardware=False,
            ),
            max_results=2,
        )

        self.assertEqual([a.appid for a in apps], [10, 20, 30])
        self.assertEqual(apps[1].name, "TFC Updated")
        self.assertEqual(apps[1].last_modified_unix, 250)
        self.assertEqual(apps[1].app_type, "game")

        first_call_params = http.get_json.call_args_list[0].kwargs["params"]
        second_call_params = http.get_json.call_args_list[1].kwargs["params"]
        self.assertNotIn("if_modified_since", first_call_params)
        self.assertNotIn("last_appid", first_call_params)
        self.assertEqual(second_call_params["last_appid"], 20)

    def test_guards_against_stalled_pagination_cursor(self) -> None:
        http = MagicMock()
        http.get_json.side_effect = [
            {
                "response": {
                    "apps": [{"appid": 10, "name": "A", "last_modified": 1, "price_change_number": 1}],
                    "have_more_results": True,
                    "last_appid": 10,
                }
            },
            {
                "response": {
                    "apps": [{"appid": 10, "name": "A", "last_modified": 1, "price_change_number": 1}],
                    "have_more_results": True,
                    "last_appid": 10,
                }
            },
        ]
        client = AppListClient(http)
        with self.assertRaises(SteamApiError):
            client.fetch_apps(
                filters=AppListFilters(
                    include_games=True,
                    include_dlc=False,
                    include_software=False,
                    include_videos=False,
                    include_hardware=False,
                )
            )

    def test_multi_type_fetch_preserves_game_classification(self) -> None:
        http = MagicMock()
        http.get_json.side_effect = [
            {
                "response": {
                    "apps": [{"appid": 100, "name": "Base Game", "last_modified": 500, "price_change_number": 5}],
                    "have_more_results": False,
                }
            },
            {
                "response": {
                    "apps": [
                        {"appid": 100, "name": "Base Game", "last_modified": 500, "price_change_number": 5},
                        {"appid": 101, "name": "Soundtrack DLC", "last_modified": 600, "price_change_number": 6},
                    ],
                    "have_more_results": False,
                }
            },
        ]
        client = AppListClient(http)
        apps = client.fetch_apps(
            filters=AppListFilters(
                include_games=True,
                include_dlc=True,
                include_software=False,
                include_videos=False,
                include_hardware=False,
            )
        )
        self.assertEqual([(a.appid, a.app_type) for a in apps], [(100, "game"), (101, "dlc")])


if __name__ == "__main__":
    unittest.main()
