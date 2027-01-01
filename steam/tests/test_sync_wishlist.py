"""Unit tests for keyless Steam wishlist client, Parquet serialization, and staircase pacer."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow.parquet as pq

from steam_scraper.bq_wishlist_store import (
    WishlistFlushStats,
    WishlistObservation,
    observations_to_wishlist_snapshots_arrow_table,
    observations_to_wishlist_sync_log_arrow_table,
)
from steam_scraper.http_client import SteamApiError, SteamHttpClient
from steam_scraper.sync_wishlist import StaircasePacer, sync_player_wishlists
from steam_scraper.wishlist import (
    ERESULT_ACCESS_DENIED,
    ERESULT_OK,
    WishlistClient,
    WishlistItemRecord,
    WishlistResult,
)


def _mock_response(status_code: int, payload: dict, headers: dict[str, str]) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.headers = headers
    resp.json.return_value = payload
    resp.text = json.dumps(payload)
    return resp


class TestWishlistClientAndParquet(unittest.TestCase):
    def test_distinguishes_public_items_public_empty_and_private_via_eresult(self) -> None:
        session = MagicMock()
        session.headers = {}
        session.get.side_effect = [
            _mock_response(
                200,
                {"response": {"items": [{"appid": 1145360, "priority": 2, "date_added": 1725488076}]}},
                {"X-eresult": "1"},
            ),
            _mock_response(200, {"response": {}}, {"X-eresult": "1"}),
            _mock_response(200, {"response": {}}, {"X-eresult": "15"}),
        ]

        http = SteamHttpClient(api_key=None, min_interval_seconds=0.0, retry_on_429=False, session=session)
        client = WishlistClient(http)

        r_items = client.fetch_wishlist("76561198000000001")
        self.assertTrue(r_items.is_public)
        self.assertEqual(r_items.item_count, 1)
        self.assertEqual(r_items.items[0].appid, 1145360)
        self.assertNotIn("key", session.get.call_args_list[0].kwargs["params"])

        r_empty_public = client.fetch_wishlist("76561198000000002")
        self.assertTrue(r_empty_public.is_public)
        self.assertEqual(r_empty_public.item_count, 0)

        r_private = client.fetch_wishlist("76561198000000003")
        self.assertFalse(r_private.is_public)
        self.assertEqual(r_private.eresult, ERESULT_ACCESS_DENIED)

    def test_rate_limit_and_ambiguous_empty_raise_errors(self) -> None:
        session = MagicMock()
        session.headers = {}
        session.get.side_effect = [
            _mock_response(429, {}, {"X-eresult": "84"}),
            _mock_response(200, {"response": {}}, {"X-eresult": "84"}),
            _mock_response(200, {"response": {}}, {}),
        ]
        http = SteamHttpClient(api_key=None, min_interval_seconds=0.0, retry_on_429=False, session=session)
        client = WishlistClient(http)

        with self.assertRaises(SteamApiError) as ctx1:
            client.fetch_wishlist("76561198000000001")
        self.assertEqual(ctx1.exception.status_code, 429)
        self.assertEqual(session.get.call_count, 1)

        with self.assertRaises(SteamApiError) as ctx2:
            client.fetch_wishlist("76561198000000002")
        self.assertEqual(ctx2.exception.status_code, 429)

        with self.assertRaises(SteamApiError):
            client.fetch_wishlist("76561198000000003")

    def test_arrow_tables_preserve_empty_public_in_log_and_clamp_bad_ts(self) -> None:
        snap_ts = datetime(2026, 12, 31, 23, 0, 0, tzinfo=timezone.utc)
        obs = [
            WishlistObservation(
                WishlistResult(
                    "76561198000000001",
                    True,
                    ERESULT_OK,
                    2,
                    [
                        WishlistItemRecord("76561198000000001", 1145360, 1, 1_725_488_076),
                        WishlistItemRecord("76561198000000001", 570, 0, 99_999_999_999),
                    ],
                ),
                snap_ts,
            ),
            WishlistObservation(WishlistResult("76561198000000002", True, ERESULT_OK, 0, []), snap_ts),
            WishlistObservation(WishlistResult("76561198000000003", False, ERESULT_ACCESS_DENIED, 0, []), snap_ts),
        ]

        snap_tbl = observations_to_wishlist_snapshots_arrow_table(obs)
        log_tbl = observations_to_wishlist_sync_log_arrow_table(obs)
        self.assertEqual(snap_tbl.num_rows, 2)
        self.assertEqual(log_tbl.num_rows, 3)

        snap_rows = {r["appid"]: r for r in snap_tbl.to_pylist()}
        self.assertEqual(snap_rows[1145360]["dt"], date(2026, 12, 31))
        self.assertIsNotNone(snap_rows[1145360]["date_added"])
        self.assertIsNone(snap_rows[570]["date_added"])

        log_rows = {r["steamid"]: r for r in log_tbl.to_pylist()}
        self.assertTrue(log_rows["76561198000000002"]["is_public"])
        self.assertFalse(log_rows["76561198000000003"]["is_public"])

        for tbl in (snap_tbl, log_tbl):
            buf = io.BytesIO()
            pq.write_table(tbl, buf, compression="snappy")
            buf.seek(0)
            self.assertEqual(pq.read_table(buf).num_rows, tbl.num_rows)


class TestStaircasePacerAndSync(unittest.TestCase):
    def test_staircase_promotes_then_backs_off_to_last_clean_on_429(self) -> None:
        pacer = StaircasePacer(intervals=[3.0, 2.0, 1.0], step_seconds=600.0, start_clock=0.0)

        self.assertFalse(pacer.record_success(300.0)[0])
        self.assertEqual(pacer.record_success(600.0), (True, 3.0, 2.0))
        self.assertEqual(pacer.record_success(1200.0), (True, 2.0, 1.0))

        self.assertEqual(pacer.on_rate_limit(1300.0), ("cruise", 1.0, 2.0))
        self.assertEqual(pacer.on_rate_limit(2000.0), ("cruise", 2.0, 2.7))

    def test_sync_staircase_429_flushes_probes_widens_cooldown_and_writes_telemetry(self) -> None:
        fixed_now = datetime(2026, 12, 31, 23, 30, 0, tzinfo=timezone.utc)
        clock = [0.0]
        sleeps: list[float] = []

        def fake_sleep(sec: float) -> None:
            sleeps.append(sec)
            clock[0] += sec

        side_effects: list = [
            WishlistResult(
                "76561198000000001",
                True,
                ERESULT_OK,
                1,
                [WishlistItemRecord("76561198000000001", 730, 0, 1700000000)],
            ),
            SteamApiError("429 wall", status_code=429),
            SteamApiError("429 still locked", status_code=429),
            WishlistResult("76561198000000002", True, ERESULT_OK, 0, []),
        ]

        def fake_fetch(_sid: str) -> WishlistResult:
            clock[0] += 600.0
            nxt = side_effects.pop(0)
            if isinstance(nxt, Exception):
                raise nxt
            return nxt

        client = MagicMock()
        client._http = MagicMock()
        client.fetch_wishlist.side_effect = fake_fetch
        client.probe_scope_keyless.return_value = 200

        store = MagicMock()
        store.fetch_panel_player_ids.return_value = ["76561198000000001", "76561198000000002"]
        store.flush_wishlist_batch.side_effect = lambda obs: WishlistFlushStats(
            players_flushed=len(obs),
            public_players=len(obs),
            public_empty_players=sum(1 for o in obs if o.result.item_count == 0),
            private_players=0,
            item_rows_appended=sum(len(o.result.items) for o in obs),
            buckets_touched=1,
            sync_state_updated=len(obs),
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            telemetry_path = Path(tmpdir) / "telemetry.jsonl"
            res = sync_player_wishlists(
                wishlist_client=client,
                wishlist_store=store,
                run_log=MagicMock(),
                mode="panel",
                staircase_intervals=[3.0, 2.0, 1.0],
                step_minutes=10.0,
                cooldown_schedule_seconds=[300.0, 600.0],
                max_cooldown_probes=5,
                telemetry_jsonl=telemetry_path,
                now_fn=lambda: fixed_now,
                clock_fn=lambda: clock[0],
                sleep_fn=fake_sleep,
            )
            events = [json.loads(line)["event"] for line in telemetry_path.read_text(encoding="utf-8").splitlines()]

        self.assertEqual(res.players_processed, 2)
        self.assertEqual(res.final_phase, "cruise")
        self.assertEqual(res.final_interval_seconds, 3.0)
        self.assertEqual(sleeps, [300.0, 600.0])
        client.probe_scope_keyless.assert_called_once()
        self.assertIn("rate_limit_wall", events)
        self.assertIn("cooldown_recovered", events)


if __name__ == "__main__":
    unittest.main()
