"""Unit tests for friends Arrow dedup and 429 cooldown/scope-probe recovery."""

from __future__ import annotations

import unittest
from datetime import datetime, timezone
from unittest.mock import MagicMock

from steam_scraper.bq_players_store import (
    FriendsSyncFlushStats,
    friend_results_to_state_arrow_table,
)
from steam_scraper.http_client import SteamApiError
from steam_scraper.players import FriendListResult, FriendRecord
from steam_scraper.sync_friends import sync_player_friends


class TestSyncPlayerFriends(unittest.TestCase):
    def test_friend_results_to_state_arrow_table_dedupes(self) -> None:
        synced_at = datetime(2026, 12, 31, 15, 0, 0, tzinfo=timezone.utc)
        results = [
            FriendListResult(steamid="76561198000000050", is_public=True, friends=[]),
            FriendListResult(steamid="76561198000000050", is_public=False, friends=[]),
            FriendListResult(steamid="76561198000000150", is_public=True, friends=[]),
        ]
        table = friend_results_to_state_arrow_table(results, synced_at=synced_at)
        self.assertEqual(table.num_rows, 2)
        rows = {r["steamid"]: r for r in table.to_pylist()}
        self.assertFalse(rows["76561198000000050"]["friends_public"])
        self.assertEqual(rows["76561198000000050"]["steamid_bucket"], 50)
        self.assertTrue(rows["76561198000000150"]["friends_public"])

    def test_rate_limit_probes_summaries_flushes_and_recovers_after_cooldown(self) -> None:
        call_order: list[str] = []
        sleeps: list[float] = []
        client = MagicMock()
        client.fetch_friend_list.side_effect = [
            FriendListResult(
                steamid="76561198000000050",
                is_public=True,
                friends=[FriendRecord("76561198000000050", "111", "friend", 1700000000)],
            ),
            SteamApiError("HTTP 429", status_code=429),
            FriendListResult(steamid="76561198000001050", is_public=True, friends=[]),
        ]

        def _probe(*args, **kwargs):
            call_order.append("probe_summaries")
            return []

        client.fetch_player_summaries.side_effect = _probe

        store = MagicMock()
        store.fetch_unsynced_friends_player_ids.return_value = [
            "76561198000000050",
            "76561198000001050",
        ]

        def _flush(results, *, synced_at):
            call_order.append("flush")
            return FriendsSyncFlushStats(
                players_flushed=len(results),
                public_players=len(results),
                private_players=0,
                friend_edges_merged=sum(len(r.friends) for r in results),
                buckets_touched=1,
                sync_state_updated=len(results),
            )

        store.flush_friends_results.side_effect = _flush

        res = sync_player_friends(
            players_client=client,
            players_store=store,
            limit=10,
            bucket=50,
            cooldown_probe_seconds=60.0,
            max_cooldown_probes=3,
            sleep_fn=sleeps.append,
        )
        self.assertEqual(call_order, ["probe_summaries", "flush", "flush"])
        self.assertEqual(sleeps, [60.0])
        self.assertEqual(res.players_processed, 2)
        self.assertEqual(res.rate_limit_hits, 1)
        self.assertEqual(res.summaries_probe_status, 200)


if __name__ == "__main__":
    unittest.main()
