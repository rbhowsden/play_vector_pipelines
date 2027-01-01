"""Unit tests for Steam player friends-list sync and rate-limit scope probing."""

from __future__ import annotations

import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from steam_scraper.bq_players_store import (  # noqa: E402
    BigQueryPlayersStore,
    FriendsSyncFlushStats,
    build_friends_sync_state_update_sql,
    friend_results_to_state_arrow_table,
)
from steam_scraper.http_client import SteamApiError  # noqa: E402
from steam_scraper.players import FriendListResult, FriendRecord  # noqa: E402
from steam_scraper.sync_friends import sync_player_friends  # noqa: E402


class TestFriendsStoreExtensions(unittest.TestCase):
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
        self.assertEqual(rows["76561198000000150"]["steamid_bucket"], 150)

    def test_build_friends_sync_state_update_sql_prunes_buckets(self) -> None:
        sql = build_friends_sync_state_update_sql(
            "proj.ds.player_sync_state",
            "proj.ds.steam_player_friends_state_staging",
            buckets=[50],
        )
        self.assertIn("T.steamid_bucket = 50", sql)
        self.assertIn("friends_public = S.friends_public", sql)
        self.assertIn("friends_synced_at = S.synced_at", sql)

    def test_fetch_unsynced_friends_player_ids_applies_filters(self) -> None:
        mock_bq = MagicMock()
        mock_bq.query.return_value.result.return_value = [{"steamid": "76561198000000050"}]
        store = BigQueryPlayersStore(project_id="proj", dataset="ds", client=mock_bq)

        ids = store.fetch_unsynced_friends_player_ids(
            limit=100,
            bucket=50,
            active_days=90,
            only_public_profiles=True,
        )
        self.assertEqual(ids, ["76561198000000050"])
        sql = mock_bq.query.call_args.args[0]
        self.assertIn("friends_synced_at IS NULL", sql)
        self.assertIn("is_profile_public = TRUE", sql)
        self.assertIn("steamid_bucket = @bucket", sql)
        self.assertIn("INTERVAL @active_days DAY", sql)

    def test_flush_friends_results_merges_edges_and_updates_sync_state(self) -> None:
        mock_bq = MagicMock()
        load_job = MagicMock()
        mock_bq.load_table_from_file.return_value = load_job

        edges_merge_job = MagicMock()
        edges_merge_job.num_dml_affected_rows = 2
        state_merge_job = MagicMock()
        state_merge_job.num_dml_affected_rows = 2
        mock_bq.query.side_effect = [edges_merge_job, state_merge_job]

        store = BigQueryPlayersStore(project_id="proj", dataset="ds", client=mock_bq)
        synced_at = datetime(2026, 12, 31, 15, 0, 0, tzinfo=timezone.utc)
        results = [
            FriendListResult(
                steamid="76561198000000050",
                is_public=True,
                friends=[
                    FriendRecord("76561198000000050", "111", "friend", 1700000000),
                    FriendRecord("76561198000000050", "222", "friend", 1700000001),
                ],
            ),
            FriendListResult(steamid="76561198000001050", is_public=False, friends=[]),
        ]

        stats = store.flush_friends_results(results, synced_at=synced_at)
        self.assertEqual(stats.players_flushed, 2)
        self.assertEqual(stats.public_players, 1)
        self.assertEqual(stats.private_players, 1)
        self.assertEqual(stats.friend_edges_merged, 2)
        self.assertEqual(stats.buckets_touched, 1)
        self.assertEqual(stats.sync_state_updated, 2)
        self.assertEqual(mock_bq.load_table_from_file.call_count, 2)
        self.assertEqual(
            [call.args[1] for call in mock_bq.load_table_from_file.call_args_list],
            [
                "proj.steam_staging.steam_player_friends_staging",
                "proj.steam_staging.steam_player_friends_state_staging",
            ],
        )
        self.assertEqual(mock_bq.query.call_count, 2)


class TestSyncPlayerFriends(unittest.TestCase):
    def test_sync_happy_path_and_flushing(self) -> None:
        client = MagicMock()
        client.fetch_friend_list.side_effect = [
            FriendListResult(
                steamid="76561198000000050",
                is_public=True,
                friends=[FriendRecord("76561198000000050", "111", "friend", 1700000000)],
            ),
            FriendListResult(steamid="76561198000001050", is_public=False, friends=[]),
        ]
        store = MagicMock()
        store.fetch_unsynced_friends_player_ids.return_value = [
            "76561198000000050",
            "76561198000001050",
        ]
        store.flush_friends_results.return_value = FriendsSyncFlushStats(
            players_flushed=2,
            public_players=1,
            private_players=1,
            friend_edges_merged=1,
            buckets_touched=1,
            sync_state_updated=2,
        )

        res = sync_player_friends(
            players_client=client,
            players_store=store,
            limit=10,
            bucket=50,
            flush_players=5,
        )
        self.assertEqual(res.players_processed, 2)
        self.assertEqual(res.public_players, 1)
        self.assertEqual(res.private_players, 1)
        self.assertEqual(res.friend_edges_merged, 1)
        self.assertEqual(res.sync_state_updated, 2)
        self.assertEqual(res.rate_limit_hits, 0)
        self.assertIsNone(res.summaries_probe_status)
        store.flush_friends_results.assert_called_once()

    def test_rate_limit_probes_summaries_before_flushing_and_stops_when_cooldown_zero(self) -> None:
        call_order: list[str] = []
        client = MagicMock()
        client.fetch_friend_list.side_effect = [
            FriendListResult(
                steamid="76561198000000050",
                is_public=True,
                friends=[FriendRecord("76561198000000050", "111", "friend", 1700000000)],
            ),
            SteamApiError("HTTP 429", status_code=429),
        ]

        def _probe_summaries(*args, **kwargs):
            call_order.append("probe_summaries")
            raise SteamApiError("HTTP 429", status_code=429)

        client.fetch_player_summaries.side_effect = _probe_summaries

        store = MagicMock()
        store.fetch_unsynced_friends_player_ids.return_value = [
            "76561198000000050",
            "76561198000001050",
        ]

        def _flush(results, *, synced_at):
            call_order.append("flush")
            return FriendsSyncFlushStats(
                players_flushed=len(results),
                public_players=1,
                private_players=0,
                friend_edges_merged=1,
                buckets_touched=1,
                sync_state_updated=1,
            )

        store.flush_friends_results.side_effect = _flush

        res = sync_player_friends(
            players_client=client,
            players_store=store,
            limit=10,
            bucket=50,
            cooldown_probe_seconds=0,
        )
        self.assertEqual(call_order, ["probe_summaries", "flush"])
        self.assertEqual(res.players_processed, 1)
        self.assertEqual(res.rate_limit_hits, 1)
        self.assertEqual(res.summaries_probe_status, 429)
        self.assertEqual(res.friend_edges_merged, 1)

    def test_rate_limit_recovers_after_cooldown_and_reports_separate_summaries(self) -> None:
        client = MagicMock()
        client.fetch_friend_list.side_effect = [
            SteamApiError("HTTP 429", status_code=429),
            FriendListResult(steamid="76561198000000050", is_public=True, friends=[]),
        ]
        client.fetch_player_summaries.return_value = []
        sleeps: list[float] = []

        store = MagicMock()
        store.fetch_unsynced_friends_player_ids.return_value = ["76561198000000050"]
        store.flush_friends_results.return_value = FriendsSyncFlushStats(
            players_flushed=1,
            public_players=1,
            private_players=0,
            friend_edges_merged=0,
            buckets_touched=1,
            sync_state_updated=1,
        )

        res = sync_player_friends(
            players_client=client,
            players_store=store,
            limit=10,
            bucket=50,
            cooldown_probe_seconds=60.0,
            max_cooldown_probes=3,
            sleep_fn=sleeps.append,
        )
        self.assertEqual(sleeps, [60.0])
        self.assertEqual(res.players_processed, 1)
        self.assertEqual(res.rate_limit_hits, 1)
        self.assertEqual(res.summaries_probe_status, 200)


if __name__ == "__main__":
    unittest.main()
