"""Unit tests for BigQuery player sync state, summaries, history, friends, and sync runner."""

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
    PlayersFlushStats,
    build_friends_merge_sql,
    build_players_history_insert_sql,
    build_players_merge_sql,
    build_seed_from_friends_sql,
    build_seed_from_reviews_sql,
    build_sync_state_update_from_staging_sql,
    compute_steamid_bucket,
    friends_to_arrow_table,
    players_to_arrow_table,
    snapshot_for_missing_player,
    snapshot_from_summary,
)
from steam_scraper.players import FriendRecord, PlayerSummaryRecord  # noqa: E402
from steam_scraper.sync_players import sync_player_summaries  # noqa: E402


def _make_summary(
    steamid: str,
    *,
    vis: int = 3,
    persona_name: str = "Player",
    persona_state: int = 1,
    last_logoff_unix: int = 1700000000,
    loc_country_code: str = "US",
) -> PlayerSummaryRecord:
    return PlayerSummaryRecord(
        steamid=steamid,
        community_visibility_state=vis,
        is_profile_public=(vis == 3),
        profile_state=1,
        persona_name=persona_name,
        profile_url=f"https://steamcommunity.com/profiles/{steamid}/",
        avatar_hash="abc123",
        persona_state=persona_state,
        comment_permission=1,
        real_name=None,
        primary_clan_id=None,
        time_created_unix=1500000000,
        last_logoff_unix=last_logoff_unix,
        loc_country_code=loc_country_code,
        loc_state_code=None,
        loc_city_id=None,
    )


class TestPlayersStoreAndSync(unittest.TestCase):
    def test_profile_hash_ignores_online_status_and_detects_visibility_change(self) -> None:
        a = snapshot_from_summary(_make_summary("1", vis=3, persona_state=1, last_logoff_unix=100))
        b = snapshot_from_summary(_make_summary("1", vis=3, persona_state=0, last_logoff_unix=999))
        c = snapshot_from_summary(_make_summary("1", vis=1, persona_state=0, last_logoff_unix=999))

        self.assertEqual(a.profile_hash, b.profile_hash)
        self.assertNotEqual(a.profile_hash, c.profile_hash)

    def test_arrow_table_dedupes_and_handles_missing_players(self) -> None:
        now = datetime(2026, 12, 21, 5, 0, tzinfo=timezone.utc)
        rows = [
            snapshot_from_summary(_make_summary("100", vis=3)),
            snapshot_from_summary(_make_summary("100", vis=1)),
            snapshot_for_missing_player("200"),
        ]
        table = players_to_arrow_table(rows, synced_at=now)
        self.assertEqual(table.num_rows, 2)
        by_id = {row["steamid"]: row for row in table.to_pylist()}
        self.assertFalse(by_id["100"]["is_profile_public"])
        self.assertTrue(by_id["100"]["found_in_api"])
        self.assertFalse(by_id["200"]["found_in_api"])
        self.assertFalse(by_id["200"]["is_profile_public"])
        self.assertEqual(by_id["200"]["synced_at"], now)

    def test_friends_arrow_table_dedupes_edges(self) -> None:
        now = datetime(2026, 12, 21, 5, 0, tzinfo=timezone.utc)
        recs = [
            FriendRecord(steamid="1", friend_steamid="2", relationship="friend", friend_since_unix=1600000000),
            FriendRecord(steamid="1", friend_steamid="2", relationship="friend", friend_since_unix=1600000000),
            FriendRecord(steamid="1", friend_steamid="3", relationship="friend", friend_since_unix=None),
        ]
        table = friends_to_arrow_table(recs, synced_at=now)
        self.assertEqual(table.num_rows, 2)

    def test_sql_builders_cover_seeding_history_friends_and_sync_state(self) -> None:
        seed_rev_sql = build_seed_from_reviews_sql("p.d.player_sync_state", "p.d.steam_reviews")
        self.assertIn("MERGE `p.d.player_sync_state`", seed_rev_sql)
        self.assertIn("'review'", seed_rev_sql)
        self.assertIn("last_review_at", seed_rev_sql)
        self.assertIn("MAX(timestamp_created) AS last_review_at", seed_rev_sql)
        self.assertIn("last_played_at", seed_rev_sql)
        self.assertIn("steamid_bucket", seed_rev_sql)
        self.assertIn("ARRAY_CONCAT(T.sources, ['review'])", seed_rev_sql)

        seed_fr_sql = build_seed_from_friends_sql("p.d.player_sync_state", "p.d.steam_player_friends")
        self.assertIn("MERGE `p.d.player_sync_state`", seed_fr_sql)
        self.assertIn("'friend'", seed_fr_sql)
        self.assertIn("ARRAY_CONCAT(T.sources, ['friend'])", seed_fr_sql)

        state_upd_sql = build_sync_state_update_from_staging_sql(
            "p.d.player_sync_state", "p.d.steam_players_staging", buckets=[42]
        )
        self.assertIn("summary_synced_at = S.synced_at", state_upd_sql)
        self.assertIn("AND T.steamid_bucket = 42", state_upd_sql)

        history_sql = build_players_history_insert_sql(
            "p.d.steam_players_history",
            "p.d.steam_players",
            "p.d.steam_players_staging",
            buckets=[1, 2],
        )
        self.assertIn("'public_to_private'", history_sql)
        self.assertIn("'private_to_public'", history_sql)
        self.assertIn("AND T.steamid_bucket IN (1, 2)", history_sql)
        self.assertIn("T.profile_hash IS DISTINCT FROM S.profile_hash", history_sql)

        merge_sql = build_players_merge_sql(
            "p.d.steam_players", "p.d.steam_players_staging", buckets=[7]
        )
        self.assertIn("last_synced_at = S.synced_at", merge_sql)
        self.assertIn("AND T.steamid_bucket = 7", merge_sql)
        self.assertIn("first_seen_at", merge_sql)

        friends_sql = build_friends_merge_sql(
            "p.d.steam_player_friends", "p.d.steam_player_friends_staging", buckets=[9]
        )
        self.assertIn("AND T.steamid_bucket = 9", friends_sql)
        self.assertEqual(compute_steamid_bucket("76561198753620765"), 765)

    def test_seed_only_runs_both_seeders_without_calling_steam_api(self) -> None:
        store = MagicMock()
        store.seed_from_reviews.return_value = 500
        store.seed_from_friends.return_value = 42
        app_store = MagicMock()

        result = sync_player_summaries(
            players_client=None,
            players_store=store,
            app_store=app_store,
            seed_from_reviews=True,
            seed_from_friends=True,
            seed_only=True,
        )

        self.assertEqual(result.seeded_from_reviews, 500)
        self.assertEqual(result.seeded_from_friends, 42)
        self.assertEqual(result.api_calls, 0)
        store.seed_from_reviews.assert_called_once()
        store.seed_from_friends.assert_called_once()
        app_store.record_run.assert_called_once()

    def test_sync_batches_100_records_missing_and_flushes_on_interrupt(self) -> None:
        ids = [str(i) for i in range(1, 251)]
        client = MagicMock()

        def _fake_fetch(batch: list[str], *, batch_size: int = 100) -> list[PlayerSummaryRecord]:
            if batch[0] == "201":
                raise KeyboardInterrupt()
            return [
                _make_summary(sid, vis=3 if int(sid) % 2 == 0 else 1)
                for sid in batch[:-1]
            ]

        client.fetch_player_summaries.side_effect = _fake_fetch

        store = MagicMock()
        store.fetch_unsynced_player_ids.return_value = ids
        store.flush_players_batch.side_effect = lambda rows, *, synced_at: PlayersFlushStats(
            staged_rows=len(rows),
            buckets_touched=1,
            history_rows_inserted=len(rows),
            players_merged=len(rows),
            sync_state_updated=len(rows),
        )
        app_store = MagicMock()

        result = sync_player_summaries(
            players_client=client,
            players_store=store,
            app_store=app_store,
            limit=250,
            batch_size=100,
            flush_size=150,
        )

        self.assertTrue(result.interrupted)
        app_store.record_run.assert_called_once()
        self.assertEqual(result.api_calls, 2)
        self.assertEqual(result.players_processed, 200)
        self.assertEqual(result.missing_players, 2)
        self.assertEqual(result.public_players, 98)
        self.assertEqual(result.private_players, 100)
        self.assertEqual(result.players_merged, 200)
        self.assertEqual(result.history_rows_inserted, 200)
        self.assertEqual(store.flush_players_batch.call_count, 1)

    def test_unpaired_surrogates_and_out_of_range_timestamps_serialize_safely(self) -> None:
        now = datetime(2026, 12, 21, 5, 0, tzinfo=timezone.utc)
        weird = PlayerSummaryRecord(
            steamid="76561198000000001",
            community_visibility_state=3,
            is_profile_public=True,
            profile_state=1,
            persona_name="bad\ud83dsurrogate",
            profile_url="https://steamcommunity.com/profiles/76561198000000001/",
            avatar_hash="abc",
            persona_state=0,
            comment_permission=None,
            real_name="real\udfffname",
            primary_clan_id=None,
            time_created_unix=99999999999999,
            last_logoff_unix=100,
            loc_country_code="US",
            loc_state_code=None,
            loc_city_id=None,
        )
        snap = snapshot_from_summary(weird)
        table = players_to_arrow_table([snap], synced_at=now)
        row = table.to_pylist()[0]
        self.assertEqual(row["persona_name"], "bad?surrogate")
        self.assertEqual(row["real_name"], "real?name")
        self.assertIsNone(row["time_created"])
        self.assertIsNone(row["last_logoff"])

    def test_multi_wave_fetching_and_no_double_flush_on_error(self) -> None:
        waves = [
            [str(i) for i in range(1, 101)],
            [str(i) for i in range(101, 201)],
            [str(i) for i in range(201, 251)],
        ]
        client = MagicMock()
        client.fetch_player_summaries.side_effect = lambda batch, *, batch_size=100: [
            _make_summary(sid, vis=3) for sid in batch
        ]
        store = MagicMock()
        store.fetch_unsynced_player_ids.side_effect = waves
        store.flush_players_batch.side_effect = lambda rows, *, synced_at: PlayersFlushStats(
            staged_rows=len(rows),
            buckets_touched=1,
            history_rows_inserted=len(rows),
            players_merged=len(rows),
            sync_state_updated=len(rows),
        )
        app_store = MagicMock()

        result = sync_player_summaries(
            players_client=client,
            players_store=store,
            app_store=app_store,
            limit=250,
            batch_size=100,
            flush_size=100,
            wave_size=100,
        )
        self.assertEqual(result.players_processed, 250)
        self.assertEqual(store.fetch_unsynced_player_ids.call_count, 3)
        self.assertEqual(store.flush_players_batch.call_count, 3)

        # Verify a flush failure is NOT retried in finally and records status="failed".
        failing_store = MagicMock()
        failing_store.fetch_unsynced_player_ids.return_value = [str(i) for i in range(1, 101)]
        failing_store.flush_players_batch.side_effect = RuntimeError("BQ quota error")
        failing_app_store = MagicMock()

        with self.assertRaises(RuntimeError):
            sync_player_summaries(
                players_client=client,
                players_store=failing_store,
                app_store=failing_app_store,
                limit=100,
                batch_size=100,
                flush_size=100,
                wave_size=100,
            )

        self.assertEqual(failing_store.flush_players_batch.call_count, 1)
        failing_app_store.record_run.assert_called_once()
        recorded = failing_app_store.record_run.call_args.args[0]
        self.assertEqual(recorded.status, "failed")
        self.assertIn("BQ quota error", recorded.error_message)


if __name__ == "__main__":
    unittest.main()
