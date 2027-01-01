"""Unit tests for player profile hashing, Arrow sanitization, and interrupt/error safety."""

from __future__ import annotations

import unittest
from datetime import datetime, timezone
from unittest.mock import MagicMock

from steam_scraper.bq_players_store import (
    PlayersFlushStats,
    players_to_arrow_table,
    snapshot_for_missing_player,
    snapshot_from_summary,
)
from steam_scraper.players import PlayerSummaryRecord
from steam_scraper.sync_players import sync_player_summaries


def _make_summary(
    steamid: str,
    *,
    vis: int = 3,
    persona_name: str = "Player",
    persona_state: int = 1,
    last_logoff_unix: int = 1700000000,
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
        loc_country_code="US",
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

    def test_arrow_table_dedupes_sanitizes_surrogates_and_clamps_timestamps(self) -> None:
        now = datetime(2026, 12, 21, 5, 0, tzinfo=timezone.utc)
        weird = PlayerSummaryRecord(
            steamid="100",
            community_visibility_state=1,
            is_profile_public=False,
            profile_state=1,
            persona_name="bad\ud83dsurrogate",
            profile_url="https://steamcommunity.com/profiles/100/",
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
        rows = [
            snapshot_from_summary(_make_summary("100", vis=3)),
            snapshot_from_summary(weird),
            snapshot_for_missing_player("200"),
        ]
        table = players_to_arrow_table(rows, synced_at=now)
        self.assertEqual(table.num_rows, 2)
        by_id = {row["steamid"]: row for row in table.to_pylist()}
        self.assertEqual(by_id["100"]["persona_name"], "bad?surrogate")
        self.assertEqual(by_id["100"]["real_name"], "real?name")
        self.assertIsNone(by_id["100"]["time_created"])
        self.assertIsNone(by_id["100"]["last_logoff"])
        self.assertFalse(by_id["200"]["found_in_api"])

    def test_interrupt_flushes_and_failed_flush_does_not_double_flush(self) -> None:
        ids = [str(i) for i in range(1, 251)]
        client = MagicMock()

        def _fake_fetch(batch: list[str], *, batch_size: int = 100) -> list[PlayerSummaryRecord]:
            if batch[0] == "201":
                raise KeyboardInterrupt()
            return [_make_summary(sid, vis=3 if int(sid) % 2 == 0 else 1) for sid in batch[:-1]]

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
        run_log = MagicMock()

        result = sync_player_summaries(
            players_client=client,
            players_store=store,
            run_log=run_log,
            limit=250,
            batch_size=100,
            flush_size=150,
        )
        self.assertTrue(result.interrupted)
        self.assertEqual(result.players_processed, 200)
        self.assertEqual(result.missing_players, 2)
        self.assertEqual(store.flush_players_batch.call_count, 1)
        self.assertEqual(run_log.record_run.call_args.args[0].status, "INTERRUPTED")

        # Failing flush must NOT be retried in `finally:`.
        failing_client = MagicMock()
        failing_client.fetch_player_summaries.side_effect = lambda batch, *, batch_size=100: [
            _make_summary(sid, vis=3) for sid in batch
        ]
        failing_store = MagicMock()
        failing_store.fetch_unsynced_player_ids.return_value = [str(i) for i in range(1, 101)]
        failing_store.flush_players_batch.side_effect = RuntimeError("BQ quota error")
        failing_run_log = MagicMock()

        with self.assertRaises(RuntimeError):
            sync_player_summaries(
                players_client=failing_client,
                players_store=failing_store,
                run_log=failing_run_log,
                limit=100,
                batch_size=100,
                flush_size=100,
                wave_size=100,
            )

        self.assertEqual(failing_store.flush_players_batch.call_count, 1)
        self.assertEqual(failing_run_log.record_run.call_args.args[0].status, "FAILED")


if __name__ == "__main__":
    unittest.main()
