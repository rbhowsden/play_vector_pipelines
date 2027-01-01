"""Unit tests for owned-games Parquet serialization, expiration guard, and 429/interrupt handling."""

from __future__ import annotations

import io
import unittest
from datetime import date, datetime, timezone
from unittest.mock import MagicMock

import pyarrow.parquet as pq

from steam_scraper.bq_owned_games_store import (
    BigQueryOwnedGamesStore,
    OwnedGamesFlushStats,
    OwnedGamesObservation,
    observations_to_snapshots_arrow_table,
    observations_to_sync_log_arrow_table,
)
from steam_scraper.http_client import SteamApiError
from steam_scraper.players import OwnedGameRecord, OwnedGamesResult
from steam_scraper.sync_owned_games import sync_player_owned_games


def _make_game(
    steamid: str,
    appid: int,
    *,
    playtime_forever: int = 120,
    playtime_2weeks: int | None = 30,
    playtime_deck: int = 15,
    last_played: int | None = 1_798_000_000,
) -> OwnedGameRecord:
    return OwnedGameRecord(
        steamid=steamid,
        appid=appid,
        playtime_forever=playtime_forever,
        playtime_2weeks=playtime_2weeks,
        playtime_windows_forever=playtime_forever - playtime_deck,
        playtime_mac_forever=0,
        playtime_linux_forever=0,
        playtime_deck_forever=playtime_deck,
        rtime_last_played_unix=last_played,
        playtime_disconnected=0,
    )


class TestOwnedGamesStoreAndSync(unittest.TestCase):
    def test_arrow_tables_keep_unplayed_games_clamp_bad_ts_and_log_private(self) -> None:
        snap_ts = datetime(2026, 12, 29, 3, 0, 0, tzinfo=timezone.utc)
        obs_pub = OwnedGamesObservation(
            result=OwnedGamesResult(
                steamid="76561198000000001",
                is_public=True,
                game_count=3,
                games=[
                    _make_game("76561198000000001", 1245620, playtime_forever=600, last_played=1_798_000_000),
                    _make_game("76561198000000001", 570, playtime_forever=0, playtime_2weeks=None, playtime_deck=0, last_played=None),
                    _make_game("76561198000000001", 440, playtime_forever=10, playtime_deck=0, last_played=99_999_999_999),
                ],
            ),
            snapshot_at=snap_ts,
        )
        obs_priv = OwnedGamesObservation(
            result=OwnedGamesResult("76561198000000002", False, 0, []),
            snapshot_at=snap_ts,
        )

        snap_tbl = observations_to_snapshots_arrow_table([obs_pub, obs_priv])
        log_tbl = observations_to_sync_log_arrow_table([obs_pub, obs_priv])

        self.assertEqual(snap_tbl.num_rows, 3)
        self.assertEqual(log_tbl.num_rows, 2)

        snap_rows = {r["appid"]: r for r in snap_tbl.to_pylist()}
        self.assertEqual(snap_rows[1245620]["dt"], date(2026, 12, 29))
        self.assertEqual(snap_rows[570]["playtime_forever"], 0)
        self.assertIsNone(snap_rows[440]["rtime_last_played"])

        log_rows = {r["steamid"]: r for r in log_tbl.to_pylist()}
        self.assertEqual(
            log_rows["76561198000000001"]["last_played_at"],
            datetime.fromtimestamp(1_798_000_000, tz=timezone.utc),
        )
        self.assertFalse(log_rows["76561198000000002"]["is_public"])

        for tbl in (snap_tbl, log_tbl):
            buf = io.BytesIO()
            pq.write_table(tbl, buf, compression="snappy")
            buf.seek(0)
            self.assertEqual(pq.read_table(buf).num_rows, tbl.num_rows)

    def test_ensure_tables_rejects_partition_expiration(self) -> None:
        mock_bq = MagicMock()
        bad_tbl = MagicMock()
        bad_tbl.time_partitioning.expiration_ms = 5_184_000_000
        mock_bq.get_table.return_value = bad_tbl

        store = BigQueryOwnedGamesStore(project_id="p", dataset="d", client=mock_bq)
        with self.assertRaises(RuntimeError):
            store.ensure_tables()

    def test_interrupt_flushes_cleanly_and_failed_flush_does_not_double_flush(self) -> None:
        fixed_now = datetime(2026, 12, 29, 3, 0, 0, tzinfo=timezone.utc)
        client = MagicMock()
        client.fetch_owned_games.side_effect = [
            OwnedGamesResult("76561198000000001", True, 1, [_make_game("76561198000000001", 730)]),
            KeyboardInterrupt(),
        ]
        store = MagicMock()
        store.fetch_panel_player_ids.return_value = ["76561198000000001", "76561198000000002"]
        store.flush_owned_games_batch.return_value = OwnedGamesFlushStats(1, 1, 0, 1, 1, 1)
        run_log = MagicMock()

        res = sync_player_owned_games(
            players_client=client,
            owned_store=store,
            run_log=run_log,
            mode="panel",
            now_fn=lambda: fixed_now,
        )
        self.assertTrue(res.interrupted)
        self.assertEqual(res.game_rows_appended, 1)
        store.flush_owned_games_batch.assert_called_once()
        self.assertEqual(run_log.record_run.call_args[0][0].status, "INTERRUPTED")

        # Failing flush must NOT be retried in `finally:`.
        client2 = MagicMock()
        client2.fetch_owned_games.return_value = OwnedGamesResult(
            "76561198000000001", True, 1, [_make_game("76561198000000001", 730)]
        )
        store2 = MagicMock()
        store2.fetch_panel_player_ids.return_value = ["76561198000000001"]
        store2.flush_owned_games_batch.side_effect = RuntimeError("BQ quota error")
        run_log2 = MagicMock()

        with self.assertRaises(RuntimeError):
            sync_player_owned_games(
                players_client=client2,
                owned_store=store2,
                run_log=run_log2,
                mode="panel",
                flush_players=1,
                now_fn=lambda: fixed_now,
            )

        store2.flush_owned_games_batch.assert_called_once()
        self.assertEqual(run_log2.record_run.call_args[0][0].status, "FAILED")

    def test_hard_429_flushes_probes_scope_sleeps_and_recovers(self) -> None:
        fixed_now = datetime(2026, 12, 29, 16, 0, 0, tzinfo=timezone.utc)
        clock = [0.0]
        sleeps: list[float] = []

        def fake_sleep(sec: float) -> None:
            sleeps.append(sec)
            clock[0] += sec

        client = MagicMock()
        client.fetch_owned_games.side_effect = [
            OwnedGamesResult("76561198000000001", True, 1, [_make_game("76561198000000001", 730)]),
            SteamApiError("429 wall", status_code=429),
            SteamApiError("429 still locked", status_code=429),
            OwnedGamesResult("76561198000000002", True, 1, [_make_game("76561198000000002", 570)]),
        ]
        client.fetch_player_summaries.return_value = []

        store = MagicMock()
        store.fetch_panel_player_ids.return_value = ["76561198000000001", "76561198000000002"]
        store.flush_owned_games_batch.side_effect = lambda obs: OwnedGamesFlushStats(
            len(obs), len(obs), 0, sum(len(o.result.games) for o in obs), 1, len(obs)
        )
        run_log = MagicMock()

        res = sync_player_owned_games(
            players_client=client,
            owned_store=store,
            run_log=run_log,
            mode="panel",
            cooldown_probe_seconds=300.0,
            max_cooldown_probes=5,
            now_fn=lambda: fixed_now,
            clock_fn=lambda: clock[0],
            sleep_fn=fake_sleep,
        )

        self.assertEqual(res.players_processed, 2)
        self.assertEqual(sleeps, [300.0, 300.0])
        client.fetch_player_summaries.assert_called_once_with(["76561198000000002"], batch_size=1)
        self.assertEqual(store.flush_owned_games_batch.call_count, 2)
        self.assertEqual(run_log.record_run.call_args[0][0].status, "SUCCESS")


if __name__ == "__main__":
    unittest.main()
