"""Unit tests for BigQuery owned-games snapshot store and hybrid panel/sweep orchestrator."""

from __future__ import annotations

import io
import sys
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow.parquet as pq
from google.cloud import bigquery

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from steam_scraper.bq_owned_games_store import (
    BigQueryOwnedGamesStore,
    OwnedGamesFlushStats,
    OwnedGamesObservation,
    build_owned_games_state_merge_sql,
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
        g_played = _make_game("76561198000000001", 1245620, playtime_forever=600, last_played=1_798_000_000)
        g_backlog = _make_game("76561198000000001", 570, playtime_forever=0, playtime_2weeks=None, playtime_deck=0, last_played=None)
        g_bad_ts = _make_game("76561198000000001", 440, playtime_forever=10, playtime_deck=0, last_played=99_999_999_999)

        obs_pub = OwnedGamesObservation(
            result=OwnedGamesResult(
                steamid="76561198000000001",
                is_public=True,
                game_count=3,
                games=[g_played, g_backlog, g_bad_ts],
            ),
            snapshot_at=snap_ts,
        )
        obs_priv = OwnedGamesObservation(
            result=OwnedGamesResult(
                steamid="76561198000000002",
                is_public=False,
                game_count=0,
                games=[],
            ),
            snapshot_at=snap_ts,
        )

        snap_tbl = observations_to_snapshots_arrow_table([obs_pub, obs_priv])
        log_tbl = observations_to_sync_log_arrow_table([obs_pub, obs_priv])

        self.assertEqual(snap_tbl.num_rows, 3)
        self.assertEqual(log_tbl.num_rows, 2)

        snap_rows = {r["appid"]: r for r in snap_tbl.to_pylist()}
        self.assertEqual(snap_rows[1245620]["dt"], date(2026, 12, 29))
        self.assertEqual(snap_rows[1245620]["playtime_deck_forever"], 15)
        self.assertEqual(snap_rows[570]["playtime_forever"], 0)
        self.assertIsNone(snap_rows[440]["rtime_last_played"])

        log_rows = {r["steamid"]: r for r in log_tbl.to_pylist()}
        self.assertTrue(log_rows["76561198000000001"]["is_public"])
        self.assertEqual(log_rows["76561198000000001"]["game_count"], 3)
        self.assertEqual(
            log_rows["76561198000000001"]["last_played_at"],
            datetime.fromtimestamp(1_798_000_000, tz=timezone.utc),
        )
        self.assertFalse(log_rows["76561198000000002"]["is_public"])
        self.assertIsNone(log_rows["76561198000000002"]["last_played_at"])

        for tbl in (snap_tbl, log_tbl):
            buf = io.BytesIO()
            pq.write_table(tbl, buf, compression="snappy")
            buf.seek(0)
            self.assertEqual(pq.read_table(buf).num_rows, tbl.num_rows)

    def test_ensure_tables_uses_day_partitioning_and_checks_expiration(self) -> None:
        mock_bq = MagicMock()
        ok_tbl = MagicMock()
        ok_tbl.time_partitioning.expiration_ms = None
        mock_bq.get_table.return_value = ok_tbl

        store = BigQueryOwnedGamesStore(project_id="p", dataset="d", client=mock_bq)
        store.ensure_tables()

        created_datasets = [call.args[0].dataset_id for call in mock_bq.create_dataset.call_args_list]
        self.assertEqual(created_datasets, ["d", "steam_staging"])
        created = {call.args[0].table_id: call.args[0] for call in mock_bq.create_table.call_args_list}
        self.assertEqual(created["steam_player_games_state_staging"].dataset_id, "steam_staging")
        self.assertEqual(
            created["steam_player_games_snapshots"].time_partitioning.type_,
            bigquery.TimePartitioningType.DAY,
        )
        self.assertEqual(created["steam_player_games_snapshots"].time_partitioning.field, "dt")
        self.assertEqual(created["steam_player_games_snapshots"].clustering_fields, ["steamid", "appid"])
        self.assertEqual(
            created["steam_player_games_sync_log"].time_partitioning.type_,
            bigquery.TimePartitioningType.DAY,
        )
        self.assertEqual(created["steam_player_games_sync_log"].clustering_fields, ["steamid"])

        bad_tbl = MagicMock()
        bad_tbl.time_partitioning.expiration_ms = 5_184_000_000
        mock_bq.get_table.return_value = bad_tbl
        with self.assertRaises(RuntimeError):
            store.ensure_tables()

    def test_flush_appends_snapshots_and_log_and_bucket_prunes_state_merge(self) -> None:
        mock_bq = MagicMock()
        merge_job = MagicMock()
        merge_job.num_dml_affected_rows = 2
        mock_bq.query.return_value = merge_job

        store = BigQueryOwnedGamesStore(project_id="p", dataset="d", client=mock_bq)
        snap_ts = datetime(2026, 12, 29, 3, 0, 0, tzinfo=timezone.utc)
        obs1 = OwnedGamesObservation(
            result=OwnedGamesResult("76561198000000001", True, 1, [_make_game("76561198000000001", 730)]),
            snapshot_at=snap_ts,
        )
        obs2 = OwnedGamesObservation(
            result=OwnedGamesResult("76561198000000002", False, 0, []),
            snapshot_at=snap_ts,
        )

        stats = store.flush_owned_games_batch([obs1, obs2])

        self.assertEqual(stats.players_flushed, 2)
        self.assertEqual(stats.public_players, 1)
        self.assertEqual(stats.private_players, 1)
        self.assertEqual(stats.game_rows_appended, 1)
        self.assertEqual(stats.buckets_touched, 2)
        self.assertEqual(stats.sync_state_updated, 2)

        loads = [(call.args[1], call.kwargs["job_config"].write_disposition) for call in mock_bq.load_table_from_file.call_args_list]
        self.assertEqual(
            loads,
            [
                ("p.d.steam_player_games_snapshots", bigquery.WriteDisposition.WRITE_APPEND),
                ("p.d.steam_player_games_sync_log", bigquery.WriteDisposition.WRITE_APPEND),
                ("p.steam_staging.steam_player_games_state_staging", bigquery.WriteDisposition.WRITE_TRUNCATE),
            ],
        )
        sql = mock_bq.query.call_args.args[0]
        self.assertIn("MERGE `p.d.player_sync_state`", sql)
        self.assertIn("T.steamid_bucket IN (1, 2)", sql)
        self.assertIn("COALESCE(S.last_played_at, T.last_played_at)", sql)

    def test_state_merge_sql_omits_in_clause_when_over_200_buckets(self) -> None:
        sql = build_owned_games_state_merge_sql("p.d.state", "p.d.stg", buckets=list(range(250)))
        self.assertNotIn("IN (", sql)

    def test_fetch_panel_applies_active_days_only_to_initial_enrollment(self) -> None:
        mock_bq = MagicMock()
        mock_bq.query.return_value.result.return_value = [{"steamid": "76561198000000001"}]
        store = BigQueryOwnedGamesStore(project_id="p", dataset="d", client=mock_bq)

        ids = store.fetch_panel_player_ids(bucket_min=0, bucket_max=49, active_days=90, refresh_stale_days=14)
        self.assertEqual(ids, ["76561198000000001"])
        sql = mock_bq.query.call_args.args[0]
        self.assertIn(
            "((owned_games_synced_at IS NULL AND last_review_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @active_days DAY)) OR (owned_games_public = TRUE AND owned_games_synced_at < TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL @refresh_stale_days DAY)))",
            sql,
        )

    def test_hybrid_both_mode_runs_panel_then_sweep_and_flushes_on_row_threshold(self) -> None:
        fixed_now = datetime(2026, 12, 29, 3, 0, 0, tzinfo=timezone.utc)
        client = MagicMock()
        client.fetch_owned_games.side_effect = [
            OwnedGamesResult("76561198000000001", True, 2, [_make_game("76561198000000001", 10), _make_game("76561198000000001", 20)]),
            OwnedGamesResult("76561198000000002", False, 0, []),
            OwnedGamesResult("76561198000000100", True, 1, [_make_game("76561198000000100", 30)]),
        ]

        store = MagicMock()
        store.fetch_panel_player_ids.return_value = ["76561198000000001", "76561198000000002"]
        store.fetch_sweep_player_ids.return_value = ["76561198000000100"]
        store.flush_owned_games_batch.side_effect = lambda obs: OwnedGamesFlushStats(
            players_flushed=len(obs),
            public_players=sum(1 for o in obs if o.result.is_public),
            private_players=sum(1 for o in obs if not o.result.is_public),
            game_rows_appended=sum(len(o.result.games) for o in obs),
            buckets_touched=1,
            sync_state_updated=len(obs),
        )
        app_store = MagicMock()

        res = sync_player_owned_games(
            players_client=client,
            owned_store=store,
            app_store=app_store,
            mode="both",
            bucket_min=0,
            bucket_max=49,
            flush_players=100,
            flush_rows=2,  # Triggers immediate flush right after player 1 (2 games)
            now_fn=lambda: fixed_now,
        )

        self.assertEqual(res.api_calls, 3)
        self.assertEqual(res.players_processed, 3)
        self.assertEqual(res.public_players, 2)
        self.assertEqual(res.private_players, 1)
        self.assertEqual(res.game_rows_appended, 3)
        self.assertEqual(store.flush_owned_games_batch.call_count, 3)
        recorded = app_store.record_run.call_args[0][0]
        self.assertEqual(recorded.pipeline_name, "player_owned_games")
        self.assertEqual(recorded.status, "success")
        self.assertEqual(recorded.apps_inserted, 3)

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
        app_store = MagicMock()

        res = sync_player_owned_games(
            players_client=client,
            owned_store=store,
            app_store=app_store,
            mode="panel",
            now_fn=lambda: fixed_now,
        )
        self.assertTrue(res.interrupted)
        self.assertEqual(res.game_rows_appended, 1)
        store.flush_owned_games_batch.assert_called_once()
        self.assertEqual(app_store.record_run.call_args[0][0].status, "interrupted")

        # Now verify a failing flush is NOT retried in `finally:`.
        client2 = MagicMock()
        client2.fetch_owned_games.return_value = OwnedGamesResult("76561198000000001", True, 1, [_make_game("76561198000000001", 730)])
        store2 = MagicMock()
        store2.fetch_panel_player_ids.return_value = ["76561198000000001"]
        store2.flush_owned_games_batch.side_effect = RuntimeError("BQ quota error")
        app_store2 = MagicMock()

        with self.assertRaises(RuntimeError):
            sync_player_owned_games(
                players_client=client2,
                owned_store=store2,
                app_store=app_store2,
                mode="panel",
                flush_players=1,
                now_fn=lambda: fixed_now,
            )

        store2.flush_owned_games_batch.assert_called_once()
        self.assertEqual(app_store2.record_run.call_args[0][0].status, "failed")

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
        app_store = MagicMock()

        res = sync_player_owned_games(
            players_client=client,
            owned_store=store,
            app_store=app_store,
            mode="panel",
            cooldown_probe_seconds=300.0,
            max_cooldown_probes=5,
            now_fn=lambda: fixed_now,
            clock_fn=lambda: clock[0],
            sleep_fn=fake_sleep,
        )

        self.assertEqual(res.players_processed, 2)
        self.assertEqual(res.game_rows_appended, 2)
        self.assertEqual(sleeps, [300.0, 300.0])
        client.fetch_player_summaries.assert_called_once_with(["76561198000000002"], batch_size=1)
        # Flushed once on 429 before sleeping + once at end of wave.
        self.assertEqual(store.flush_owned_games_batch.call_count, 2)
        self.assertEqual(app_store.record_run.call_args[0][0].status, "success")


if __name__ == "__main__":
    unittest.main()
