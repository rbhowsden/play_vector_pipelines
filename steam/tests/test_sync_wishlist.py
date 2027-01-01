"""Unit tests for keyless Steam wishlist client, BigQuery store, and staircase sync runner."""

from __future__ import annotations

import io
import json
import sys
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow.parquet as pq
from google.cloud import bigquery

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from steam_scraper.bq_wishlist_store import (  # noqa: E402
    BigQueryWishlistStore,
    WishlistFlushStats,
    WishlistObservation,
    build_wishlist_state_merge_sql,
    observations_to_wishlist_snapshots_arrow_table,
    observations_to_wishlist_sync_log_arrow_table,
)
from steam_scraper.http_client import SteamApiError, SteamHttpClient  # noqa: E402
from steam_scraper.sync_wishlist import StaircasePacer, sync_player_wishlists  # noqa: E402
from steam_scraper.wishlist import (  # noqa: E402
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


class TestWishlistClient(unittest.TestCase):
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
        self.assertEqual(r_items.eresult, ERESULT_OK)
        self.assertEqual(r_items.item_count, 1)
        self.assertEqual(r_items.items[0].appid, 1145360)
        self.assertEqual(r_items.items[0].priority, 2)
        self.assertEqual(r_items.items[0].date_added_unix, 1725488076)

        # Ensure keyless: no `key` query param passed.
        sent_params = session.get.call_args_list[0].kwargs["params"]
        self.assertNotIn("key", sent_params)

        r_empty_public = client.fetch_wishlist("76561198000000002")
        self.assertTrue(r_empty_public.is_public)
        self.assertEqual(r_empty_public.eresult, ERESULT_OK)
        self.assertEqual(r_empty_public.item_count, 0)
        self.assertEqual(r_empty_public.items, [])

        r_private = client.fetch_wishlist("76561198000000003")
        self.assertFalse(r_private.is_public)
        self.assertEqual(r_private.eresult, ERESULT_ACCESS_DENIED)
        self.assertEqual(r_private.item_count, 0)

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

        # HTTP 429 fails immediately without inner retries when retry_on_429=False.
        with self.assertRaises(SteamApiError) as ctx1:
            client.fetch_wishlist("76561198000000001")
        self.assertEqual(ctx1.exception.status_code, 429)
        self.assertEqual(session.get.call_count, 1)

        # HTTP 200 with X-eresult=84 also raises 429.
        with self.assertRaises(SteamApiError) as ctx2:
            client.fetch_wishlist("76561198000000002")
        self.assertEqual(ctx2.exception.status_code, 429)

        # Empty body with missing X-eresult must raise instead of misclassifying as private.
        with self.assertRaises(SteamApiError):
            client.fetch_wishlist("76561198000000003")

    def test_scope_probe_keyless(self) -> None:
        session = MagicMock()
        session.headers = {}
        session.get.side_effect = [
            _mock_response(200, {"response": {"ranks": []}}, {"X-eresult": "1"}),
            _mock_response(429, {}, {"X-eresult": "84"}),
        ]
        http = SteamHttpClient(api_key=None, min_interval_seconds=0.0, retry_on_429=False, session=session)
        client = WishlistClient(http)

        self.assertEqual(client.probe_scope_keyless(), 200)
        self.assertEqual(client.probe_scope_keyless(), 429)


class TestWishlistStore(unittest.TestCase):
    def test_arrow_tables_preserve_empty_public_in_log_and_clamp_bad_ts(self) -> None:
        snap_ts = datetime(2026, 12, 31, 23, 0, 0, tzinfo=timezone.utc)
        obs_pub = WishlistObservation(
            result=WishlistResult(
                steamid="76561198000000001",
                is_public=True,
                eresult=ERESULT_OK,
                item_count=2,
                items=[
                    WishlistItemRecord("76561198000000001", 1145360, 1, 1_725_488_076),
                    WishlistItemRecord("76561198000000001", 570, 0, 99_999_999_999),
                ],
            ),
            snapshot_at=snap_ts,
        )
        obs_empty = WishlistObservation(
            result=WishlistResult("76561198000000002", True, ERESULT_OK, 0, []),
            snapshot_at=snap_ts,
        )
        obs_priv = WishlistObservation(
            result=WishlistResult("76561198000000003", False, ERESULT_ACCESS_DENIED, 0, []),
            snapshot_at=snap_ts,
        )

        snap_tbl = observations_to_wishlist_snapshots_arrow_table([obs_pub, obs_empty, obs_priv])
        log_tbl = observations_to_wishlist_sync_log_arrow_table([obs_pub, obs_empty, obs_priv])

        self.assertEqual(snap_tbl.num_rows, 2)
        self.assertEqual(log_tbl.num_rows, 3)

        snap_rows = {r["appid"]: r for r in snap_tbl.to_pylist()}
        self.assertEqual(snap_rows[1145360]["dt"], date(2026, 12, 31))
        self.assertEqual(snap_rows[1145360]["priority"], 1)
        self.assertIsNotNone(snap_rows[1145360]["date_added"])
        self.assertIsNone(snap_rows[570]["date_added"])

        log_rows = {r["steamid"]: r for r in log_tbl.to_pylist()}
        self.assertTrue(log_rows["76561198000000002"]["is_public"])
        self.assertEqual(log_rows["76561198000000002"]["eresult"], 1)
        self.assertEqual(log_rows["76561198000000002"]["item_count"], 0)
        self.assertFalse(log_rows["76561198000000003"]["is_public"])
        self.assertEqual(log_rows["76561198000000003"]["eresult"], 15)

        for tbl in (snap_tbl, log_tbl):
            buf = io.BytesIO()
            pq.write_table(tbl, buf, compression="snappy")
            buf.seek(0)
            self.assertEqual(pq.read_table(buf).num_rows, tbl.num_rows)

    def test_state_merge_sql_sets_public_flags_without_touching_owned_games_synced_at(self) -> None:
        sql = build_wishlist_state_merge_sql("p.d.player_sync_state", "p.d.stg", buckets=[1, 2])
        self.assertIn("T.steamid_bucket IN (1, 2)", sql)
        self.assertIn("found_in_api = IF(S.is_public, TRUE, T.found_in_api)", sql)
        self.assertIn("is_profile_public = IF(S.is_public, TRUE, T.is_profile_public)", sql)
        self.assertIn("owned_games_public = S.is_public", sql)
        self.assertIn("wishlist_synced_at = S.snapshot_at", sql)

        # Ensure WHEN MATCHED UPDATE does not overwrite owned_games_synced_at.
        matched_section = sql.split("WHEN NOT MATCHED")[0]
        self.assertNotIn("owned_games_synced_at", matched_section)

    def test_ensure_tables_creates_tables_and_adds_wishlist_synced_at_column(self) -> None:
        mock_bq = MagicMock()
        ok_tbl = MagicMock()
        ok_tbl.time_partitioning.expiration_ms = None
        mock_bq.get_table.return_value = ok_tbl

        store = BigQueryWishlistStore(project_id="p", dataset="d", client=mock_bq)
        store.ensure_tables()

        created_datasets = [call.args[0].dataset_id for call in mock_bq.create_dataset.call_args_list]
        self.assertEqual(created_datasets, ["d", "steam_staging"])
        created = {call.args[0].table_id: call.args[0] for call in mock_bq.create_table.call_args_list}
        self.assertEqual(created["steam_player_wishlists_state_staging"].dataset_id, "steam_staging")
        self.assertEqual(
            created["steam_player_wishlists_snapshots"].time_partitioning.type_,
            bigquery.TimePartitioningType.DAY,
        )
        self.assertEqual(
            created["steam_player_wishlists_snapshots"].clustering_fields,
            ["steamid", "appid"],
        )
        self.assertEqual(
            created["steam_player_wishlists_sync_log"].clustering_fields,
            ["steamid"],
        )
        alter_sql = mock_bq.query.call_args.args[0]
        self.assertIn("ADD COLUMN IF NOT EXISTS wishlist_synced_at TIMESTAMP", alter_sql)

    def test_flush_appends_tables_and_merges_state(self) -> None:
        mock_bq = MagicMock()
        merge_job = MagicMock()
        merge_job.num_dml_affected_rows = 2
        mock_bq.query.return_value = merge_job

        store = BigQueryWishlistStore(project_id="p", dataset="d", client=mock_bq)
        snap_ts = datetime(2026, 12, 31, 23, 0, 0, tzinfo=timezone.utc)
        obs1 = WishlistObservation(
            WishlistResult(
                "76561198000000001",
                True,
                ERESULT_OK,
                1,
                [WishlistItemRecord("76561198000000001", 730, 0, 1700000000)],
            ),
            snap_ts,
        )
        obs2 = WishlistObservation(
            WishlistResult("76561198000000002", True, ERESULT_OK, 0, []),
            snap_ts,
        )
        stats = store.flush_wishlist_batch([obs1, obs2])
        self.assertEqual(stats.players_flushed, 2)
        self.assertEqual(stats.public_players, 2)
        self.assertEqual(stats.public_empty_players, 1)
        self.assertEqual(stats.private_players, 0)
        self.assertEqual(stats.item_rows_appended, 1)
        self.assertEqual(stats.buckets_touched, 2)
        self.assertEqual(stats.sync_state_updated, 2)


class TestStaircasePacerAndSync(unittest.TestCase):
    def test_staircase_promotes_then_backs_off_to_last_clean_on_429(self) -> None:
        pacer = StaircasePacer(
            intervals=[3.0, 2.0, 1.0],
            step_seconds=600.0,
            start_clock=0.0,
        )
        self.assertEqual(pacer.phase, "ramp")
        self.assertEqual(pacer.current_interval, 3.0)

        # Before 600s -> no promotion
        promoted, _, _ = pacer.record_success(300.0)
        self.assertFalse(promoted)
        self.assertEqual(pacer.current_interval, 3.0)

        # At 600s -> promote 3.0 -> 2.0, last_clean=3.0
        promoted, old_i, new_i = pacer.record_success(600.0)
        self.assertTrue(promoted)
        self.assertEqual((old_i, new_i), (3.0, 2.0))
        self.assertEqual(pacer.last_clean_interval, 3.0)

        # At 1200s -> promote 2.0 -> 1.0, last_clean=2.0
        promoted, old_i, new_i = pacer.record_success(1200.0)
        self.assertTrue(promoted)
        self.assertEqual((old_i, new_i), (2.0, 1.0))
        self.assertEqual(pacer.last_clean_interval, 2.0)

        # Hit 429 at 1.0s -> back off to last_clean (2.0s) and lock into cruise
        new_phase, old_i, new_i = pacer.on_rate_limit(1300.0)
        self.assertEqual(new_phase, "cruise")
        self.assertEqual(old_i, 1.0)
        self.assertEqual(new_i, 2.0)

        # Subsequent 429 in cruise -> back off further (* 1.35 -> 2.7s)
        new_phase, old_i, new_i = pacer.on_rate_limit(2000.0)
        self.assertEqual(new_phase, "cruise")
        self.assertEqual(old_i, 2.0)
        self.assertEqual(new_i, 2.7)

    def test_sync_staircase_429_flushes_probes_widens_cooldown_and_writes_telemetry(self) -> None:
        fixed_now = datetime(2026, 12, 31, 23, 30, 0, tzinfo=timezone.utc)
        clock = [0.0]
        sleeps: list[float] = []

        def fake_sleep(sec: float) -> None:
            sleeps.append(sec)
            clock[0] += sec

        client = MagicMock()
        client._http = MagicMock()

        def fake_fetch(sid: str) -> WishlistResult:
            clock[0] += 600.0  # Advance 10 min per call so step 1 promotes cleanly
            return side_effects.pop(0) if not isinstance(side_effects[0], Exception) else (_raise(side_effects.pop(0)))

        def _raise(exc: Exception) -> WishlistResult:
            raise exc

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
        client.fetch_wishlist.side_effect = fake_fetch
        client.probe_scope_keyless.return_value = 200

        store = MagicMock()
        store.fetch_panel_player_ids.return_value = ["76561198000000001", "76561198000000002"]
        store.flush_wishlist_batch.side_effect = lambda obs: WishlistFlushStats(
            players_flushed=len(obs),
            public_players=sum(1 for o in obs if o.result.is_public),
            public_empty_players=sum(1 for o in obs if o.result.is_public and o.result.item_count == 0),
            private_players=sum(1 for o in obs if not o.result.is_public),
            item_rows_appended=sum(len(o.result.items) for o in obs),
            buckets_touched=1,
            sync_state_updated=len(obs),
        )
        app_store = MagicMock()

        with tempfile.TemporaryDirectory() as tmpdir:
            telemetry_path = Path(tmpdir) / "telemetry.jsonl"
            res = sync_player_wishlists(
                wishlist_client=client,
                wishlist_store=store,
                app_store=app_store,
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
        self.assertEqual(res.public_players, 2)
        self.assertEqual(res.public_empty_players, 1)
        self.assertEqual(res.rate_limit_hits, 1)
        self.assertEqual(res.final_phase, "cruise")
        self.assertEqual(res.final_interval_seconds, 3.0)
        self.assertEqual(res.last_clean_interval_seconds, 3.0)
        self.assertEqual(sleeps, [300.0, 600.0])
        client.probe_scope_keyless.assert_called_once()
        self.assertIn("step_promoted", events)
        self.assertIn("rate_limit_wall", events)
        self.assertIn("cooldown_recovered", events)
        self.assertIn("run_summary", events)


if __name__ == "__main__":
    unittest.main()
