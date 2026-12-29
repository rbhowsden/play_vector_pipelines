from __future__ import annotations

import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from epic_scraper.config import Config
from epic_scraper.epic_client import (
    EpicClient,
    build_initial_date_buckets,
    build_sandbox_batch_query,
    dt_to_ms,
    extract_storefront_rankings,
    format_effective_date_range,
)


def _make_config(**overrides: Any) -> Config:
    base = dict(
        gcp_project="play-vector",
        bq_dataset="epic_raw",
        bq_location="US",
        country="US",
        locale="en-US",
        page_size=2,
        max_bucket_size=4,
        catalog_flush_size=100,
        details_batch_size=4,
        details_flush_size=100,
        request_interval_seconds=0.0,
        daily_lookback_days=30,
        daily_max_pages=10,
        timeout_seconds=10,
        max_retries=1,
    )
    base.update(overrides)
    return Config(**base)


class TestEpicClient(unittest.TestCase):
    def test_initial_date_buckets_are_contiguous_and_disjoint(self) -> None:
        now = datetime(2026, 12, 24, 0, 0, 0, tzinfo=timezone.utc)
        buckets = build_initial_date_buckets(now)
        self.assertIsNone(buckets[0][0])
        self.assertIsNone(buckets[-1][1])
        for prev, curr in zip(buckets, buckets[1:]):
            self.assertIsNotNone(prev[1])
            self.assertIsNotNone(curr[0])
            self.assertEqual(prev[1] + 1, curr[0])

    def test_format_effective_date_range(self) -> None:
        t1 = dt_to_ms(datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc))
        t2 = dt_to_ms(datetime(2025, 12, 31, 23, 59, 59, 999000, tzinfo=timezone.utc))
        self.assertEqual(format_effective_date_range(None, t2), "[,2025-12-31T23:59:59.999Z]")
        self.assertEqual(format_effective_date_range(t1, None), "[2025-01-01T00:00:00.000Z,]")
        self.assertEqual(
            format_effective_date_range(t1, t2),
            "[2025-01-01T00:00:00.000Z,2025-12-31T23:59:59.999Z]",
        )

    def test_build_sandbox_batch_query_contains_all_aliases(self) -> None:
        q = build_sandbox_batch_query(["ns_a", "ns_b"], locale="en-US")
        self.assertEqual(q.count("{"), q.count("}"))
        self.assertIn('r0: getProductResult(sandboxId: "ns_a"', q)
        self.assertIn('a1: productAchievementsRecordBySandbox(sandboxId: "ns_b"', q)
        self.assertIn('p1: sandbox(sandboxId: "ns_b")', q)

    def test_extract_storefront_rankings_flattens_submodules(self) -> None:
        payload = {
            "data": {
                "Storefront": {
                    "storefrontModulesPaginated": {
                        "modules": [
                            {
                                "id": "games-on-sale",
                                "type": "group",
                                "title": "Featured Discounts",
                                "offers": [{"id": "o1", "namespace": "n1"}],
                            },
                            {
                                "id": "module-top-lists-2",
                                "type": "subModules",
                                "modules": [
                                    {
                                        "id": "module-content/list-top-sellers",
                                        "type": "group",
                                        "title": "Top Sellers",
                                        "offers": [
                                            {"id": "o1", "namespace": "n1"},
                                            {"id": "o2", "namespace": "n2"},
                                        ],
                                    },
                                    {
                                        "id": "module-content/most-played",
                                        "type": "group",
                                        "title": "Most Played",
                                        "offers": [{"id": "o2", "namespace": "n2"}],
                                    },
                                ],
                            },
                        ]
                    }
                }
            }
        }
        ranks = extract_storefront_rankings(payload)
        self.assertEqual(ranks["o1"]["top_sellers_rank"], 1)
        self.assertTrue(ranks["o1"]["is_featured_discount"])
        self.assertIsNone(ranks["o1"]["most_played_rank"])
        self.assertEqual(ranks["o2"]["top_sellers_rank"], 2)
        self.assertEqual(ranks["o2"]["most_played_rank"], 1)

    def test_discover_catalog_full_bisects_oversized_bucket(self) -> None:
        # 6 synthetic offers all in 2025 with max_bucket_size=4 -> must bisect 2025 into two halves
        offers = [
            {
                "id": f"offer-{i}",
                "namespace": f"ns-{i}",
                "effectiveDate": f"2025-0{i + 1}-15T00:00:00.000Z",
                "title": f"Game {i}",
            }
            for i in range(6)
        ]

        def parse_range(expr: str | None) -> tuple[str | None, str | None]:
            if not expr:
                return None, None
            inner = expr.strip("[]")
            left, right = inner.split(",", 1)
            return (left or None), (right or None)

        def fake_search_page(
            *,
            start: int = 0,
            count: int | None = None,
            effective_date: str | None = None,
            price_range: str | None = None,
            **_: Any,
        ) -> tuple[list[dict[str, Any]], int]:
            lo, hi = parse_range(effective_date)
            matched = []
            for o in offers:
                ed = o["effectiveDate"]
                if lo and ed < lo:
                    continue
                if hi and ed > hi:
                    continue
                matched.append(o)
            c = count if count is not None else 2
            return matched[start : start + c], len(matched)

        client = EpicClient(_make_config(page_size=2, max_bucket_size=4))
        client.search_store_page = fake_search_page  # type: ignore[method-assign]

        found, stats = client.discover_catalog_full(
            now=datetime(2026, 12, 24, tzinfo=timezone.utc)
        )
        self.assertEqual(stats["expected_total"], 6)
        self.assertEqual(stats["overflow_buckets"], 0)
        self.assertEqual(len(found), 6)
        self.assertEqual(set(found.keys()), {f"offer-{i}" for i in range(6)})

    def test_fetch_sandboxes_batch_splits_on_error(self) -> None:
        client = EpicClient(_make_config())
        calls: list[str] = []

        def fake_graphql(query: str, variables: Any = None, **_: Any) -> dict[str, Any]:
            calls.append(query)
            if "ns1" in query and "ns2" in query:
                raise RuntimeError("Epic GraphQL error: timeout")
            if "ns1" in query:
                return {
                    "data": {
                        "RatingsPolls": {"r0": {"averageRating": 4.5, "pollResult": []}},
                        "Achievement": {"a0": None},
                        "Product": {"p0": None},
                    }
                }
            return {
                "data": {
                    "RatingsPolls": {"r0": None},
                    "Achievement": {"a0": {"totalAchievements": 12, "totalProductXP": 500}},
                    "Product": {"p0": None},
                }
            }

        client._graphql = fake_graphql  # type: ignore[method-assign]
        res = client.fetch_sandboxes_batch(["ns1", "ns2"])
        self.assertEqual(len(calls), 3)
        self.assertEqual(res["ns1"]["ratings_polls"]["averageRating"], 4.5)
        self.assertEqual(res["ns2"]["achievements"]["totalAchievements"], 12)

    def test_403_raises_clear_error_without_retrying(self) -> None:
        session = MagicMock()
        resp = MagicMock()
        resp.status_code = 403
        resp.headers = {"cf-mitigated": "challenge"}
        session.request.return_value = resp

        client = EpicClient(_make_config(max_retries=2), session=session)
        with self.assertRaises(RuntimeError) as ctx:
            client._request_json("POST", "https://store.epicgames.com/graphql", json_body={})
        self.assertIn("403 Forbidden", str(ctx.exception))
        # Should fail immediately rather than hammering a 403 block
        self.assertEqual(session.request.call_count, 1)


if __name__ == "__main__":
    unittest.main()
