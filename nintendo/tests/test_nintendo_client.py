from __future__ import annotations

import json
import re
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from nintendo_scraper.config import Config
from nintendo_scraper.nintendo_client import (
    ALGOLIA_MAX_HITS_PER_QUERY,
    NintendoClient,
    escape_algolia_value,
    extract_next_build_id,
    join_algolia_filters,
)


def _make_config() -> Config:
    return Config(
        gcp_project="play-vector",
        bq_dataset="nintendo_raw",
        bq_location="US",
        algolia_app_id="U3B6GR4UA3",
        algolia_api_key="test-key",
        algolia_index="store_game_en_us",
        algolia_release_index="store_game_en_us_release_des",
        catalog_flush_size=5000,
        details_flush_size=500,
        algolia_interval_seconds=0.0,
        details_interval_seconds=0.0,
        daily_lookback_days=30,
        timeout_seconds=10,
        max_retries=1,
    )


def _eval_algolia_filter(item: dict, filters: str) -> bool:
    if not filters.strip():
        return True
    # Assert flat-AND grammar compliance: never emit `NOT (`
    if "NOT (" in filters:
        raise AssertionError(f"Invalid Algolia syntax (NOT with group): {filters}")

    for raw_clause in filters.split(" AND "):
        clause = raw_clause.strip()
        if not clause:
            continue
        neg = False
        if clause.startswith("NOT "):
            neg = True
            clause = clause[4:].strip()

        m_num = re.match(r"^([a-zA-Z0-9_.]+)\s*(>=|<=|>|<|=)\s*([0-9.]+)$", clause)
        if m_num:
            field, op, num_s = m_num.groups()
            val = item
            for part in field.split("."):
                val = val.get(part) if isinstance(val, dict) else None
            if val is None:
                matched = False
            else:
                fval = float(val)
                target = float(num_s)
                if op == ">=":
                    matched = fval >= target
                elif op == "<=":
                    matched = fval <= target
                elif op == ">":
                    matched = fval > target
                elif op == "<":
                    matched = fval < target
                else:
                    matched = fval == target
        else:
            m_fac = re.match(r'^([a-zA-Z0-9_.]+):(?:"((?:[^"\\]|\\.)*)"|([^\s]+))$', clause)
            if not m_fac:
                raise AssertionError(f"Unparseable clause: {clause}")
            field, quoted, bare = m_fac.groups()
            target_s = quoted.replace('\\"', '"').replace("\\\\", "\\") if quoted is not None else bare
            val = item.get(field)
            if isinstance(val, list):
                matched = target_s in [str(x) for x in val]
            elif isinstance(val, bool):
                matched = str(val).lower() == target_s.lower()
            elif val is None:
                matched = False
            else:
                matched = str(val) == target_s

        if neg:
            matched = not matched
        if not matched:
            return False
    return True


class TestNintendoClient(unittest.TestCase):
    def test_extract_next_build_id_and_filter_helpers(self) -> None:
        html = '<html><script id="__NEXT_DATA__" type="application/json">{"buildId":"abc123XYZ"}</script></html>'
        self.assertEqual(extract_next_build_id(html), "abc123XYZ")
        with self.assertRaises(ValueError):
            extract_next_build_id("<html>no next data</html>")

        self.assertEqual(join_algolia_filters(["a:1", "", "NOT b:2"]), "a:1 AND NOT b:2")
        self.assertEqual(escape_algolia_value('Pub "A" \\ B'), 'Pub \\"A\\" \\\\ B')

    def test_discover_algolia_daily_stops_after_lookback_cutoff(self) -> None:
        client = NintendoClient(_make_config())
        now = datetime(2026, 12, 23, 18, 0, 0, tzinfo=timezone.utc)

        page0 = {
            "nbPages": 5,
            "hits": [
                {"objectID": "710001", "sku": "710001", "title": "TBA Upcoming", "releaseDate": None},
                {"objectID": "710002", "sku": "710002", "title": "Recent Game", "releaseDate": "2026-12-10T00:00:00Z"},
            ],
        }
        page1 = {
            "nbPages": 5,
            "hits": [
                {"objectID": "710003", "sku": "710003", "title": "Old Game 1", "releaseDate": "2026-10-01T00:00:00Z"},
                {"objectID": "710004", "sku": "710004", "title": "Old Game 2", "releaseDate": "2026-09-15T00:00:00Z"},
            ],
        }
        client.query_algolia = MagicMock(side_effect=[page0, page1])  # type: ignore[method-assign]

        result = client.discover_algolia_daily(lookback_days=30, now=now)
        self.assertEqual(client.query_algolia.call_count, 2)
        self.assertEqual(set(result.keys()), {"710001", "710002", "710003", "710004"})

    def test_discover_algolia_full_losslessly_partitions_above_1000_cap(self) -> None:
        # Build 2,600 synthetic catalog items including congested $4.99 price point,
        # DLCs, Switch 2 titles, fractional cents edge case, and items without priceRange.
        dataset: list[dict] = []
        for i in range(2600):
            is_dlc = i < 1100
            if i < 1500:
                price_range = "$0 - $4.99"
                # Force heavy congestion at 4.99 + varied prices including fractional cent edge case
                final_price = 4.99 if i < 1200 else (1.995 if i == 1200 else round((i % 499) / 100.0, 2))
            elif i < 2550:
                price_range = "$5 - $9.99"
                final_price = 5.0 + ((i % 500) / 100.0)
            else:
                price_range = None
                final_price = None

            dataset.append(
                {
                    "objectID": f"SKU{i:05d}",
                    "sku": f"SKU{i:05d}",
                    "editions": ["DLC"] if is_dlc else ["Digital"],
                    "platform": "Nintendo Switch 2" if i % 5 == 0 else "Nintendo Switch",
                    "priceRange": price_range,
                    "price": {"finalPrice": final_price} if final_price is not None else {},
                    "deals": ["On sale"] if i % 2 == 0 else [],
                    "hasDlc": i % 3 == 0,
                    "contentRatingCode": ["E", "E10", "T", "M"][i % 4],
                    "softwarePublisher": f"Pub_{i % 12}",
                }
            )

        def fake_query(index_name, *, filters="", hits_per_page=1000, page=0, distinct=False, facets=None, attributes_to_retrieve=None):
            matched = [d for d in dataset if _eval_algolia_filter(d, filters)]
            facet_counts: dict[str, dict[str, int]] = {}
            for fname in facets or []:
                counts: dict[str, int] = {}
                for d in matched:
                    v = d.get(fname)
                    if v is not None:
                        counts[str(v)] = counts.get(str(v), 0) + 1
                facet_counts[fname] = counts
            cap = min(hits_per_page, ALGOLIA_MAX_HITS_PER_QUERY)
            return {
                "nbHits": len(matched),
                "hits": matched[:cap],
                "facets": facet_counts,
            }

        client = NintendoClient(_make_config())
        client.query_algolia = MagicMock(side_effect=fake_query)  # type: ignore[method-assign]

        hits, stats = client.discover_algolia_full()
        self.assertEqual(stats["expected_total"], 2600)
        self.assertEqual(stats["overflow_buckets"], 0)
        self.assertEqual(len(hits), 2600)

    def test_fetch_product_next_data_refreshes_stale_build_id_on_404(self) -> None:
        client = NintendoClient(_make_config())
        client._build_id = "old_build"

        resp_404 = MagicMock(status_code=404)
        resp_home = MagicMock(
            status_code=200,
            text='<script id="__NEXT_DATA__">{"buildId":"new_build"}</script>',
        )
        resp_ok = MagicMock(status_code=200)
        resp_ok.json.return_value = {"pageProps": {"initialApolloState": {"Product:{\"sku\":\"1\"}": {"sku": "1"}}}}

        client._request = MagicMock(side_effect=[resp_404, resp_home, resp_ok])  # type: ignore[method-assign]

        result = client.fetch_product_next_data("zelda-switch")
        self.assertIsNotNone(result)
        self.assertEqual(client._build_id, "new_build")
        self.assertEqual(client._request.call_count, 3)

    def test_fetch_product_next_data_returns_none_on_real_404(self) -> None:
        client = NintendoClient(_make_config())
        client._build_id = "same_build"

        resp_404 = MagicMock(status_code=404)
        resp_home = MagicMock(
            status_code=200,
            text='<script id="__NEXT_DATA__">{"buildId":"same_build"}</script>',
        )
        client._request = MagicMock(side_effect=[resp_404, resp_home])  # type: ignore[method-assign]

        result = client.fetch_product_next_data("removed-game-switch")
        self.assertIsNone(result)
        self.assertEqual(client._request.call_count, 2)

    def test_non_retryable_4xx_fails_immediately_without_retries(self) -> None:
        import requests

        client = NintendoClient(_make_config())
        resp_400 = MagicMock(status_code=400)
        resp_400.raise_for_status.side_effect = requests.HTTPError("400 Bad Request", response=resp_400)
        client.session = MagicMock()
        client.session.request.return_value = resp_400

        with self.assertRaises(requests.HTTPError):
            client.query_algolia("store_game_en_us")
        self.assertEqual(client.session.request.call_count, 1)


if __name__ == "__main__":
    unittest.main()
