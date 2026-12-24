from __future__ import annotations

import base64
import json
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from xbox_scraper.config import Config
from xbox_scraper.xbox_client import (
    XboxClient,
    decode_continuation_token,
    encode_browse_filters,
)


def _make_config() -> Config:
    return Config(
        gcp_project="play-vector",
        bq_dataset="xbox_raw",
        bq_location="US",
        market="US",
        language="en-US",
        details_batch_size=50,
        details_flush_size=2500,
        request_interval_seconds=0.0,
        daily_lookback_days=30,
        daily_max_pages=10,
        timeout_seconds=10,
        max_retries=1,
    )


def _ct(has_more: bool, skip: int) -> str:
    return base64.b64encode(
        json.dumps({"HasMore": has_more, "SkipCount": skip}).encode("utf-8")
    ).decode("ascii")


class TestXboxClient(unittest.TestCase):
    def test_encode_browse_filters_matches_xbox_web_schema(self) -> None:
        self.assertEqual(encode_browse_filters(None), "e30=")
        self.assertEqual(encode_browse_filters({}), "e30=")

        encoded = encode_browse_filters({"orderby": ["ReleaseDate desc"], "Price": ["OnSale"]})
        decoded = json.loads(base64.b64decode(encoded).decode("utf-8"))
        self.assertEqual(
            decoded,
            {
                "orderby": {"id": "orderby", "choices": [{"id": "ReleaseDate desc"}]},
                "Price": {"id": "Price", "choices": [{"id": "OnSale"}]},
            },
        )

    def test_decode_continuation_token(self) -> None:
        token = _ct(True, 25)
        self.assertEqual(decode_continuation_token(token), {"HasMore": True, "SkipCount": 25})
        self.assertEqual(decode_continuation_token("not-valid-base64!!!"), {})

    def test_discover_daily_stops_after_lookback_cutoff(self) -> None:
        client = XboxClient(_make_config())
        now = datetime(2026, 12, 23, 18, 0, 0, tzinfo=timezone.utc)

        # Page 1: TBA (null releaseDate) + recent release -> continue
        page1 = {
            "channels": {
                "BROWSE_": {
                    "totalItems": 18335,
                    "products": [{"productId": "9P_TBA"}, {"productId": "9P_NEW"}],
                    "encodedCT": _ct(True, 25),
                }
            },
            "productSummaries": [
                {"productId": "9P_TBA", "title": "Upcoming TBA", "releaseDate": None},
                {"productId": "9P_NEW", "title": "Fresh Game", "releaseDate": "2026-12-10T00:00:00Z"},
            ],
        }
        # Page 2: all dates older than 30 days -> stop
        page2 = {
            "channels": {
                "BROWSE_": {
                    "totalItems": 18335,
                    "products": [{"productId": "9P_OLD1"}, {"productId": "9P_OLD2"}],
                    "encodedCT": _ct(True, 50),
                }
            },
            "productSummaries": [
                {"productId": "9P_OLD1", "title": "Old Game 1", "releaseDate": "2026-10-01T00:00:00Z"},
                {"productId": "9P_OLD2", "title": "Old Game 2", "releaseDate": "2026-09-15T00:00:00Z"},
            ],
        }
        client.fetch_browse_page = MagicMock(side_effect=[page1, page2])  # type: ignore[method-assign]

        result = client.discover_browse_products(mode="daily", lookback_days=30, now=now)
        self.assertEqual(client.fetch_browse_page.call_count, 2)
        self.assertEqual(
            result,
            {
                "9P_TBA": "Upcoming TBA",
                "9P_NEW": "Fresh Game",
                "9P_OLD1": "Old Game 1",
                "9P_OLD2": "Old Game 2",
            },
        )

    def test_discover_full_follows_ct_until_has_more_false(self) -> None:
        client = XboxClient(_make_config())
        page1 = {
            "channels": {
                "BROWSE_": {
                    "totalItems": 3,
                    "products": [{"productId": "9P1"}, {"productId": "9P2"}],
                    "encodedCT": _ct(True, 2),
                }
            },
            "productSummaries": [
                {"productId": "9P1", "title": "One"},
                {"productId": "9P2", "title": "Two"},
            ],
        }
        page2 = {
            "channels": {
                "BROWSE_": {
                    "totalItems": 3,
                    "products": [{"productId": "9P2"}, {"productId": "9P3"}],
                    "encodedCT": _ct(False, 3),
                }
            },
            "productSummaries": [
                {"productId": "9P2", "title": "Two"},
                {"productId": "9P3", "title": "Three"},
            ],
        }
        client.fetch_browse_page = MagicMock(side_effect=[page1, page2])  # type: ignore[method-assign]

        result = client.discover_browse_products(mode="full")
        self.assertEqual(client.fetch_browse_page.call_count, 2)
        self.assertEqual(result, {"9P1": "One", "9P2": "Two", "9P3": "Three"})

    def test_fetch_sigl_ids_skips_metadata_header_and_dedupes(self) -> None:
        client = XboxClient(_make_config())
        client._request_json = MagicMock(  # type: ignore[method-assign]
            return_value=[
                {"siglId": "abc", "title": "All Console Games"},
                {"id": "9p4nv23q6qc2"},
                {"id": "9P4NV23Q6QC2"},
                {"id": "9NNX1VVR3KNQ"},
            ]
        )
        ids = client.fetch_sigl_ids("abc")
        self.assertEqual(ids, ["9P4NV23Q6QC2", "9NNX1VVR3KNQ"])


if __name__ == "__main__":
    unittest.main()
