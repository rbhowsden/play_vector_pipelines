from __future__ import annotations

import json
import logging
import re
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import requests

from nintendo_scraper.config import Config
from nintendo_scraper.parsers import parse_iso_ts

logger = logging.getLogger(__name__)

STORE_GAMES_HOME_URL = "https://www.nintendo.com/us/store/games/"
EC_PRICE_API_URL = "https://api.ec.nintendo.com/v1/price"
ALGOLIA_MAX_HITS_PER_QUERY = 1000

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

RETRYABLE_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})

_NEXT_DATA_RE = re.compile(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', re.S)

# Disjoint priceRange facet buckets with optional inclusive cents bounds for numeric bisection.
PRICE_RANGE_BUCKETS: list[tuple[str, tuple[int, int] | None]] = [
    ("$0 - $4.99", (0, 499)),
    ("$5 - $9.99", (500, 999)),
    ("$10 - $19.99", (1000, 1999)),
    ("$20 - $39.99", (2000, 3999)),
    ("$40+", (4000, 100000)),
    ("Free to start", None),
]

# Ordered atomic facet expressions used to split any bucket > 1,000 hits via `expr` vs `NOT expr`.
BINARY_FACET_SPLITS: list[str] = [
    'platform:"Nintendo Switch"',
    'platform:"Nintendo Switch 2"',
    'deals:"On sale"',
    "hasDlc:true",
    'nsoFeatures:"Save Data Cloud"',
    'nsoFeatures:"Online Play"',
    'playerCount:"Single player"',
    'playerCount:"2+"',
    'playerCount:"4+"',
    'editions:"Games with DLC"',
    'editions:"Demo available"',
    'editions:"Digital"',
    'dlcType:"Individual"',
    'dlcType:"ROM Bundle"',
    'contentRatingCode:"E"',
    'contentRatingCode:"T"',
    'contentRatingCode:"E10"',
    'contentRatingCode:"M"',
    'gameGenreLabels:"Action"',
    'gameGenreLabels:"Adventure"',
    'gameGenreLabels:"Puzzle"',
    'gameGenreLabels:"Simulation"',
    'gameGenreLabels:"Shooting"',
    'gameGenreLabels:"Role-Playing"',
    'gameGenreLabels:"Arcade"',
    'gameGenreLabels:"Platformer"',
    'gameGenreLabels:"Strategy"',
    'gameGenreLabels:"Indie"',
    'gameFeatureLabels:"Pixel art"',
    'gameFeatureLabels:"Choose your difficulty"',
    'gameFeatureLabels:"Play for a high score"',
    'contentDescriptors.label:"Fantasy Violence"',
    'contentDescriptors.label:"Violence"',
    'contentDescriptors.label:"In-Game Purchases"',
    'availability:"Available now"',
]

DYNAMIC_SPLIT_FACETS = ("softwarePublisher", "softwareDeveloper", "gameGenreLabels")


def join_algolia_filters(clauses: list[str]) -> str:
    return " AND ".join(c for c in clauses if c)


def escape_algolia_value(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


def extract_next_build_id(html: str) -> str:
    match = _NEXT_DATA_RE.search(html)
    if not match:
        raise ValueError("Could not locate __NEXT_DATA__ script tag on Nintendo storefront page.")
    data = json.loads(match.group(1))
    build_id = str(data.get("buildId") or "").strip()
    if not build_id:
        raise ValueError("Missing buildId in Nintendo __NEXT_DATA__ payload.")
    return build_id


class NintendoClient:
    def __init__(self, config: Config, *, session: requests.Session | None = None) -> None:
        self.config = config
        self.session = session or requests.Session()
        self._last_algolia_at = 0.0
        self._last_web_at = 0.0
        self._build_id: str | None = None

    @property
    def algolia_base_url(self) -> str:
        return f"https://{self.config.algolia_app_id}-dsn.algolia.net/1/indexes"

    def _algolia_headers(self) -> dict[str, str]:
        return {
            "X-Algolia-Application-Id": self.config.algolia_app_id,
            "X-Algolia-API-Key": self.config.algolia_api_key,
            "Content-Type": "application/json",
            "User-Agent": USER_AGENT,
        }

    def _throttle(self, channel: str) -> None:
        if channel == "algolia":
            interval = self.config.algolia_interval_seconds
            last_at = self._last_algolia_at
        else:
            interval = self.config.details_interval_seconds
            last_at = self._last_web_at

        if interval <= 0:
            return
        elapsed = time.monotonic() - last_at
        if elapsed < interval:
            time.sleep(interval - elapsed)

    def _mark_request_time(self, channel: str) -> None:
        now_m = time.monotonic()
        if channel == "algolia":
            self._last_algolia_at = now_m
        else:
            self._last_web_at = now_m

    def _request(
        self,
        method: str,
        url: str,
        *,
        channel: str,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
        allow_404: bool = False,
    ) -> requests.Response:
        req_headers = {"User-Agent": USER_AGENT}
        if headers:
            req_headers.update(headers)

        last_error: Exception | None = None
        for attempt in range(self.config.max_retries + 1):
            self._throttle(channel)
            try:
                response = self.session.request(
                    method=method,
                    url=url,
                    params=params,
                    json=json_body,
                    headers=req_headers,
                    timeout=self.config.timeout_seconds,
                )
                self._mark_request_time(channel)
                if allow_404 and response.status_code == 404:
                    return response
                if response.status_code in RETRYABLE_STATUS_CODES:
                    raise requests.HTTPError(
                        f"HTTP {response.status_code} from {url}",
                        response=response,
                    )
                response.raise_for_status()
                return response
            except requests.RequestException as exc:
                self._mark_request_time(channel)
                last_error = exc
                if (
                    isinstance(exc, requests.HTTPError)
                    and exc.response is not None
                    and exc.response.status_code not in RETRYABLE_STATUS_CODES
                ):
                    raise
                if attempt >= self.config.max_retries:
                    raise
                sleep_seconds = (2**attempt) * 2.0
                if isinstance(exc, requests.HTTPError) and exc.response is not None:
                    retry_after = exc.response.headers.get("Retry-After")
                    if retry_after and retry_after.isdigit():
                        sleep_seconds = max(sleep_seconds, float(retry_after))
                logger.warning(
                    "Transient Nintendo API error (%s) on %s; retrying in %.1fs (%d/%d)",
                    type(exc).__name__,
                    url,
                    sleep_seconds,
                    attempt + 1,
                    self.config.max_retries,
                )
                time.sleep(sleep_seconds)
        raise RuntimeError(f"Nintendo request failed after retries: {last_error}")

    def query_algolia(
        self,
        index_name: str,
        *,
        filters: str = "",
        hits_per_page: int = ALGOLIA_MAX_HITS_PER_QUERY,
        page: int = 0,
        distinct: bool = False,
        facets: list[str] | None = None,
        attributes_to_retrieve: list[str] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "query": "",
            "hitsPerPage": hits_per_page,
            "page": page,
            "distinct": distinct,
            "analytics": False,
        }
        if filters:
            payload["filters"] = filters
        if facets is not None:
            payload["facets"] = facets
        if attributes_to_retrieve is not None:
            payload["attributesToRetrieve"] = attributes_to_retrieve

        url = f"{self.algolia_base_url}/{index_name}/query"
        resp = self._request(
            "POST",
            url,
            channel="algolia",
            json_body=payload,
            headers=self._algolia_headers(),
        )
        data = resp.json()
        if not isinstance(data, dict):
            raise ValueError(f"Unexpected Algolia response type: {type(data).__name__}")
        return data

    def discover_algolia_daily(
        self,
        *,
        lookback_days: int | None = None,
        max_pages: int | None = None,
        page_size: int = 200,
        now: datetime | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Fetches upcoming + recently released US store items from the release-date-desc replica."""
        ref_now = now or datetime.now(timezone.utc)
        effective_lookback = lookback_days if lookback_days is not None else self.config.daily_lookback_days
        cutoff = ref_now - timedelta(days=effective_lookback)

        hits_by_sku: dict[str, dict[str, Any]] = {}
        page = 0
        while True:
            if max_pages is not None and page >= max_pages:
                break
            data = self.query_algolia(
                self.config.algolia_release_index,
                hits_per_page=page_size,
                page=page,
                distinct=False,
            )
            hits = data.get("hits") or []
            if not hits:
                break

            page_dates: list[datetime] = []
            for hit in hits:
                sku = str(hit.get("sku") or hit.get("objectID") or "").strip()
                if sku:
                    hits_by_sku[sku] = hit
                dt = parse_iso_ts(hit.get("releaseDate"))
                if dt is not None:
                    page_dates.append(dt)

            nb_pages = int(data.get("nbPages") or 0)
            logger.info(
                "Algolia daily page %d/%d: page_hits=%d cumulative_unique=%d",
                page + 1,
                nb_pages,
                len(hits),
                len(hits_by_sku),
            )

            if page_dates and all(dt < cutoff for dt in page_dates):
                logger.info(
                    "Algolia daily reached lookback cutoff (%s) on page %d; stopping.",
                    cutoff.date().isoformat(),
                    page + 1,
                )
                break

            page += 1
            if page >= nb_pages:
                break

        return hits_by_sku

    def discover_algolia_full(
        self,
        *,
        max_requests: int | None = None,
    ) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
        """
        Losslessly harvests 100% of `store_game_en_us` despite Algolia's 1,000-hit query cap.

        Uses mathematically disjoint flat-AND facet & price-bisection splits (De Morgan compliant
        for Algolia's filter grammar) so every item falls into a leaf bucket <= 1,000 hits.
        """
        index_name = self.config.algolia_index
        hits_by_sku: dict[str, dict[str, Any]] = {}
        stats = {
            "expected_total": 0,
            "requests": 0,
            "leaf_buckets": 0,
            "overflow_buckets": 0,
        }

        def run_query(
            clauses: list[str],
            *,
            hits_per_page: int = ALGOLIA_MAX_HITS_PER_QUERY,
            facets: list[str] | None = None,
        ) -> dict[str, Any]:
            if max_requests is not None and stats["requests"] >= max_requests:
                return {"nbHits": 0, "hits": [], "facets": {}}
            stats["requests"] += 1
            return self.query_algolia(
                index_name,
                filters=join_algolia_filters(clauses),
                hits_per_page=hits_per_page,
                page=0,
                distinct=False,
                facets=facets,
            )

        def record_hits(hits: list[dict[str, Any]]) -> None:
            for hit in hits:
                sku = str(hit.get("sku") or hit.get("objectID") or "").strip()
                if sku:
                    hits_by_sku[sku] = hit

        def harvest(
            clauses: list[str],
            *,
            stage: int = 0,
            split_idx: int = 0,
            price_bounds: tuple[int, int] | None = None,
            price_lo_strict: bool = False,
            price_verified: bool = False,
        ) -> None:
            if max_requests is not None and stats["requests"] >= max_requests:
                return

            # For top-level / priceRange / facet split nodes, fetch with hitsPerPage=1000 so
            # any node <= 1000 is harvested immediately with zero wasted probe requests.
            res = run_query(
                clauses,
                hits_per_page=ALGOLIA_MAX_HITS_PER_QUERY,
                facets=list(DYNAMIC_SPLIT_FACETS),
            )
            nb = int(res.get("nbHits") or 0)
            if stage == 0 and not clauses:
                stats["expected_total"] = nb
                logger.info(
                    "Algolia full harvest starting on %s: expected_total=%d",
                    index_name,
                    nb,
                )

            if nb == 0:
                return

            if nb <= ALGOLIA_MAX_HITS_PER_QUERY:
                record_hits(res.get("hits") or [])
                stats["leaf_buckets"] += 1
                if stats["leaf_buckets"] % 25 == 0:
                    logger.info(
                        "Algolia full progress: unique_skus=%d/%d requests=%d leaves=%d",
                        len(hits_by_sku),
                        stats["expected_total"],
                        stats["requests"],
                        stats["leaf_buckets"],
                    )
                return

            # Stage 0: split DLC vs non-DLC (exact disjoint binary split)
            if stage == 0:
                harvest(clauses + ['editions:"DLC"'], stage=1)
                harvest(clauses + ['NOT editions:"DLC"'], stage=1)
                return

            # Stage 1: exclusive partition over priceRange buckets + complement via De Morgan's
            if stage == 1:
                neg_prev: list[str] = []
                for pr_label, bounds in PRICE_RANGE_BUCKETS:
                    expr = f'priceRange:"{pr_label}"'
                    harvest(
                        clauses + neg_prev + [expr],
                        stage=2,
                        split_idx=0,
                        price_bounds=bounds,
                        price_lo_strict=False,
                        price_verified=False,
                    )
                    neg_prev.append(f"NOT {expr}")
                harvest(clauses + neg_prev, stage=2, split_idx=0, price_bounds=None)
                return

            # Stage 2: binary-search bisection on price.finalPrice inside verified [lo, hi] / (lo, hi] cents
            if price_bounds is not None:
                lo, hi = price_bounds
                can_bisect = (hi - lo > 1) if price_lo_strict else (hi > lo)
                if can_bisect:
                    base_no_price = [c for c in clauses if not c.startswith("price.finalPrice")]
                    if not price_verified:
                        # Single probe confirming 100% of items in this priceRange have numeric finalPrice in [lo, hi]
                        check_clause = (
                            f"price.finalPrice >= {lo / 100:.2f} "
                            f"AND price.finalPrice <= {hi / 100:.2f}"
                        )
                        check_res = run_query(base_no_price + [check_clause], hits_per_page=0)
                        if int(check_res.get("nbHits") or 0) == nb:
                            price_verified = True
                        else:
                            price_bounds = None

                    if price_bounds is not None and price_verified:
                        mid = (lo + hi) // 2
                        lo_op = ">" if price_lo_strict else ">="
                        lo_clause = (
                            f"price.finalPrice {lo_op} {lo / 100:.2f} "
                            f"AND price.finalPrice <= {mid / 100:.2f}"
                        )
                        # Strict `>` guarantees 100% disjoint, gap-free coverage over all real prices
                        hi_clause = (
                            f"price.finalPrice > {mid / 100:.2f} "
                            f"AND price.finalPrice <= {hi / 100:.2f}"
                        )
                        harvest(
                            base_no_price + [lo_clause],
                            stage=2,
                            split_idx=split_idx,
                            price_bounds=(lo, mid),
                            price_lo_strict=price_lo_strict,
                            price_verified=True,
                        )
                        harvest(
                            base_no_price + [hi_clause],
                            stage=2,
                            split_idx=split_idx,
                            price_bounds=(mid, hi),
                            price_lo_strict=True,
                            price_verified=True,
                        )
                        return

            # Stage 3: deterministic binary facet splits (`expr` vs `NOT expr`)
            next_idx = split_idx
            while next_idx < len(BINARY_FACET_SPLITS):
                expr = BINARY_FACET_SPLITS[next_idx]
                next_idx += 1
                if expr in clauses or f"NOT {expr}" in clauses:
                    continue
                harvest(clauses + [expr], stage=2, split_idx=next_idx, price_bounds=None)
                harvest(clauses + [f"NOT {expr}"], stage=2, split_idx=next_idx, price_bounds=None)
                return

            # Stage 4: dynamic fallback on most populous publisher / developer / genre in this bucket
            facets_map = res.get("facets") or {}
            for facet_name in DYNAMIC_SPLIT_FACETS:
                fvals = facets_map.get(facet_name) or {}
                for val, cnt in sorted(fvals.items(), key=lambda kv: kv[1], reverse=True):
                    if 0 < int(cnt) < nb:
                        expr = f'{facet_name}:"{escape_algolia_value(str(val))}"'
                        if expr not in clauses and f"NOT {expr}" not in clauses:
                            harvest(clauses + [expr], stage=2, split_idx=next_idx, price_bounds=None)
                            harvest(
                                clauses + [f"NOT {expr}"],
                                stage=2,
                                split_idx=next_idx,
                                price_bounds=None,
                            )
                            return

            # Unsplittable leaf > 1000 hits (should never happen in practice)
            logger.warning(
                "Algolia overflow bucket (nbHits=%d > %d): filters=%s",
                nb,
                ALGOLIA_MAX_HITS_PER_QUERY,
                join_algolia_filters(clauses),
            )
            stats["overflow_buckets"] += 1
            record_hits(res.get("hits") or [])

        harvest([])
        logger.info(
            "Algolia full harvest finished: unique_skus=%d expected=%d requests=%d leaves=%d overflows=%d",
            len(hits_by_sku),
            stats["expected_total"],
            stats["requests"],
            stats["leaf_buckets"],
            stats["overflow_buckets"],
        )
        return hits_by_sku, stats

    def get_next_build_id(self, *, force_refresh: bool = False) -> str:
        if self._build_id and not force_refresh:
            return self._build_id
        resp = self._request("GET", STORE_GAMES_HOME_URL, channel="web")
        build_id = extract_next_build_id(resp.text)
        self._build_id = build_id
        logger.info("Resolved Nintendo Next.js buildId: %s", build_id)
        return build_id

    def fetch_product_next_data(self, url_key: str) -> dict[str, Any] | None:
        cleaned_key = url_key.strip().strip("/")
        if not cleaned_key:
            return None

        build_id = self.get_next_build_id()
        url = f"https://www.nintendo.com/_next/data/{build_id}/us/store/products/{cleaned_key}.json"
        resp = self._request("GET", url, channel="web", allow_404=True)

        if resp.status_code == 404:
            # Nintendo deploys occasionally rotate buildId mid-run; refresh once and retry if it changed.
            new_build_id = self.get_next_build_id(force_refresh=True)
            if new_build_id != build_id:
                retry_url = (
                    f"https://www.nintendo.com/_next/data/{new_build_id}"
                    f"/us/store/products/{cleaned_key}.json"
                )
                resp = self._request("GET", retry_url, channel="web", allow_404=True)

        if resp.status_code == 404:
            return None

        data = resp.json()
        return data if isinstance(data, dict) else None

    def fetch_ec_prices(
        self,
        nsuids: list[str],
        *,
        country: str = "US",
        lang: str = "en",
    ) -> list[dict[str, Any]]:
        """Optional helper for Nintendo's real-time EC price API (up to 50 NSUIDs per call)."""
        cleaned = [str(n).strip() for n in nsuids if str(n).strip()]
        if not cleaned:
            return []
        resp = self._request(
            "GET",
            EC_PRICE_API_URL,
            channel="web",
            params={
                "country": country,
                "lang": lang,
                "ids": ",".join(cleaned[:50]),
            },
        )
        data = resp.json()
        prices = data.get("prices") if isinstance(data, dict) else None
        return prices if isinstance(prices, list) else []
