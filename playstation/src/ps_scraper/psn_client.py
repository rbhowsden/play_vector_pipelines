from __future__ import annotations

import json
import logging
import time
from typing import Any

import requests
from psnawp_api import PSNAWP
from psnawp_api.core.psnawp_exceptions import (
    PSNAWPServerError,
    PSNAWPTooManyRequestsError,
)
from pyrate_limiter.abstracts.rate import Rate

from ps_scraper.config import Config

logger = logging.getLogger(__name__)

GRAPHQL_URL = "https://m.np.playstation.com/api/graphql/v1/op"
CATALOG_CONCEPTS_URL = "https://m.np.playstation.com/api/catalog/v2/concepts"
CATALOG_CONCEPT_PRODUCTS_URL = "https://m.np.playstation.com/api/catalog/v2/concepts/{concept_id}/products"
CATALOG_TITLE_CONCEPTS_URL = "https://m.np.playstation.com/api/catalog/v2/titles/{title_ids}/concepts"

ALL_GAMES_CATEGORY_ID = "28c9c2b2-cecc-415c-9a08-482a605cb104"
CATEGORY_GRID_PERSISTED_HASH = (
    "88c0b9a1273c6d320c51cd73e390924e21ae28bf09f01cde8b84b1034b16cd03"
)

CATEGORY_GRID_PAGE_SIZE = 1000

PRICE_BUCKETS = [
    "0-199",
    "200-499",
    "500-999",
    "1000-1999",
    "2000-3999",
    "4000-5999",
    "6000-7999",
    "8000-9999",
    "10000-12999",
]

DAILY_DISCOVERY_FILTERS = [
    "conceptReleaseDate:last_thirty_days",
    "conceptReleaseDate:next_thirty_days",
]

FULL_DISCOVERY_FILTERS = [f"webBasePrice:{bucket}" for bucket in PRICE_BUCKETS] + [
    "conceptReleaseDate:next_thirty_days",
]


class PSNClient:
    def __init__(self, config: Config) -> None:
        self.config = config
        interval_ms = max(100, int(round(config.request_interval_seconds * 1000)))
        self.psnawp = PSNAWP(
            config.psn_npsso,
            headers={
                "Country": config.country,
                "Accept-Language": f"{config.language},en;q=0.9",
            },
            rate_limit=Rate(1, interval_ms),
        )
        self.authenticator = self.psnawp.authenticator
        self._graphql_headers = {
            "accept": "application/json",
            "content-type": "application/json",
            "apollographql-client-name": "@sie-ppr-web-store/app",
            "apollographql-client-version": "0.113.0",
            "x-psn-store-locale-override": config.language,
        }

    def _get_json(
        self,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        last_error: Exception | None = None
        for attempt in range(self.config.max_retries + 1):
            try:
                response = self.authenticator.get(
                    url=url,
                    params=params,
                    headers=dict(headers) if headers else {},
                    timeout=self.config.timeout_seconds,
                )
                return response.json()
            except (PSNAWPTooManyRequestsError, PSNAWPServerError, requests.RequestException) as exc:
                last_error = exc
                if attempt >= self.config.max_retries:
                    raise
                sleep_seconds = (2**attempt) * 3.0
                logger.warning(
                    "Transient PSN API error (%s) on %s; retrying in %.1fs (%d/%d)",
                    type(exc).__name__,
                    url,
                    sleep_seconds,
                    attempt + 1,
                    self.config.max_retries,
                )
                time.sleep(sleep_seconds)
        raise RuntimeError(f"PSN request failed after retries: {last_error}")

    def fetch_category_grid_page(
        self,
        filter_value: str,
        offset: int = 0,
        page_size: int = CATEGORY_GRID_PAGE_SIZE,
    ) -> dict[str, Any]:
        variables = {
            "id": ALL_GAMES_CATEGORY_ID,
            "pageArgs": {"size": page_size, "offset": offset},
            "sortBy": {"name": "conceptReleaseDate", "isAscending": False},
            "filterBy": [filter_value],
            "facetOptions": [],
            "maxResults": None,
        }
        extensions = {
            "persistedQuery": {
                "version": 1,
                "sha256Hash": CATEGORY_GRID_PERSISTED_HASH,
            }
        }
        params = {
            "operationName": "categoryGridRetrieve",
            "variables": json.dumps(variables, separators=(",", ":")),
            "extensions": json.dumps(extensions, separators=(",", ":")),
        }
        payload = self._get_json(GRAPHQL_URL, params=params, headers=self._graphql_headers)
        if payload.get("errors"):
            raise RuntimeError(f"GraphQL errors for filter {filter_value}: {payload['errors']}")
        return payload["data"]["categoryGridRetrieve"]

    def discover_concepts(self, filters: list[str]) -> dict[int, str | None]:
        discovered: dict[int, str | None] = {}
        for filter_value in filters:
            offset = 0
            while True:
                page = self.fetch_category_grid_page(filter_value, offset=offset)
                for concept in page.get("concepts") or []:
                    cid = int(concept["id"])
                    name = concept.get("name")
                    if cid not in discovered or (name and not discovered[cid]):
                        discovered[cid] = name
                page_info = page.get("pageInfo") or {}
                if page_info.get("isLast", True):
                    break
                offset += CATEGORY_GRID_PAGE_SIZE
        return discovered

    def fetch_concepts_batch(self, concept_ids: list[int]) -> list[dict[str, Any]]:
        if not concept_ids:
            return []
        params = {
            "conceptIds": ",".join(str(cid) for cid in concept_ids),
            "age": self.config.age,
            "country": self.config.country,
            "language": self.config.language,
        }
        data = self._get_json(CATALOG_CONCEPTS_URL, params=params)
        if not isinstance(data, list):
            raise RuntimeError(f"Expected list from catalog/v2/concepts, got {type(data).__name__}")
        return data

    def fetch_concept_products(self, concept_id: int, page_size: int = 100) -> list[dict[str, Any]]:
        products: list[dict[str, Any]] = []
        offset = 0
        while True:
            params = {
                "age": self.config.age,
                "country": self.config.country,
                "language": self.config.language,
                "limit": page_size,
                "offset": offset,
            }
            payload = self._get_json(
                CATALOG_CONCEPT_PRODUCTS_URL.format(concept_id=concept_id),
                params=params,
            )
            batch = payload.get("products") or []
            products.extend(batch)
            total_count = payload.get("totalCount")
            next_offset = payload.get("nextOffset")
            if not batch or next_offset is None or next_offset <= offset:
                break
            if total_count is not None and len(products) >= total_count:
                break
            offset = next_offset
        return products

    def fetch_title_concepts_batch(self, title_ids: list[str]) -> list[dict[str, Any]]:
        if not title_ids:
            return []
        params = {
            "age": self.config.age,
            "country": self.config.country,
            "language": self.config.language,
        }
        data = self._get_json(
            CATALOG_TITLE_CONCEPTS_URL.format(title_ids=",".join(title_ids)),
            params=params,
        )
        if not isinstance(data, list):
            raise RuntimeError(
                f"Expected list from catalog/v2/titles/.../concepts, got {type(data).__name__}"
            )
        return data
