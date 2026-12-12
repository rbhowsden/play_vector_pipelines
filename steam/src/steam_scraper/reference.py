"""Clients for Steam store reference tables (tags and store categories)."""

from __future__ import annotations

import logging
from dataclasses import dataclass

from .http_client import SteamApiError, SteamHttpClient

logger = logging.getLogger(__name__)

GET_TAG_LIST_URL = "https://api.steampowered.com/IStoreService/GetTagList/v1/"
GET_CATEGORIES_URL = "https://api.steampowered.com/IStoreBrowseService/GetStoreCategories/v1/"


@dataclass(frozen=True)
class TagRecord:
    """Normalized Steam user tag from `IStoreService/GetTagList/v1`."""

    tag_id: int
    name: str


@dataclass(frozen=True)
class CategoryRecord:
    """Normalized Steam store category from `IStoreBrowseService/GetStoreCategories/v1`."""

    category_id: int
    category_type: int
    internal_name: str
    display_name: str


class StoreReferenceClient:
    """Fetches tag and category lookup tables for joining against app metadata."""

    def __init__(self, http_client: SteamHttpClient) -> None:
        self._http = http_client

    def fetch_tags(self, *, language: str = "english") -> list[TagRecord]:
        payload = self._http.get_json(
            GET_TAG_LIST_URL,
            params={"language": language},
            include_key=True,
        )
        response = payload.get("response")
        if not isinstance(response, dict):
            raise SteamApiError(f"Unexpected GetTagList response: {list(payload.keys())}")

        raw_tags = response.get("tags") or []
        deduped: dict[int, TagRecord] = {}
        for item in raw_tags:
            tag_id = int(item["tagid"])
            deduped[tag_id] = TagRecord(tag_id=tag_id, name=str(item.get("name") or ""))

        records = sorted(deduped.values(), key=lambda t: t.tag_id)
        logger.info("Fetched %d Steam tags (language=%s)", len(records), language)
        return records

    def fetch_categories(self, *, language: str = "english") -> list[CategoryRecord]:
        payload = self._http.get_json(
            GET_CATEGORIES_URL,
            params={"language": language},
            include_key=False,
        )
        response = payload.get("response")
        if not isinstance(response, dict):
            raise SteamApiError(f"Unexpected GetStoreCategories response: {list(payload.keys())}")

        raw_cats = response.get("categories") or []
        deduped: dict[int, CategoryRecord] = {}
        for item in raw_cats:
            cat_id = int(item["categoryid"])
            deduped[cat_id] = CategoryRecord(
                category_id=cat_id,
                category_type=int(item.get("type") or 0),
                internal_name=str(item.get("internal_name") or ""),
                display_name=str(item.get("display_name") or ""),
            )

        records = sorted(deduped.values(), key=lambda c: c.category_id)
        logger.info("Fetched %d Steam categories (language=%s)", len(records), language)
        return records
