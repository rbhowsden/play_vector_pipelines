from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import requests

from epic_scraper.config import Config
from epic_scraper.parsers import parse_iso_ts

logger = logging.getLogger(__name__)

GRAPHQL_URL = "https://store.epicgames.com/graphql"
FREE_GAMES_URL = "https://store-site-backend-static-ipv4.ak.epicgames.com/freeGamesPromotions"
STOREFRONT_LAYOUT_URL = "https://store-site-backend-static-ipv4.ak.epicgames.com/storefrontLayout"

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

RETRYABLE_STATUS_CODES = frozenset({408, 429, 500, 502, 503, 504})


class EpicForbiddenError(RuntimeError):
    """Raised on HTTP 403 Forbidden so callers do not retry or split batches."""

SEARCH_STORE_QUERY = """
query searchStoreQuery(
  $allowCountries: String
  $category: String
  $count: Int
  $country: String!
  $effectiveDate: String
  $keywords: String
  $locale: String
  $priceRange: String
  $releaseDate: String
  $sortBy: String
  $sortDir: String
  $start: Int
  $tag: String
) {
  Catalog {
    searchStore(
      allowCountries: $allowCountries
      category: $category
      count: $count
      country: $country
      effectiveDate: $effectiveDate
      keywords: $keywords
      locale: $locale
      priceRange: $priceRange
      releaseDate: $releaseDate
      sortBy: $sortBy
      sortDir: $sortDir
      start: $start
      tag: $tag
    ) {
      paging {
        count
        total
      }
      elements {
        id
        namespace
        title
        description
        longDescription
        offerType
        status
        creationDate
        lastModifiedDate
        releaseDate
        pcReleaseDate
        effectiveDate
        viewableDate
        expiryDate
        isCodeRedemptionOnly
        prePurchase
        refundType
        countriesBlacklist
        allowPurchaseForPartialOwned
        linkedOfferId
        allDependNsOfferIds
        productSlug
        urlSlug
        url
        developerDisplayName
        publisherDisplayName
        seller {
          id
          name
        }
        categories {
          path
        }
        tags {
          id
          name
          groupName
        }
        customAttributes {
          key
          value
        }
        items {
          id
          namespace
        }
        catalogNs {
          mappings {
            pageSlug
            pageType
          }
          ageGatings {
            ageControl
            descriptor
            elements
            gameRating
            ratingImage
            ratingSystem
            title
          }
        }
        offerMappings {
          pageSlug
          pageType
        }
        keyImages {
          type
          url
        }
        price(country: $country) {
          totalPrice {
            discountPrice
            originalPrice
            voucherDiscount
            discount
            currencyCode
            currencyInfo {
              decimals
            }
          }
          lineOffers {
            appliedRules {
              id
              endDate
              discountSetting {
                discountType
                discountPercentage
              }
            }
          }
        }
        promotions(category: "games") {
          promotionalOffers {
            promotionalOffers {
              startDate
              endDate
              discountSetting {
                discountType
                discountPercentage
              }
            }
          }
          upcomingPromotionalOffers {
            promotionalOffers {
              startDate
              endDate
              discountSetting {
                discountType
                discountPercentage
              }
            }
          }
        }
      }
    }
  }
}
"""

TAGS_QUERY = """
query catalogTagsQuery($locale: String, $start: Int, $count: Int) {
  Catalog {
    tags(locale: $locale, start: $start, count: $count) {
      paging {
        count
        total
      }
      elements {
        id
        name
        groupName
        status
      }
    }
  }
}
"""

# Verified storefrontLayout module IDs -> normalized ranking field names.
RANK_MODULE_ID_TO_FIELD: dict[str, str] = {
    "module-content/list-top-sellers": "top_sellers_rank",
    "module-content/most-played": "most_played_rank",
    "module-content/top-wishlisted": "top_wishlisted_rank",
    "module-content/top-player-reviewed": "top_player_rated_rank",
    "module-content/list-top-new-releases": "top_new_releases_rank",
    "module-content/list-top-free-to-play": "top_free_to_play_rank",
    "most-popular": "most_popular_rank",
    "blade-trending": "trending_rank",
    "module-content/list-top-add-ons": "top_addons_rank",
    "module-content/list-top-demos": "top_demos_rank",
}

RANK_TITLE_TO_FIELD: dict[str, str] = {
    "top sellers": "top_sellers_rank",
    "most played": "most_played_rank",
    "top upcoming wishlisted": "top_wishlisted_rank",
    "top player rated": "top_player_rated_rank",
    "top new releases": "top_new_releases_rank",
    "top free to play": "top_free_to_play_rank",
    "most popular": "most_popular_rank",
    "trending": "trending_rank",
    "top add-ons": "top_addons_rank",
    "top demos": "top_demos_rank",
}

FLAG_MODULE_ID_TO_FIELD: dict[str, str] = {
    "games-on-sale": "is_featured_discount",
    "blade-epic-first-run": "is_epic_first_run",
    "recently-updated": "is_recently_updated",
}


def format_epic_ms(ts_ms: int) -> str:
    dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def dt_to_ms(dt: datetime) -> int:
    return int(round(dt.astimezone(timezone.utc).timestamp() * 1000))


def format_effective_date_range(start_ms: int | None, end_ms: int | None) -> str | None:
    if start_ms is None and end_ms is None:
        return None
    left = format_epic_ms(start_ms) if start_ms is not None else ""
    right = format_epic_ms(end_ms) if end_ms is not None else ""
    return f"[{left},{right}]"


def build_initial_date_buckets(now: datetime | None = None) -> list[tuple[int | None, int | None]]:
    """Build disjoint millisecond-exact effectiveDate buckets covering all timestamps."""
    ref = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    current_year = ref.year

    buckets: list[tuple[int | None, int | None]] = []
    # Pre-2022 open-ended left tail (~3k offers)
    buckets.append((None, dt_to_ms(datetime(2021, 12, 31, 23, 59, 59, 999000, tzinfo=timezone.utc))))

    # Full calendar years from 2022 through current_year - 1
    for year in range(2022, max(2022, current_year)):
        buckets.append(
            (
                dt_to_ms(datetime(year, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc)),
                dt_to_ms(datetime(year, 12, 31, 23, 59, 59, 999000, tzinfo=timezone.utc)),
            )
        )

    # Current year split into halves (highest offer density)
    if current_year >= 2022:
        buckets.append(
            (
                dt_to_ms(datetime(current_year, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc)),
                dt_to_ms(datetime(current_year, 6, 30, 23, 59, 59, 999000, tzinfo=timezone.utc)),
            )
        )
        buckets.append(
            (
                dt_to_ms(datetime(current_year, 7, 1, 0, 0, 0, 0, tzinfo=timezone.utc)),
                dt_to_ms(datetime(current_year, 12, 31, 23, 59, 59, 999000, tzinfo=timezone.utc)),
            )
        )

    # Future / TBA open-ended right tail (includes 2099 sentinel dates)
    next_year = max(2022, current_year + 1)
    buckets.append((dt_to_ms(datetime(next_year, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc)), None))
    return buckets


def build_sandbox_batch_query(namespaces: list[str], *, locale: str = "en-US") -> str:
    """Build a single aliased GraphQL query fetching RatingsPolls, Achievement, and StoreConfiguration."""
    loc_lit = json.dumps(locale)
    rp_parts: list[str] = []
    ach_parts: list[str] = []
    prod_parts: list[str] = []

    for idx, ns in enumerate(namespaces):
        ns_lit = json.dumps(ns)
        rp_parts.append(
            f"r{idx}: getProductResult(sandboxId: {ns_lit}, locale: {loc_lit}) "
            "{ averageRating pollResult { id pollDefinitionId total localizations { text emoji } } }"
        )
        ach_parts.append(
            f"a{idx}: productAchievementsRecordBySandbox(sandboxId: {ns_lit}, locale: {loc_lit}) "
            "{ productId sandboxId totalAchievements totalProductXP "
            "achievementSets { achievementSetId isBase totalAchievements totalXP } }"
        )
        prod_parts.append(
            f"p{idx}: sandbox(sandboxId: {ns_lit}) "
            f"{{ configuration(locale: {loc_lit}) {{ __typename ... on StoreConfiguration {{ configs {{ "
            "criticReviews { openCritic } developerDisplayName effectiveDate shortDescription "
            "supportedAudio supportedText "
            "technicalRequirements { windows { title minimum recommended } macos { title minimum recommended } } "
            "socialLinks { platform url } "
            "} } } }"
        )

    return (
        "query {\n"
        "  RatingsPolls {\n    " + "\n    ".join(rp_parts) + "\n  }\n"
        "  Achievement {\n    " + "\n    ".join(ach_parts) + "\n  }\n"
        "  Product {\n    " + "\n    ".join(prod_parts) + "\n  }\n"
        "}"
    )


def extract_storefront_rankings(layout_payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Extract live chart ranks and featured flags from Akamai storefrontLayout JSON."""
    modules = (
        ((layout_payload.get("data") or {}).get("Storefront") or {})
        .get("storefrontModulesPaginated")
        or {}
    ).get("modules") or []

    flat_modules: list[dict[str, Any]] = []
    for mod in modules:
        if not isinstance(mod, dict):
            continue
        if mod.get("type") == "subModules":
            for sub in mod.get("modules") or []:
                if isinstance(sub, dict):
                    flat_modules.append(sub)
        else:
            flat_modules.append(mod)

    rankings_by_offer: dict[str, dict[str, Any]] = {}

    def ensure_entry(offer_id: str) -> dict[str, Any]:
        entry = rankings_by_offer.get(offer_id)
        if entry is None:
            entry = {
                "top_sellers_rank": None,
                "most_played_rank": None,
                "top_wishlisted_rank": None,
                "top_player_rated_rank": None,
                "top_new_releases_rank": None,
                "top_free_to_play_rank": None,
                "most_popular_rank": None,
                "trending_rank": None,
                "top_addons_rank": None,
                "top_demos_rank": None,
                "is_featured_discount": False,
                "is_epic_first_run": False,
                "is_recently_updated": False,
                "storefront_collections": [],
            }
            rankings_by_offer[offer_id] = entry
        return entry

    for mod in flat_modules:
        mod_id = str(mod.get("id") or "").strip()
        mod_title = str(mod.get("title") or "").strip()
        offers = mod.get("offers")
        if not isinstance(offers, list) or not offers:
            continue

        rank_field = RANK_MODULE_ID_TO_FIELD.get(mod_id) or RANK_TITLE_TO_FIELD.get(
            mod_title.lower()
        )
        flag_field = FLAG_MODULE_ID_TO_FIELD.get(mod_id)
        collection_slug = mod_id or mod_title.lower().replace(" ", "-")

        for idx, item in enumerate(offers, start=1):
            if not isinstance(item, dict):
                continue
            offer_obj = item.get("offer") if isinstance(item.get("offer"), dict) else {}
            offer_id = str(item.get("id") or offer_obj.get("id") or "").strip()
            if not offer_id:
                continue
            entry = ensure_entry(offer_id)
            if rank_field and entry[rank_field] is None:
                entry[rank_field] = idx
            if flag_field:
                entry[flag_field] = True
            if collection_slug and collection_slug not in entry["storefront_collections"]:
                entry["storefront_collections"].append(collection_slug)

    return rankings_by_offer


class EpicClient:
    def __init__(self, config: Config, *, session: requests.Session | None = None) -> None:
        self.config = config
        self.session = session or requests.Session()
        self._last_request_at = 0.0

    def _throttle(self) -> None:
        interval = self.config.request_interval_seconds
        if interval <= 0:
            return
        elapsed = time.monotonic() - self._last_request_at
        if elapsed < interval:
            time.sleep(interval - elapsed)

    def _request_json(
        self,
        method: str,
        url: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        req_headers = {
            "User-Agent": USER_AGENT,
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": f"{self.config.locale},en;q=0.9",
        }
        if headers:
            req_headers.update(headers)

        last_error: Exception | None = None
        for attempt in range(self.config.max_retries + 1):
            self._throttle()
            try:
                response = self.session.request(
                    method,
                    url,
                    params=params,
                    json=json_body,
                    headers=req_headers,
                    timeout=self.config.timeout_seconds,
                )
                self._last_request_at = time.monotonic()

                if response.status_code == 403:
                    cf_mit = response.headers.get("cf-mitigated") or ""
                    raise EpicForbiddenError(
                        f"HTTP 403 Forbidden from {url} (cf-mitigated={cf_mit!r}). "
                        "If running from a datacenter IP, Epic's edge firewall may be blocking requests."
                    )

                if response.status_code in RETRYABLE_STATUS_CODES:
                    if attempt >= self.config.max_retries:
                        response.raise_for_status()
                    retry_after = response.headers.get("Retry-After")
                    if retry_after and retry_after.isdigit():
                        sleep_s = max(float(retry_after), 1.0)
                    else:
                        sleep_s = (2**attempt) * 2.0
                    logger.warning(
                        "HTTP %d on %s; retrying in %.1fs (%d/%d)",
                        response.status_code,
                        url,
                        sleep_s,
                        attempt + 1,
                        self.config.max_retries,
                    )
                    time.sleep(sleep_s)
                    continue

                response.raise_for_status()
                payload = response.json()
                if not isinstance(payload, dict):
                    raise ValueError(f"Expected JSON object from {url}, got {type(payload).__name__}")
                return payload
            except (requests.RequestException, ValueError) as exc:
                self._last_request_at = time.monotonic()
                last_error = exc
                if attempt >= self.config.max_retries:
                    raise
                sleep_s = (2**attempt) * 2.0
                logger.warning(
                    "Transient Epic API error (%s) on %s; retrying in %.1fs (%d/%d)",
                    type(exc).__name__,
                    url,
                    sleep_s,
                    attempt + 1,
                    self.config.max_retries,
                )
                time.sleep(sleep_s)
        raise RuntimeError(f"Epic request failed after retries: {last_error}")

    def _graphql(
        self,
        query: str,
        variables: dict[str, Any] | None = None,
        *,
        retry_on_null_data: bool = True,
    ) -> dict[str, Any]:
        gql_headers = {
            "Content-Type": "application/json",
            "Origin": "https://store.epicgames.com",
            "Referer": f"https://store.epicgames.com/{self.config.locale}/browse",
        }
        body: dict[str, Any] = {"query": query}
        if variables:
            body["variables"] = variables

        for attempt in range(self.config.max_retries + 1):
            payload = self._request_json(
                "POST",
                GRAPHQL_URL,
                json_body=body,
                headers=gql_headers,
            )
            errors = payload.get("errors") or []
            data = payload.get("data")
            # Retry transient Epic backend GraphQL timeouts (HTTP 200 with timeout error & null data)
            is_timeout = any(
                isinstance(e, dict) and "timeout" in str(e.get("message") or "").lower()
                for e in errors
            )
            if retry_on_null_data and is_timeout and attempt < self.config.max_retries:
                sleep_s = (2**attempt) * 2.0
                logger.warning(
                    "GraphQL backend timeout; retrying in %.1fs (%d/%d)",
                    sleep_s,
                    attempt + 1,
                    self.config.max_retries,
                )
                time.sleep(sleep_s)
                continue
            if data is None and errors:
                first_msg = errors[0].get("message") if isinstance(errors[0], dict) else str(errors[0])
                raise RuntimeError(f"Epic GraphQL error: {first_msg}")
            return payload
        return payload

    def fetch_tags(self) -> list[dict[str, Any]]:
        tags: list[dict[str, Any]] = []
        seen: set[str] = set()
        start = 0
        count = 100
        while True:
            payload = self._graphql(
                TAGS_QUERY,
                {"locale": self.config.locale, "start": start, "count": count},
            )
            tag_block = ((payload.get("data") or {}).get("Catalog") or {}).get("tags") or {}
            elements = tag_block.get("elements") or []
            paging = tag_block.get("paging") or {}
            total = int(paging.get("total") or 0)

            for el in elements:
                if not isinstance(el, dict) or not el.get("id"):
                    continue
                tid = str(el["id"]).strip()
                if tid not in seen:
                    seen.add(tid)
                    tags.append(el)

            if not elements or start + len(elements) >= total:
                break
            start += len(elements)
        return tags

    def fetch_free_games_promotions(self) -> list[dict[str, Any]]:
        payload = self._request_json(
            "GET",
            FREE_GAMES_URL,
            params={
                "locale": self.config.locale,
                "country": self.config.country,
                "allowCountries": self.config.country,
            },
        )
        elements = (
            ((payload.get("data") or {}).get("Catalog") or {}).get("searchStore") or {}
        ).get("elements") or []
        return [el for el in elements if isinstance(el, dict) and el.get("id")]

    def fetch_storefront_rankings(self) -> dict[str, dict[str, Any]]:
        payload = self._request_json(
            "GET",
            STOREFRONT_LAYOUT_URL,
            params={
                "locale": self.config.locale,
                "country": self.config.country,
            },
        )
        return extract_storefront_rankings(payload)

    def search_store_page(
        self,
        *,
        start: int = 0,
        count: int | None = None,
        effective_date: str | None = None,
        release_date: str | None = None,
        price_range: str | None = None,
        category: str | None = None,
        sort_by: str | None = None,
        sort_dir: str | None = None,
    ) -> tuple[list[dict[str, Any]], int]:
        variables: dict[str, Any] = {
            "allowCountries": self.config.country,
            "country": self.config.country,
            "locale": self.config.locale,
            "count": count if count is not None else self.config.page_size,
            "start": start,
        }
        if effective_date:
            variables["effectiveDate"] = effective_date
        if release_date:
            variables["releaseDate"] = release_date
        if price_range:
            variables["priceRange"] = price_range
        if category:
            variables["category"] = category
        if sort_by:
            variables["sortBy"] = sort_by
        if sort_dir:
            variables["sortDir"] = sort_dir

        payload = self._graphql(SEARCH_STORE_QUERY, variables)
        search_store = ((payload.get("data") or {}).get("Catalog") or {}).get("searchStore")
        if search_store is None:
            errors = payload.get("errors") or []
            msg = errors[0].get("message") if errors and isinstance(errors[0], dict) else "null searchStore"
            raise RuntimeError(f"searchStore returned null: {msg}")
        elements = [el for el in (search_store.get("elements") or []) if isinstance(el, dict)]
        total = int((search_store.get("paging") or {}).get("total") or 0)
        return elements, total

    def discover_catalog_full(
        self,
        *,
        max_requests: int | None = None,
        now: datetime | None = None,
    ) -> tuple[dict[str, dict[str, Any]], dict[str, int]]:
        """Losslessly harvest all US Epic Store offers using recursive effectiveDate bisection."""
        requests_made = 0
        buckets_visited = 0
        overflow_buckets = 0
        offers_by_id: dict[str, dict[str, Any]] = {}

        # Probe overall expected total first (1 lightweight request)
        _, expected_total = self.search_store_page(start=0, count=1)
        requests_made += 1
        logger.info("Epic US Store reported total offers: %d", expected_total)

        # Queue entries: (start_ms, end_ms, price_range)
        queue: list[tuple[int | None, int | None, str | None]] = [
            (s, e, None) for s, e in build_initial_date_buckets(now)
        ]

        min_epoch_ms = dt_to_ms(datetime(2015, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc))
        sentinel_2099_ms = dt_to_ms(datetime(2099, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc))

        while queue:
            if max_requests is not None and requests_made >= max_requests:
                logger.info("Reached max_requests=%d cap; stopping full harvest early.", max_requests)
                break

            start_ms, end_ms, price_range = queue.pop(0)
            eff_filter = format_effective_date_range(start_ms, end_ms)

            # Fetch page 0 directly with page_size so leaf buckets save a probe request
            first_elements, bucket_total = self.search_store_page(
                start=0,
                count=self.config.page_size,
                effective_date=eff_filter,
                price_range=price_range,
                sort_by="effectiveDate",
                sort_dir="ASC",
            )
            requests_made += 1
            buckets_visited += 1

            if bucket_total == 0:
                continue

            if bucket_total > self.config.max_bucket_size:
                split_children = self._split_bucket(
                    start_ms,
                    end_ms,
                    price_range,
                    min_epoch_ms=min_epoch_ms,
                    sentinel_2099_ms=sentinel_2099_ms,
                )
                if split_children:
                    logger.info(
                        "Bisecting bucket effectiveDate=%s priceRange=%s (total=%d > %d) into %d sub-buckets",
                        eff_filter,
                        price_range,
                        bucket_total,
                        self.config.max_bucket_size,
                        len(split_children),
                    )
                    queue = split_children + queue
                    continue
                logger.warning(
                    "Irreducible overflow bucket effectiveDate=%s priceRange=%s (total=%d > %d); capping at %d",
                    eff_filter,
                    price_range,
                    bucket_total,
                    self.config.max_bucket_size,
                    self.config.max_bucket_size,
                )
                overflow_buckets += 1

            for el in first_elements:
                oid = str(el.get("id") or "").strip()
                if oid:
                    offers_by_id[oid] = el

            effective_cap = min(bucket_total, self.config.max_bucket_size)
            offset = len(first_elements)
            while offset < effective_cap:
                if max_requests is not None and requests_made >= max_requests:
                    break
                page_els, _ = self.search_store_page(
                    start=offset,
                    count=self.config.page_size,
                    effective_date=eff_filter,
                    price_range=price_range,
                    sort_by="effectiveDate",
                    sort_dir="ASC",
                )
                requests_made += 1
                if not page_els:
                    break
                for el in page_els:
                    oid = str(el.get("id") or "").strip()
                    if oid:
                        offers_by_id[oid] = el
                offset += len(page_els)

            logger.info(
                "Bucket effectiveDate=%s priceRange=%s: total=%d cumulative_unique=%d requests=%d",
                eff_filter,
                price_range,
                bucket_total,
                len(offers_by_id),
                requests_made,
            )

        stats = {
            "expected_total": expected_total,
            "requests_made": requests_made,
            "buckets_visited": buckets_visited,
            "overflow_buckets": overflow_buckets,
        }
        return offers_by_id, stats

    @staticmethod
    def _split_bucket(
        start_ms: int | None,
        end_ms: int | None,
        price_range: str | None,
        *,
        min_epoch_ms: int,
        sentinel_2099_ms: int,
    ) -> list[tuple[int | None, int | None, str | None]]:
        if start_ms is None and end_ms is not None:
            if end_ms > min_epoch_ms:
                mid = max(min_epoch_ms, end_ms - 365 * 86400 * 1000)
                if mid < end_ms:
                    return [(None, mid, price_range), (mid + 1, end_ms, price_range)]
            return []

        if start_ms is not None and end_ms is None:
            if start_ms < sentinel_2099_ms:
                return [
                    (start_ms, sentinel_2099_ms - 1, price_range),
                    (sentinel_2099_ms, sentinel_2099_ms, price_range),
                    (sentinel_2099_ms + 1, None, price_range),
                ]
            if start_ms == sentinel_2099_ms:
                return [
                    (sentinel_2099_ms, sentinel_2099_ms, price_range),
                    (sentinel_2099_ms + 1, None, price_range),
                ]
            return []

        if start_ms is not None and end_ms is not None:
            if end_ms > start_ms:
                mid = (start_ms + end_ms) // 2
                return [(start_ms, mid, price_range), (mid + 1, end_ms, price_range)]
            if price_range is None:
                return [(start_ms, end_ms, "[,0]"), (start_ms, end_ms, "[1,]")]
            return []

        return []

    def discover_catalog_daily(
        self,
        *,
        lookback_days: int | None = None,
        max_pages: int | None = None,
        now: datetime | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Fast bounded daily sweep sorted by lastModifiedDate DESC and releaseDate DESC."""
        ref = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        days = lookback_days if lookback_days is not None else self.config.daily_lookback_days
        page_limit = max_pages if max_pages is not None else self.config.daily_max_pages
        cutoff = ref - timedelta(days=days)

        offers_by_id: dict[str, dict[str, Any]] = {}

        # Feed 1: recently modified or newly created offers
        for page_idx in range(page_limit):
            offset = page_idx * self.config.page_size
            if offset >= self.config.max_bucket_size:
                break
            elements, total = self.search_store_page(
                start=offset,
                count=self.config.page_size,
                sort_by="lastModifiedDate",
                sort_dir="DESC",
            )
            if not elements:
                break
            oldest_seen: datetime | None = None
            for el in elements:
                oid = str(el.get("id") or "").strip()
                if oid:
                    offers_by_id[oid] = el
                mod_dt = parse_iso_ts(el.get("lastModifiedDate"))
                if mod_dt is not None and (oldest_seen is None or mod_dt < oldest_seen):
                    oldest_seen = mod_dt
            if oldest_seen is not None and oldest_seen < cutoff:
                break
            if offset + len(elements) >= total:
                break

        # Feed 2: upcoming / pre-order + recently released offers
        for page_idx in range(page_limit):
            offset = page_idx * self.config.page_size
            if offset >= self.config.max_bucket_size:
                break
            elements, total = self.search_store_page(
                start=offset,
                count=self.config.page_size,
                sort_by="releaseDate",
                sort_dir="DESC",
            )
            if not elements:
                break
            valid_dates_on_page: list[datetime] = []
            for el in elements:
                oid = str(el.get("id") or "").strip()
                if oid:
                    offers_by_id[oid] = el
                rel_dt = parse_iso_ts(el.get("releaseDate"))
                if rel_dt is not None:
                    valid_dates_on_page.append(rel_dt)
            if valid_dates_on_page and max(valid_dates_on_page) < cutoff:
                break
            if offset + len(elements) >= total:
                break

        return offers_by_id

    def fetch_sandboxes_batch(self, namespaces: list[str]) -> dict[str, dict[str, Any]]:
        """Fetch RatingsPolls, Achievement, and StoreConfiguration for a batch of sandboxes."""
        clean_ns = [str(ns).strip() for ns in namespaces if str(ns).strip()]
        if not clean_ns:
            return {}

        query = build_sandbox_batch_query(clean_ns, locale=self.config.locale)
        try:
            payload = self._graphql(query, retry_on_null_data=True)
        except EpicForbiddenError:
            raise
        except (RuntimeError, requests.RequestException):
            if len(clean_ns) <= 1:
                raise
            mid = len(clean_ns) // 2
            logger.warning(
                "Sandbox batch of %d failed; splitting into %d + %d",
                len(clean_ns),
                mid,
                len(clean_ns) - mid,
            )
            left = self.fetch_sandboxes_batch(clean_ns[:mid])
            right = self.fetch_sandboxes_batch(clean_ns[mid:])
            left.update(right)
            return left

        data = payload.get("data") or {}
        rp_block = data.get("RatingsPolls") or {}
        ach_block = data.get("Achievement") or {}
        prod_block = data.get("Product") or {}

        results: dict[str, dict[str, Any]] = {}
        for idx, ns in enumerate(clean_ns):
            results[ns] = {
                "namespace": ns,
                "ratings_polls": rp_block.get(f"r{idx}"),
                "achievements": ach_block.get(f"a{idx}"),
                "sandbox_product": prod_block.get(f"p{idx}"),
            }
        return results
