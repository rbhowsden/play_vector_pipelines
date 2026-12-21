import json
import re
import sys
import time
from pathlib import Path
from urllib.parse import urlparse

import requests

from ps_http import USER_AGENT, GRAPHQL_URL, ALL_GAMES_CATEGORY_ID, CATEGORY_GRID_PERSISTED_HASH, GRAPHQL_HEADERS

PAGE_SIZE = 1000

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

NEXT_DATA_RE = re.compile(
    r'<script id="__NEXT_DATA__" type="application/json">(.*?)</script>', re.S
)
EMBEDDED_SCRIPT_RE = re.compile(r"<script[^>]*>(.*?)</script>", re.S)

MEDIA_DIR = Path(__file__).parent / "media"


def discover_concept_ids(filters=None, request_delay=0.2):
    if filters is None:
        filters = [f"webBasePrice:{b}" for b in PRICE_BUCKETS]
    concept_ids = set()
    for filter_value in filters:
        offset = 0
        while True:
            page = _category_grid_page(filter_value, offset)
            concept_ids.update(concept["id"] for concept in page["concepts"])
            if page["pageInfo"]["isLast"]:
                break
            offset += PAGE_SIZE
            time.sleep(request_delay)
    return sorted(concept_ids)


def get_title_metadata(concept_id, locale="en-us"):
    url = f"https://store.playstation.com/{locale}/concept/{concept_id}"
    response = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=15)
    response.raise_for_status()

    next_data = _extract_json(NEXT_DATA_RE, response.text)
    batarangs = next_data["props"]["pageProps"]["batarangs"]

    rating_cache = _widget_cache(batarangs, "star-rating")
    concept = rating_cache[f"Concept:{concept_id}"]
    product_ref = concept["defaultProduct"]["__ref"]
    product = rating_cache[product_ref]
    star_rating = product["starRating"]

    info_product = _widget_cache(batarangs, "info")[product_ref]
    descriptions = {
        entry["type"]: entry["value"] for entry in info_product.get("descriptions", [])
    }
    genres = list(dict.fromkeys(g["value"] for g in info_product.get("localizedGenres", [])))

    content_rating = _widget_cache(batarangs, "content-rating")[product_ref].get("contentRating") or {}

    media_items = _widget_cache(batarangs, "media-carousel")[product_ref].get("media", [])
    main_image_url = _pick_media_url(media_items, "MASTER") or _pick_media_url(media_items, "BACKGROUND")
    screenshot_urls = [
        item["url"]
        for item in media_items
        if item.get("role") == "SCREENSHOT" and item.get("type") == "IMAGE"
    ]

    cta = next(
        (v for v in _widget_cache(batarangs, "cta").values() if v.get("__typename") == "GameCTA"), {}
    )
    price_display = cta.get("local", {}).get("priceOrText")
    if not price_display:
        price = None
    elif price_display.strip().lower() == "free":
        price = 0.0
    else:
        match = re.search(r"[\d,]+\.?\d*", price_display)
        price = float(match.group(0).replace(",", "")) if match else None

    media_dir = _download_media(concept_id, main_image_url, screenshot_urls)

    return {
        "concept_id": concept_id,
        "name": product.get("name"),
        "tagline": descriptions.get("SHORT"),
        "description": descriptions.get("LONG"),
        "publisher": info_product.get("publisherName"),
        "release_date": info_product.get("releaseDate"),
        "genres": genres,
        "platforms": info_product.get("platforms"),
        "price_display": price_display,
        "price": price,
        "content_rating": {
            "authority": content_rating.get("authority"),
            "name": content_rating.get("name"),
            "description": content_rating.get("description"),
            "descriptors": [
                d["description"] for d in content_rating.get("descriptors", [])
            ],
        },
        "average_rating": star_rating.get("averageRating"),
        "total_ratings_count": star_rating.get("totalRatingsCount"),
        "ratings_distribution": {
            entry["rating"]: entry["percentageRaw"]
            for entry in star_rating.get("ratingsDistribution", [])
        },
        "main_image_url": main_image_url,
        "screenshot_urls": screenshot_urls,
        "media_dir": str(media_dir),
    }


def _category_grid_page(filter_value, offset):
    variables = {
        "id": ALL_GAMES_CATEGORY_ID,
        "pageArgs": {"size": PAGE_SIZE, "offset": offset},
        "sortBy": {"name": "conceptReleaseDate", "isAscending": False},
        "filterBy": [filter_value],
        "facetOptions": [],
        "maxResults": None,
    }
    extensions = {
        "persistedQuery": {"version": 1, "sha256Hash": CATEGORY_GRID_PERSISTED_HASH}
    }
    params = {
        "operationName": "categoryGridRetrieve",
        "variables": json.dumps(variables, separators=(",", ":")),
        "extensions": json.dumps(extensions, separators=(",", ":")),
    }
    response = requests.get(GRAPHQL_URL, params=params, headers=GRAPHQL_HEADERS, timeout=15)
    response.raise_for_status()
    return response.json()["data"]["categoryGridRetrieve"]


def _widget_cache(batarangs, widget_name):
    widget_html = batarangs[widget_name]["text"]
    widget_data = _extract_json(EMBEDDED_SCRIPT_RE, widget_html)
    return widget_data["cache"]


def _pick_media_url(media_items, role):
    for item in media_items:
        if item.get("role") == role and item.get("type") == "IMAGE":
            return item.get("url")
    return None


def _download_media(concept_id, main_image_url, screenshot_urls):
    out_dir = MEDIA_DIR / concept_id
    out_dir.mkdir(parents=True, exist_ok=True)

    if main_image_url:
        _download_file(main_image_url, out_dir / f"main{_url_extension(main_image_url)}")

    for index, screenshot_url in enumerate(screenshot_urls, start=1):
        _download_file(
            screenshot_url,
            out_dir / f"screenshot_{index:02d}{_url_extension(screenshot_url)}",
        )

    return out_dir


def _url_extension(url):
    suffix = Path(urlparse(url).path).suffix
    return suffix if suffix else ".jpg"


def _download_file(url, dest):
    if dest.exists():
        return
    response = requests.get(url, headers={"User-Agent": USER_AGENT}, timeout=15)
    response.raise_for_status()
    dest.write_bytes(response.content)


def _extract_json(pattern, text):
    match = pattern.search(text)
    return json.loads(match.group(1))


if __name__ == "__main__":
    metadata = get_title_metadata(sys.argv[1])
    print(json.dumps(metadata, indent=2))
