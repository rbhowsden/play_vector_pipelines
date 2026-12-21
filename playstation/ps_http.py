import json

import requests

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)

GRAPHQL_URL = "https://web.np.playstation.com/api/graphql/v1/op"
ALL_GAMES_CATEGORY_ID = "28c9c2b2-cecc-415c-9a08-482a605cb104"
CATEGORY_GRID_PERSISTED_HASH = (
    "88c0b9a1273c6d320c51cd73e390924e21ae28bf09f01cde8b84b1034b16cd03"
)

GRAPHQL_HEADERS = {
    "accept": "application/json",
    "content-type": "application/json",
    "apollographql-client-name": "@sie-ppr-web-store/app",
    "apollographql-client-version": "0.113.0",
    "origin": "https://store.playstation.com",
    "referer": "https://store.playstation.com/",
    "user-agent": USER_AGENT,
    "x-psn-app-ver": "@sie-ppr-web-store/app/0.113.0-",
    "x-psn-store-locale-override": "en-US",
}


def verify_store_api():
    variables = {
        "id": ALL_GAMES_CATEGORY_ID,
        "pageArgs": {"size": 1, "offset": 0},
        "sortBy": {"name": "conceptReleaseDate", "isAscending": False},
        "filterBy": ["webBasePrice:0-199"],
        "facetOptions": [],
        "maxResults": None,
    }
    extensions = {"persistedQuery": {"version": 1, "sha256Hash": CATEGORY_GRID_PERSISTED_HASH}}
    params = {
        "operationName": "categoryGridRetrieve",
        "variables": json.dumps(variables, separators=(",", ":")),
        "extensions": json.dumps(extensions, separators=(",", ":")),
    }
    try:
        response = requests.get(GRAPHQL_URL, params=params, headers=GRAPHQL_HEADERS, timeout=15)
        response.raise_for_status()
        return "data" in response.json()
    except Exception:
        return False
