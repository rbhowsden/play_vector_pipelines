"""Simple exploration script for Steam API endpoints that do not require an API key.

Usage:
    python explore_steam.py              # defaults to Hades (1145360)
    python explore_steam.py 1245620      # Elden Ring
    python explore_steam.py 1145360 --save   # also save full JSON responses to ./samples/
"""

import argparse
import json
from pathlib import Path
from typing import Any

import requests

TIMEOUT = 15
SAMPLES_DIR = Path(__file__).parent / "samples"


def fetch_json(url: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
    resp = requests.get(url, params=params, timeout=TIMEOUT)
    resp.raise_for_status()
    return resp.json()


def save_sample(name: str, data: Any) -> Path:
    SAMPLES_DIR.mkdir(exist_ok=True)
    out_path = SAMPLES_DIR / f"{name}.json"
    out_path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    return out_path


def get_store_browse_item(appid: int) -> dict[str, Any]:
    """Modern batch-capable store metadata (IStoreBrowseService/GetItems/v1)."""
    payload = {
        "ids": [{"appid": appid}],
        "context": {"language": "english", "country_code": "US"},
        "data_request": {
            "include_assets": True,
            "include_release": True,
            "include_platforms": True,
            "include_tag_count": 5,
            "include_reviews": True,
            "include_basic_info": True,
        },
    }
    return fetch_json(
        "https://api.steampowered.com/IStoreBrowseService/GetItems/v1/",
        params={"input_json": json.dumps(payload)},
    )


def get_app_details(appid: int) -> dict[str, Any]:
    """Legacy storefront metadata (store.steampowered.com/api/appdetails)."""
    return fetch_json(
        "https://store.steampowered.com/api/appdetails",
        params={"appids": appid, "cc": "us", "l": "english"},
    )


def get_app_reviews(appid: int, count: int = 3) -> dict[str, Any]:
    """User reviews via IUserReviewsService/GetAppReviews/v1 (no key = stricter rate limit)."""
    payload = {
        "appid": appid,
        "languages": ["english"],
        "num_per_page": count,
    }
    return fetch_json(
        "https://api.steampowered.com/IUserReviewsService/GetAppReviews/v1/",
        params={"input_json": json.dumps(payload)},
    )


def get_current_players(appid: int) -> dict[str, Any]:
    """Real-time concurrent player count."""
    return fetch_json(
        "https://api.steampowered.com/ISteamUserStats/GetNumberOfCurrentPlayers/v1/",
        params={"appid": appid},
    )


def get_news(appid: int, count: int = 3) -> dict[str, Any]:
    """Recent news / patch notes."""
    return fetch_json(
        "https://api.steampowered.com/ISteamNews/GetNewsForApp/v2/",
        params={"appid": appid, "count": count, "maxlength": 200},
    )


def get_global_achievements(appid: int) -> dict[str, Any]:
    """Global achievement unlock percentages."""
    return fetch_json(
        "https://api.steampowered.com/ISteamUserStats/GetGlobalAchievementPercentagesForApp/v2/",
        params={"gameid": appid},
    )


def get_most_played_games() -> dict[str, Any]:
    """Top currently played games on Steam (global chart)."""
    return fetch_json(
        "https://api.steampowered.com/ISteamChartsService/GetMostPlayedGames/v1/",
    )


def print_section(title: str) -> None:
    print(f"\n{'=' * 70}\n{title}\n{'=' * 70}")


def run(appid: int, save: bool = False) -> None:
    endpoints = [
        ("store_browse_item", lambda: get_store_browse_item(appid)),
        ("app_details", lambda: get_app_details(appid)),
        ("app_reviews", lambda: get_app_reviews(appid, count=3)),
        ("current_players", lambda: get_current_players(appid)),
        ("news", lambda: get_news(appid, count=3)),
        ("global_achievements", lambda: get_global_achievements(appid)),
        ("most_played_games", get_most_played_games),
    ]

    results: dict[str, Any] = {}
    for name, fn in endpoints:
        try:
            data = fn()
            results[name] = data
            if save:
                path = save_sample(f"{appid}_{name}", data)
                print(f"[saved] {path.name}")
        except requests.HTTPError as e:
            body = e.response.text[:200] if e.response is not None else ""
            print(f"[ERROR] {name}: HTTP {e.response.status_code if e.response else '?'} - {body}")
        except requests.RequestException as e:
            print(f"[ERROR] {name}: {e}")

    # 1. IStoreBrowseService/GetItems
    if "store_browse_item" in results:
        print_section("1. IStoreBrowseService/GetItems/v1")
        items = results["store_browse_item"].get("response", {}).get("store_items", [])
        if items:
            item = items[0]
            print(f"Name:         {item.get('name')}")
            print(f"App ID:       {item.get('appid')}")
            price = item.get("best_purchase_option", {})
            print(f"Price:        {price.get('formatted_final_price')} (discount: {price.get('discount_pct', 0)}%)")
            reviews = item.get("reviews", {}).get("summary_filtered", {})
            print(f"Reviews:      {reviews.get('review_score_label')} ({reviews.get('percent_positive')}% of {reviews.get('review_count')})")
            print(f"Top-level keys: {list(item.keys())}")

    # 2. store.steampowered.com/api/appdetails
    if "app_details" in results:
        print_section("2. store.steampowered.com/api/appdetails")
        entry = results["app_details"].get(str(appid), {})
        if entry.get("success"):
            d = entry["data"]
            print(f"Name:         {d.get('name')}")
            print(f"Developers:   {d.get('developers')}")
            print(f"Publishers:   {d.get('publishers')}")
            print(f"Release date: {d.get('release_date', {}).get('date')}")
            print(f"Genres:       {[g['description'] for g in d.get('genres', [])]}")
            print(f"Metacritic:   {d.get('metacritic', {}).get('score')}")
            print(f"Top-level keys ({len(d)}): {list(d.keys())[:12]} ...")

    # 3. IUserReviewsService/GetAppReviews
    if "app_reviews" in results:
        print_section("3. IUserReviewsService/GetAppReviews/v1")
        resp = results["app_reviews"].get("response", results["app_reviews"])
        print(f"Response keys: {list(resp.keys())}")
        reviews = resp.get("reviews", [])
        print(f"Fetched {len(reviews)} sample review(s):")
        for i, rev in enumerate(reviews[:3], 1):
            snippet = (rev.get("review") or "").replace("\n", " ")[:120]
            voted_up = rev.get("voted_up")
            playtime = rev.get("author", {}).get("playtime_forever")
            print(f"  {i}. voted_up={voted_up} | playtime_min={playtime} | {snippet!r}")

    # 4. Current players
    if "current_players" in results:
        print_section("4. ISteamUserStats/GetNumberOfCurrentPlayers/v1")
        count = results["current_players"].get("response", {}).get("player_count")
        print(f"Current concurrent players: {count:,}" if isinstance(count, int) else count)

    # 5. News
    if "news" in results:
        print_section("5. ISteamNews/GetNewsForApp/v2")
        news_items = results["news"].get("appnews", {}).get("newsitems", [])
        for item in news_items:
            print(f"  - [{item.get('feedlabel')}] {item.get('title')}")

    # 6. Global achievements
    if "global_achievements" in results:
        print_section("6. ISteamUserStats/GetGlobalAchievementPercentagesForApp/v2")
        achs = results["global_achievements"].get("achievementpercentages", {}).get("achievements", [])
        print(f"Total achievements: {len(achs)}")
        for a in achs[:5]:
            print(f"  - {a['name']}: {float(a['percent']):.1f}%")

    # 7. Most played games
    if "most_played_games" in results:
        print_section("7. ISteamChartsService/GetMostPlayedGames/v1 (Top 5)")
        ranks = results["most_played_games"].get("response", {}).get("ranks", [])
        for r in ranks[:5]:
            print(f"  #{r['rank']}: appid={r['appid']} (peak_in_game={r.get('peak_in_game', 0):,})")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Explore keyless Steam API endpoints.")
    parser.add_argument("appid", nargs="?", type=int, default=1145360, help="Steam App ID (default: 1145360 = Hades)")
    parser.add_argument("--save", action="store_true", help="Save full JSON responses to ./samples/")
    args = parser.parse_args()
    run(args.appid, save=args.save)
