"""Unified CLI dispatcher: `python -m steam_scraper <command> [args...]`."""

from __future__ import annotations

import importlib
import sys

COMMANDS: dict[str, tuple[str, str]] = {
    "applist": ("steam_scraper.sync_applist", "Full Steam App ID catalog sync + apps_history"),
    "tags": ("steam_scraper.sync_tags", "Steam store user tags lookup table sync"),
    "categories": ("steam_scraper.sync_categories", "Steam store categories lookup table sync"),
    "details": ("steam_scraper.sync_details", "Batched store details, media, pricing (+ history), and ratings sync"),
    "daily": ("steam_scraper.daily_pipeline", "Daily catalog pipeline (applist + tags + categories + details)"),
    "reviews": ("steam_scraper.sync_reviews", "Two-track user reviews incremental + backfill sync"),
    "players": ("steam_scraper.sync_players", "Player summaries sync & player_sync_state seeding"),
    "friends": ("steam_scraper.sync_friends", "Player friend-list graph crawler"),
    "owned-games": ("steam_scraper.sync_owned_games", "Player owned-games panel + sweep snapshots"),
    "wishlist": ("steam_scraper.sync_wishlist", "Keyless player wishlist snapshots"),
}


def _print_help() -> None:
    print("Usage: python -m steam_scraper <command> [args...]\n")
    print("Available commands:")
    for cmd, (_, desc) in COMMANDS.items():
        print(f"  {cmd:<14s} {desc}")
    print("\nRun `python -m steam_scraper <command> --help` for command-specific flags.")


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    if not args or args[0] in {"-h", "--help"}:
        _print_help()
        return 0

    cmd, rest = args[0], args[1:]
    entry = COMMANDS.get(cmd)
    if entry is None:
        print(f"Unknown command: {cmd!r}\n", file=sys.stderr)
        _print_help()
        return 2

    module_name, _ = entry
    mod = importlib.import_module(module_name)
    return int(mod.main(rest))


if __name__ == "__main__":
    raise SystemExit(main())
