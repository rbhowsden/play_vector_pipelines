"""Unified CLI dispatcher: `python -m ps_scraper <command> [args...]`."""

from __future__ import annotations

import importlib
import sys

COMMANDS: dict[str, tuple[str, str]] = {
    "concepts": ("ps_scraper.sync_concepts", "PlayStation Store concept ID discovery sync"),
    "details": ("ps_scraper.sync_details", "Batched concept details, media, pricing, subscriptions, and ratings sync"),
    "products": ("ps_scraper.sync_products", "Child products (editions/bundles/DLCs) sync + history"),
    "daily": ("ps_scraper.daily_pipeline", "Daily catalog pipeline (concepts + details)"),
    "players": ("ps_scraper.sync_players", "Batched player profiles + basicPresences sync (100/call)"),
    "friends": ("ps_scraper.sync_friends", "Player friend-list graph crawler & player_sync_state seeding"),
    "owned-games": ("ps_scraper.sync_owned_games", "Player played/owned-games panel + sweep snapshots"),
}


def _print_help() -> None:
    print("Usage: python -m ps_scraper <command> [args...]\n")
    print("Available commands:")
    for cmd, (_, desc) in COMMANDS.items():
        print(f"  {cmd:<14s} {desc}")
    print("\nRun `python -m ps_scraper <command> --help` for command-specific flags.")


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
