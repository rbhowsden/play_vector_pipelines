"""Client for Steam player-level Web API endpoints.

Covers:
- `ISteamUser/GetPlayerSummaries/v2` (batched up to 100 Steam IDs per request)
- `IPlayerService/GetOwnedGames/v1` (1 Steam ID per request)
- `ISteamUser/GetFriendList/v1` (1 Steam ID per request; HTTP 401 = private)
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Sequence

from .http_client import SteamApiError, SteamHttpClient

logger = logging.getLogger(__name__)

GET_PLAYER_SUMMARIES_URL = "https://api.steampowered.com/ISteamUser/GetPlayerSummaries/v2/"
GET_OWNED_GAMES_URL = "https://api.steampowered.com/IPlayerService/GetOwnedGames/v1/"
GET_FRIEND_LIST_URL = "https://api.steampowered.com/ISteamUser/GetFriendList/v1/"

MAX_SUMMARIES_PER_CALL = 100
VISIBILITY_PUBLIC = 3


@dataclass(frozen=True)
class PlayerSummaryRecord:
    """Normalized player profile summary from `ISteamUser/GetPlayerSummaries/v2`."""

    steamid: str
    community_visibility_state: int
    is_profile_public: bool
    profile_state: int | None
    persona_name: str | None
    profile_url: str | None
    avatar_hash: str | None
    persona_state: int | None
    comment_permission: int | None
    real_name: str | None
    primary_clan_id: str | None
    time_created_unix: int | None
    last_logoff_unix: int | None
    loc_country_code: str | None
    loc_state_code: str | None
    loc_city_id: int | None


@dataclass(frozen=True)
class OwnedGameRecord:
    """Single owned/played game entry from `IPlayerService/GetOwnedGames/v1`."""

    steamid: str
    appid: int
    playtime_forever: int
    playtime_2weeks: int | None
    playtime_windows_forever: int
    playtime_mac_forever: int
    playtime_linux_forever: int
    playtime_deck_forever: int
    rtime_last_played_unix: int | None
    playtime_disconnected: int


@dataclass(frozen=True)
class OwnedGamesResult:
    """Response wrapper distinguishing private Game Details (`is_public=False`) from empty libraries."""

    steamid: str
    is_public: bool
    game_count: int
    games: list[OwnedGameRecord]


@dataclass(frozen=True)
class FriendRecord:
    """Single friend edge from `ISteamUser/GetFriendList/v1`."""

    steamid: str
    friend_steamid: str
    relationship: str
    friend_since_unix: int | None


@dataclass(frozen=True)
class FriendListResult:
    """Response wrapper distinguishing private Friends Lists (`is_public=False`) from empty lists."""

    steamid: str
    is_public: bool
    friends: list[FriendRecord]


def _opt_int(val: Any) -> int | None:
    if val is None or val == "":
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def _opt_positive_int(val: Any) -> int | None:
    parsed = _opt_int(val)
    if parsed is None or parsed <= 0:
        return None
    return parsed


def _opt_str(val: Any) -> str | None:
    if val is None:
        return None
    s = str(val).strip()
    return s if s else None


def parse_player_summary(raw: dict[str, Any]) -> PlayerSummaryRecord:
    """Normalize a single player object from `GetPlayerSummaries`."""
    steamid = _opt_str(raw.get("steamid"))
    if not steamid:
        raise SteamApiError("Player summary missing steamid")

    vis = _opt_int(raw.get("communityvisibilitystate")) or 0
    return PlayerSummaryRecord(
        steamid=steamid,
        community_visibility_state=vis,
        is_profile_public=(vis == VISIBILITY_PUBLIC),
        profile_state=_opt_int(raw.get("profilestate")),
        persona_name=_opt_str(raw.get("personaname")),
        profile_url=_opt_str(raw.get("profileurl")),
        avatar_hash=_opt_str(raw.get("avatarhash")),
        persona_state=_opt_int(raw.get("personastate")),
        comment_permission=_opt_int(raw.get("commentpermission")),
        real_name=_opt_str(raw.get("realname")),
        primary_clan_id=_opt_str(raw.get("primaryclanid")),
        time_created_unix=_opt_positive_int(raw.get("timecreated")),
        last_logoff_unix=_opt_positive_int(raw.get("lastlogoff")),
        loc_country_code=_opt_str(raw.get("loccountrycode")),
        loc_state_code=_opt_str(raw.get("locstatecode")),
        loc_city_id=_opt_int(raw.get("loccityid")),
    )


def parse_owned_game(steamid: str, raw: dict[str, Any]) -> OwnedGameRecord:
    """Normalize a single game entry from `GetOwnedGames`."""
    appid = _opt_int(raw.get("appid"))
    if appid is None:
        raise SteamApiError(f"Owned game entry missing appid for steamid={steamid}")

    return OwnedGameRecord(
        steamid=str(steamid).strip(),
        appid=appid,
        playtime_forever=_opt_int(raw.get("playtime_forever")) or 0,
        playtime_2weeks=_opt_int(raw.get("playtime_2weeks")),
        playtime_windows_forever=_opt_int(raw.get("playtime_windows_forever")) or 0,
        playtime_mac_forever=_opt_int(raw.get("playtime_mac_forever")) or 0,
        playtime_linux_forever=_opt_int(raw.get("playtime_linux_forever")) or 0,
        playtime_deck_forever=_opt_int(raw.get("playtime_deck_forever")) or 0,
        rtime_last_played_unix=_opt_positive_int(raw.get("rtime_last_played")),
        playtime_disconnected=_opt_int(raw.get("playtime_disconnected")) or 0,
    )


def parse_friend(steamid: str, raw: dict[str, Any]) -> FriendRecord:
    """Normalize a single friend entry from `GetFriendList`."""
    friend_id = _opt_str(raw.get("steamid"))
    if not friend_id:
        raise SteamApiError(f"Friend entry missing steamid for steamid={steamid}")

    return FriendRecord(
        steamid=str(steamid).strip(),
        friend_steamid=friend_id,
        relationship=_opt_str(raw.get("relationship")) or "friend",
        friend_since_unix=_opt_positive_int(raw.get("friend_since")),
    )


class PlayersClient:
    """Client wrapping Steam's player summaries, owned games, and friends list APIs."""

    def __init__(self, http_client: SteamHttpClient) -> None:
        self._http = http_client

    def fetch_player_summaries(
        self,
        steamids: Sequence[str],
        *,
        batch_size: int = MAX_SUMMARIES_PER_CALL,
    ) -> list[PlayerSummaryRecord]:
        """Fetch player profile summaries in batches of up to 100 Steam IDs per API call."""
        if batch_size < 1 or batch_size > MAX_SUMMARIES_PER_CALL:
            raise ValueError(f"batch_size must be between 1 and {MAX_SUMMARIES_PER_CALL}")

        unique_ids = list(dict.fromkeys(str(s).strip() for s in steamids if str(s).strip()))
        if not unique_ids:
            return []

        results: list[PlayerSummaryRecord] = []
        for start in range(0, len(unique_ids), batch_size):
            chunk = unique_ids[start : start + batch_size]
            payload = self._http.get_json(
                GET_PLAYER_SUMMARIES_URL,
                params={"steamids": ",".join(chunk)},
                include_key=True,
            )
            response = payload.get("response")
            if not isinstance(response, dict):
                raise SteamApiError("Unexpected GetPlayerSummaries response structure (missing 'response' object)")
            raw_players = response.get("players") or []
            if not isinstance(raw_players, list):
                raise SteamApiError("Unexpected GetPlayerSummaries response structure ('players' is not a list)")
            for raw in raw_players:
                if isinstance(raw, dict):
                    results.append(parse_player_summary(raw))
        return results

    def fetch_owned_games(
        self,
        steamid: str,
        *,
        include_played_free_games: bool = True,
        include_appinfo: bool = False,
    ) -> OwnedGamesResult:
        """Fetch a user's owned & played games.

        Steam returns `{"response": {}}` when a user's Game Details are private,
        which is mapped to `OwnedGamesResult(is_public=False, game_count=0, games=[])`.
        """
        sid = str(steamid).strip()
        if not sid:
            raise ValueError("steamid must be non-empty")

        params: dict[str, Any] = {
            "steamid": sid,
            "include_played_free_games": 1 if include_played_free_games else 0,
            "include_appinfo": 1 if include_appinfo else 0,
            "format": "json",
        }
        payload = self._http.get_json(GET_OWNED_GAMES_URL, params=params, include_key=True)
        response = payload.get("response")
        if not isinstance(response, dict):
            raise SteamApiError(f"Unexpected GetOwnedGames response for steamid={sid}")

        # Steam returns an empty `{}` object when Game Details privacy is restricted.
        if "game_count" not in response and "games" not in response:
            return OwnedGamesResult(steamid=sid, is_public=False, game_count=0, games=[])

        raw_games = response.get("games") or []
        if not isinstance(raw_games, list):
            raise SteamApiError(f"Unexpected GetOwnedGames 'games' field for steamid={sid}")

        games = [parse_owned_game(sid, g) for g in raw_games if isinstance(g, dict)]
        game_count = _opt_int(response.get("game_count"))
        if game_count is None:
            game_count = len(games)

        return OwnedGamesResult(
            steamid=sid,
            is_public=True,
            game_count=game_count,
            games=games,
        )

    def fetch_friend_list(
        self,
        steamid: str,
        *,
        relationship: str = "friend",
    ) -> FriendListResult:
        """Fetch a user's full friends list (no pagination).

        Steam returns HTTP 401 Unauthorized when a user's Friends List is private,
        which is mapped to `FriendListResult(is_public=False, friends=[])`.
        """
        sid = str(steamid).strip()
        if not sid:
            raise ValueError("steamid must be non-empty")

        try:
            payload = self._http.get_json(
                GET_FRIEND_LIST_URL,
                params={"steamid": sid, "relationship": relationship},
                include_key=True,
            )
        except SteamApiError as exc:
            if exc.status_code == 401:
                return FriendListResult(steamid=sid, is_public=False, friends=[])
            raise

        friendslist = payload.get("friendslist")
        if not isinstance(friendslist, dict):
            return FriendListResult(steamid=sid, is_public=False, friends=[])

        raw_friends = friendslist.get("friends") or []
        if not isinstance(raw_friends, list):
            raise SteamApiError(f"Unexpected GetFriendList 'friends' field for steamid={sid}")

        friends = [parse_friend(sid, f) for f in raw_friends if isinstance(f, dict)]
        return FriendListResult(steamid=sid, is_public=True, friends=friends)
