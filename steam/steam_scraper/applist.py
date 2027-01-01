"""Client for Steam's `IStoreService/GetAppList/v1` paginated catalog endpoint."""

from __future__ import annotations

import logging
from dataclasses import dataclass

from .http_client import SteamApiError, SteamHttpClient

logger = logging.getLogger(__name__)

GET_APPLIST_URL = "https://api.steampowered.com/IStoreService/GetAppList/v1/"
APPLIST_PAGE_SIZE = 50000

APP_TYPE_FLAGS: tuple[tuple[str, str], ...] = (
    ("game", "include_games"),
    ("dlc", "include_dlc"),
    ("software", "include_software"),
    ("video", "include_videos"),
    ("hardware", "include_hardware"),
)


@dataclass(frozen=True)
class AppRecord:
    """Normalized catalog row returned by `IStoreService/GetAppList/v1`."""

    appid: int
    name: str
    app_type: str
    last_modified_unix: int
    price_change_number: int


class AppListClient:
    """Paginated fetcher for `IStoreService/GetAppList/v1` across all 5 Steam app types."""

    def __init__(self, http_client: SteamHttpClient) -> None:
        self._http = http_client

    def fetch_apps(self, *, max_results: int = APPLIST_PAGE_SIZE) -> list[AppRecord]:
        """Fetch the full catalog across all 5 app types."""
        by_appid: dict[int, AppRecord] = {}
        for app_type, flag in APP_TYPE_FLAGS:
            last_appid: int | None = None
            page = 0
            while True:
                params: dict[str, object] = {
                    "max_results": max_results,
                    **{f: "false" for _, f in APP_TYPE_FLAGS},
                    flag: "true",
                }
                if last_appid is not None:
                    params["last_appid"] = last_appid

                response = self._http.get_json(GET_APPLIST_URL, params=params, include_key=True).get("response") or {}
                raw_apps = response.get("apps") or []
                page += 1
                for item in raw_apps:
                    appid = int(item["appid"])
                    by_appid[appid] = AppRecord(
                        appid=appid,
                        name=str(item.get("name") or ""),
                        app_type=app_type,
                        last_modified_unix=int(item.get("last_modified") or 0),
                        price_change_number=int(item.get("price_change_number") or 0),
                    )

                logger.info("GetAppList [%s] page %d: %d apps", app_type, page, len(raw_apps))
                if not response.get("have_more_results") or not raw_apps:
                    break

                next_last_appid = int(response.get("last_appid") or raw_apps[-1]["appid"])
                if last_appid is not None and next_last_appid <= last_appid:
                    raise SteamApiError(f"GetAppList pagination stalled at last_appid={next_last_appid}.")
                last_appid = next_last_appid

        return list(by_appid.values())
