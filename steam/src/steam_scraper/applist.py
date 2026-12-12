"""Client for Steam's `IStoreService/GetAppList/v1` paginated catalog endpoint."""

from __future__ import annotations

import logging
from dataclasses import dataclass

from .http_client import SteamApiError, SteamHttpClient

logger = logging.getLogger(__name__)

GET_APPLIST_URL = "https://api.steampowered.com/IStoreService/GetAppList/v1/"

_TYPE_TO_FLAG: dict[str, str] = {
    "game": "include_games",
    "dlc": "include_dlc",
    "software": "include_software",
    "video": "include_videos",
    "hardware": "include_hardware",
}


@dataclass(frozen=True)
class AppRecord:
    """Normalized catalog row returned by `IStoreService/GetAppList/v1`."""

    appid: int
    name: str
    app_type: str
    last_modified_unix: int
    price_change_number: int


@dataclass(frozen=True)
class AppListFilters:
    """Catalog type flags passed to `IStoreService/GetAppList/v1`."""

    include_games: bool = True
    include_dlc: bool = False
    include_software: bool = False
    include_videos: bool = False
    include_hardware: bool = False

    def enabled_types(self) -> list[str]:
        types: list[str] = []
        if self.include_games:
            types.append("game")
        if self.include_dlc:
            types.append("dlc")
        if self.include_software:
            types.append("software")
        if self.include_videos:
            types.append("video")
        if self.include_hardware:
            types.append("hardware")
        return types


class AppListClient:
    """Paginated fetcher for `IStoreService/GetAppList/v1`."""

    def __init__(self, http_client: SteamHttpClient) -> None:
        self._http = http_client

    def fetch_apps(
        self,
        *,
        filters: AppListFilters | None = None,
        if_modified_since: int | None = None,
        max_results: int = 50000,
        max_pages: int | None = None,
    ) -> list[AppRecord]:
        """Fetch all matching apps, querying each enabled app type cleanly so `app_type` is exact."""
        active_filters = filters or AppListFilters()
        enabled_types = active_filters.enabled_types()
        if not enabled_types:
            raise ValueError("At least one app type filter (e.g. include_games) must be enabled.")

        deduped: dict[int, AppRecord] = {}
        for app_type in enabled_types:
            records = self._fetch_single_type(
                app_type=app_type,
                if_modified_since=if_modified_since,
                max_results=max_results,
                max_pages=max_pages,
            )
            for rec in records:
                existing = deduped.get(rec.appid)
                if existing is None or rec.last_modified_unix >= existing.last_modified_unix:
                    # Preserve "game" classification if an app ever appears in multiple buckets.
                    if existing is not None and existing.app_type == "game" and rec.app_type != "game":
                        deduped[rec.appid] = AppRecord(
                            appid=rec.appid,
                            name=rec.name,
                            app_type="game",
                            last_modified_unix=rec.last_modified_unix,
                            price_change_number=max(existing.price_change_number, rec.price_change_number),
                        )
                    else:
                        deduped[rec.appid] = rec

        return sorted(deduped.values(), key=lambda r: r.appid)

    def _fetch_single_type(
        self,
        *,
        app_type: str,
        if_modified_since: int | None,
        max_results: int,
        max_pages: int | None,
    ) -> list[AppRecord]:
        records: list[AppRecord] = []
        last_appid: int | None = None
        page = 0

        while True:
            if max_pages is not None and page >= max_pages:
                logger.info(
                    "Reached max_pages=%d for app_type=%s; stopping early with %d apps.",
                    max_pages,
                    app_type,
                    len(records),
                )
                break

            params: dict[str, object] = {
                "max_results": max_results,
                "include_games": "false",
                "include_dlc": "false",
                "include_software": "false",
                "include_videos": "false",
                "include_hardware": "false",
            }
            params[_TYPE_TO_FLAG[app_type]] = "true"
            if if_modified_since is not None:
                params["if_modified_since"] = int(if_modified_since)
            if last_appid is not None:
                params["last_appid"] = last_appid

            payload = self._http.get_json(GET_APPLIST_URL, params=params, include_key=True)
            response = payload.get("response")
            if not isinstance(response, dict):
                raise SteamApiError(
                    f"Unexpected GetAppList response structure (missing 'response' object): {list(payload.keys())}"
                )

            raw_apps = response.get("apps") or []
            page += 1
            for item in raw_apps:
                records.append(
                    AppRecord(
                        appid=int(item["appid"]),
                        name=str(item.get("name") or ""),
                        app_type=app_type,
                        last_modified_unix=int(item.get("last_modified") or 0),
                        price_change_number=int(item.get("price_change_number") or 0),
                    )
                )

            have_more = bool(response.get("have_more_results", False))
            next_last_appid = response.get("last_appid")
            logger.info(
                "GetAppList [%s] page %d: fetched %d apps (total=%d, have_more=%s, last_appid=%s)",
                app_type,
                page,
                len(raw_apps),
                len(records),
                have_more,
                next_last_appid,
            )

            if not have_more or not raw_apps:
                break

            if next_last_appid is None:
                next_last_appid = raw_apps[-1]["appid"]
            next_last_appid_int = int(next_last_appid)

            if last_appid is not None and next_last_appid_int <= last_appid:
                raise SteamApiError(
                    f"GetAppList pagination stalled at last_appid={next_last_appid_int} "
                    f"(previous={last_appid})."
                )
            last_appid = next_last_appid_int

        return records
