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
        """Fetch the full catalog across all 5 app types so `app_type` is exact."""
        deduped: dict[int, AppRecord] = {}
        for app_type, flag in APP_TYPE_FLAGS:
            for rec in self._fetch_single_type(app_type=app_type, flag=flag, max_results=max_results):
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
        flag: str,
        max_results: int,
    ) -> list[AppRecord]:
        records: list[AppRecord] = []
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

            next_last_appid_int = int(next_last_appid if next_last_appid is not None else raw_apps[-1]["appid"])
            if last_appid is not None and next_last_appid_int <= last_appid:
                raise SteamApiError(
                    f"GetAppList pagination stalled at last_appid={next_last_appid_int} "
                    f"(previous={last_appid})."
                )
            last_appid = next_last_appid_int

        return records
