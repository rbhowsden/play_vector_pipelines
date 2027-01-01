"""Configuration loader for the Steam -> BigQuery pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


def _parse_bool(raw: str | None, default: bool) -> bool:
    if raw is None or raw == "":
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y", "on"}


@dataclass(frozen=True)
class Settings:
    """Runtime settings loaded from environment variables (and optional .env)."""

    steam_api_key: str
    gcp_project_id: str | None
    bq_dataset: str
    bq_location: str
    request_interval_seconds: float
    lookback_seconds: int
    applist_page_size: int
    include_games: bool
    include_dlc: bool
    include_software: bool
    include_videos: bool
    include_hardware: bool
    bq_staging_dataset: str = "steam_staging"
    details_batch_size: int = 100
    details_flush_size: int = 2500
    details_language: str = "english"
    details_country_code: str = "US"
    reviews_interval_seconds: float = 0.5
    reviews_flush_size: int = 100000
    reviews_overlap_seconds: int = 300

    @property
    def bq_dataset_id(self) -> str:
        if not self.gcp_project_id:
            raise ValueError("GCP_PROJECT_ID is required for BigQuery operations.")
        return f"{self.gcp_project_id}.{self.bq_dataset}"

    @property
    def bq_staging_dataset_id(self) -> str:
        if not self.gcp_project_id:
            raise ValueError("GCP_PROJECT_ID is required for BigQuery operations.")
        return f"{self.gcp_project_id}.{self.bq_staging_dataset}"

    @classmethod
    def from_env(
        cls,
        *,
        env_file: Path | str | None = None,
        require_bigquery: bool = True,
        require_steam_api_key: bool = True,
    ) -> Settings:
        """Load settings from `.env` (if present) and environment variables."""
        if env_file is not None:
            load_dotenv(env_file, override=False)
        else:
            load_dotenv(override=False)

        steam_api_key = os.getenv("STEAM_API_KEY", "").strip()
        if require_steam_api_key and not steam_api_key:
            raise ValueError(
                "STEAM_API_KEY is required. Set it in your environment or in a local .env file."
            )

        gcp_project_id = os.getenv("GCP_PROJECT_ID", "").strip() or None
        if require_bigquery and not gcp_project_id:
            raise ValueError(
                "GCP_PROJECT_ID is required unless running with --dry-run."
            )

        bq_dataset = os.getenv("BQ_DATASET", "steam_raw").strip()
        bq_staging_dataset = os.getenv("BQ_STAGING_DATASET", "steam_staging").strip() or "steam_staging"
        bq_location = os.getenv("BQ_LOCATION", "US").strip()
        request_interval = float(os.getenv("STEAM_REQUEST_INTERVAL_SECONDS", "1.0"))
        lookback_seconds = int(os.getenv("STEAM_LOOKBACK_SECONDS", "3600"))
        page_size = int(os.getenv("STEAM_APPLIST_PAGE_SIZE", "50000"))
        details_batch_size = int(os.getenv("STEAM_DETAILS_BATCH_SIZE", "100"))
        details_flush_size = int(os.getenv("STEAM_DETAILS_FLUSH_SIZE", "2500"))
        details_language = os.getenv("STEAM_LANGUAGE", "english").strip() or "english"
        details_country_code = os.getenv("STEAM_COUNTRY_CODE", "US").strip() or "US"
        reviews_interval = float(os.getenv("STEAM_REVIEWS_INTERVAL_SECONDS", "0.5"))
        reviews_flush_size = int(os.getenv("STEAM_REVIEWS_FLUSH_SIZE", "100000"))
        reviews_overlap_seconds = int(os.getenv("STEAM_REVIEWS_OVERLAP_SECONDS", "300"))

        if not (1 <= page_size <= 50000):
            raise ValueError("STEAM_APPLIST_PAGE_SIZE must be between 1 and 50000.")
        if not (1 <= details_batch_size <= 200):
            raise ValueError("STEAM_DETAILS_BATCH_SIZE must be between 1 and 200.")
        if details_flush_size < 1:
            raise ValueError("STEAM_DETAILS_FLUSH_SIZE must be >= 1.")
        if request_interval < 0:
            raise ValueError("STEAM_REQUEST_INTERVAL_SECONDS must be >= 0.")
        if reviews_interval < 0:
            raise ValueError("STEAM_REVIEWS_INTERVAL_SECONDS must be >= 0.")
        if reviews_flush_size < 1:
            raise ValueError("STEAM_REVIEWS_FLUSH_SIZE must be >= 1.")
        if reviews_overlap_seconds < 0:
            raise ValueError("STEAM_REVIEWS_OVERLAP_SECONDS must be >= 0.")
        if lookback_seconds < 0:
            raise ValueError("STEAM_LOOKBACK_SECONDS must be >= 0.")

        return cls(
            steam_api_key=steam_api_key,
            gcp_project_id=gcp_project_id,
            bq_dataset=bq_dataset,
            bq_staging_dataset=bq_staging_dataset,
            bq_location=bq_location,
            request_interval_seconds=request_interval,
            lookback_seconds=lookback_seconds,
            applist_page_size=page_size,
            include_games=_parse_bool(os.getenv("STEAM_INCLUDE_GAMES"), True),
            include_dlc=_parse_bool(os.getenv("STEAM_INCLUDE_DLC"), False),
            include_software=_parse_bool(os.getenv("STEAM_INCLUDE_SOFTWARE"), False),
            include_videos=_parse_bool(os.getenv("STEAM_INCLUDE_VIDEOS"), False),
            include_hardware=_parse_bool(os.getenv("STEAM_INCLUDE_HARDWARE"), False),
            details_batch_size=details_batch_size,
            details_flush_size=details_flush_size,
            details_language=details_language,
            details_country_code=details_country_code,
            reviews_interval_seconds=reviews_interval,
            reviews_flush_size=reviews_flush_size,
            reviews_overlap_seconds=reviews_overlap_seconds,
        )
