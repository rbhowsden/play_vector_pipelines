from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

DEFAULT_ALGOLIA_APP_ID = "U3B6GR4UA3"
DEFAULT_ALGOLIA_API_KEY = "a29c6927638bfd8cee23993e51e721c9"
DEFAULT_ALGOLIA_INDEX = "store_game_en_us"
DEFAULT_ALGOLIA_RELEASE_INDEX = "store_game_en_us_release_des"


@dataclass(frozen=True)
class Config:
    gcp_project: str
    bq_dataset: str
    bq_location: str
    algolia_app_id: str
    algolia_api_key: str
    algolia_index: str
    algolia_release_index: str
    catalog_flush_size: int
    details_flush_size: int
    algolia_interval_seconds: float
    details_interval_seconds: float
    daily_lookback_days: int
    timeout_seconds: int
    max_retries: int

    @property
    def bq_dataset_id(self) -> str:
        return f"{self.gcp_project}.{self.bq_dataset}"

    @classmethod
    def from_env(cls, *, env_file: Path | str | None = None) -> Config:
        if env_file is not None:
            load_dotenv(env_file, override=False)
        else:
            load_dotenv(override=False)

        gcp_project = (
            os.environ.get("GCP_PROJECT")
            or os.environ.get("GCP_PROJECT_ID")
            or "play-vector"
        ).strip()
        bq_dataset = os.environ.get("BQ_DATASET", "nintendo_raw").strip() or "nintendo_raw"
        bq_location = os.environ.get("BQ_LOCATION", "US").strip() or "US"
        algolia_app_id = (
            os.environ.get("NINTENDO_ALGOLIA_APP_ID", DEFAULT_ALGOLIA_APP_ID).strip()
            or DEFAULT_ALGOLIA_APP_ID
        )
        algolia_api_key = (
            os.environ.get("NINTENDO_ALGOLIA_API_KEY", DEFAULT_ALGOLIA_API_KEY).strip()
            or DEFAULT_ALGOLIA_API_KEY
        )
        algolia_index = (
            os.environ.get("NINTENDO_ALGOLIA_INDEX", DEFAULT_ALGOLIA_INDEX).strip()
            or DEFAULT_ALGOLIA_INDEX
        )
        algolia_release_index = (
            os.environ.get("NINTENDO_ALGOLIA_RELEASE_INDEX", DEFAULT_ALGOLIA_RELEASE_INDEX).strip()
            or DEFAULT_ALGOLIA_RELEASE_INDEX
        )
        catalog_flush_size = int(os.environ.get("NINTENDO_CATALOG_FLUSH_SIZE", "5000"))
        details_flush_size = int(os.environ.get("NINTENDO_DETAILS_FLUSH_SIZE", "500"))
        algolia_interval_seconds = float(
            os.environ.get("NINTENDO_ALGOLIA_INTERVAL_SECONDS", "0.05")
        )
        details_interval_seconds = float(
            os.environ.get("NINTENDO_DETAILS_INTERVAL_SECONDS", "0.25")
        )
        daily_lookback_days = int(os.environ.get("NINTENDO_DAILY_LOOKBACK_DAYS", "30"))
        timeout_seconds = int(os.environ.get("NINTENDO_TIMEOUT_SECONDS", "30"))
        max_retries = int(os.environ.get("NINTENDO_MAX_RETRIES", "3"))

        if catalog_flush_size < 1:
            raise ValueError("NINTENDO_CATALOG_FLUSH_SIZE must be >= 1.")
        if details_flush_size < 1:
            raise ValueError("NINTENDO_DETAILS_FLUSH_SIZE must be >= 1.")
        if algolia_interval_seconds < 0:
            raise ValueError("NINTENDO_ALGOLIA_INTERVAL_SECONDS must be >= 0.")
        if details_interval_seconds < 0:
            raise ValueError("NINTENDO_DETAILS_INTERVAL_SECONDS must be >= 0.")
        if daily_lookback_days < 1:
            raise ValueError("NINTENDO_DAILY_LOOKBACK_DAYS must be >= 1.")
        if timeout_seconds < 1:
            raise ValueError("NINTENDO_TIMEOUT_SECONDS must be >= 1.")
        if max_retries < 0:
            raise ValueError("NINTENDO_MAX_RETRIES must be >= 0.")

        return cls(
            gcp_project=gcp_project,
            bq_dataset=bq_dataset,
            bq_location=bq_location,
            algolia_app_id=algolia_app_id,
            algolia_api_key=algolia_api_key,
            algolia_index=algolia_index,
            algolia_release_index=algolia_release_index,
            catalog_flush_size=catalog_flush_size,
            details_flush_size=details_flush_size,
            algolia_interval_seconds=algolia_interval_seconds,
            details_interval_seconds=details_interval_seconds,
            daily_lookback_days=daily_lookback_days,
            timeout_seconds=timeout_seconds,
            max_retries=max_retries,
        )
