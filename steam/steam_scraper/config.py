"""Configuration loader for the Steam -> BigQuery pipeline."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


@dataclass(frozen=True)
class Settings:
    """Runtime settings loaded from environment variables (and optional .env)."""

    steam_api_key: str
    gcp_project_id: str | None
    bq_dataset: str
    bq_location: str
    request_interval_seconds: float
    bq_staging_dataset: str = "steam_staging"
    details_batch_size: int = 100
    details_flush_size: int = 2500
    details_language: str = "english"
    details_country_code: str = "US"
    reviews_interval_seconds: float = 0.5
    reviews_flush_size: int = 100000
    reviews_overlap_seconds: int = 300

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
            raise ValueError("GCP_PROJECT_ID is required.")

        return cls(
            steam_api_key=steam_api_key,
            gcp_project_id=gcp_project_id,
            bq_dataset=os.getenv("BQ_DATASET", "steam").strip() or "steam",
            bq_staging_dataset=os.getenv("BQ_STAGING_DATASET", "steam_staging").strip() or "steam_staging",
            bq_location=os.getenv("BQ_LOCATION", "US").strip(),
            request_interval_seconds=float(os.getenv("STEAM_REQUEST_INTERVAL_SECONDS", "1.0")),
            details_batch_size=int(os.getenv("STEAM_DETAILS_BATCH_SIZE", "100")),
            details_flush_size=int(os.getenv("STEAM_DETAILS_FLUSH_SIZE", "2500")),
            details_language=os.getenv("STEAM_LANGUAGE", "english").strip() or "english",
            details_country_code=os.getenv("STEAM_COUNTRY_CODE", "US").strip() or "US",
            reviews_interval_seconds=float(os.getenv("STEAM_REVIEWS_INTERVAL_SECONDS", "0.5")),
            reviews_flush_size=int(os.getenv("STEAM_REVIEWS_FLUSH_SIZE", "100000")),
            reviews_overlap_seconds=int(os.getenv("STEAM_REVIEWS_OVERLAP_SECONDS", "300")),
        )
