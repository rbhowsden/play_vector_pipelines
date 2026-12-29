from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


@dataclass(frozen=True)
class Config:
    gcp_project: str
    bq_dataset: str
    bq_location: str
    country: str
    locale: str
    page_size: int
    max_bucket_size: int
    catalog_flush_size: int
    details_batch_size: int
    details_flush_size: int
    request_interval_seconds: float
    daily_lookback_days: int
    daily_max_pages: int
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
        bq_dataset = os.environ.get("BQ_DATASET", "epic_raw").strip() or "epic_raw"
        bq_location = os.environ.get("BQ_LOCATION", "US").strip() or "US"
        country = os.environ.get("EPIC_COUNTRY", "US").strip().upper() or "US"
        locale = os.environ.get("EPIC_LOCALE", "en-US").strip() or "en-US"
        page_size = int(os.environ.get("EPIC_PAGE_SIZE", "40"))
        max_bucket_size = int(os.environ.get("EPIC_MAX_BUCKET_SIZE", "7000"))
        catalog_flush_size = int(os.environ.get("EPIC_CATALOG_FLUSH_SIZE", "5000"))
        details_batch_size = int(os.environ.get("EPIC_DETAILS_BATCH_SIZE", "15"))
        details_flush_size = int(os.environ.get("EPIC_DETAILS_FLUSH_SIZE", "500"))
        request_interval_seconds = float(
            os.environ.get("EPIC_REQUEST_INTERVAL_SECONDS", "0.20")
        )
        daily_lookback_days = int(os.environ.get("EPIC_DAILY_LOOKBACK_DAYS", "30"))
        daily_max_pages = int(os.environ.get("EPIC_DAILY_MAX_PAGES", "120"))
        timeout_seconds = int(os.environ.get("EPIC_TIMEOUT_SECONDS", "30"))
        max_retries = int(os.environ.get("EPIC_MAX_RETRIES", "3"))

        if not (1 <= page_size <= 40):
            raise ValueError("EPIC_PAGE_SIZE must be between 1 and 40.")
        if not (40 <= max_bucket_size <= 9500):
            raise ValueError("EPIC_MAX_BUCKET_SIZE must be between 40 and 9500.")
        if catalog_flush_size < 1:
            raise ValueError("EPIC_CATALOG_FLUSH_SIZE must be >= 1.")
        if not (1 <= details_batch_size <= 25):
            raise ValueError("EPIC_DETAILS_BATCH_SIZE must be between 1 and 25.")
        if details_flush_size < 1:
            raise ValueError("EPIC_DETAILS_FLUSH_SIZE must be >= 1.")
        if request_interval_seconds < 0:
            raise ValueError("EPIC_REQUEST_INTERVAL_SECONDS must be >= 0.")
        if daily_lookback_days < 1:
            raise ValueError("EPIC_DAILY_LOOKBACK_DAYS must be >= 1.")
        if daily_max_pages < 1:
            raise ValueError("EPIC_DAILY_MAX_PAGES must be >= 1.")
        if timeout_seconds < 1:
            raise ValueError("EPIC_TIMEOUT_SECONDS must be >= 1.")
        if max_retries < 0:
            raise ValueError("EPIC_MAX_RETRIES must be >= 0.")

        return cls(
            gcp_project=gcp_project,
            bq_dataset=bq_dataset,
            bq_location=bq_location,
            country=country,
            locale=locale,
            page_size=page_size,
            max_bucket_size=max_bucket_size,
            catalog_flush_size=catalog_flush_size,
            details_batch_size=details_batch_size,
            details_flush_size=details_flush_size,
            request_interval_seconds=request_interval_seconds,
            daily_lookback_days=daily_lookback_days,
            daily_max_pages=daily_max_pages,
            timeout_seconds=timeout_seconds,
            max_retries=max_retries,
        )
