from __future__ import annotations

import os
from dataclasses import dataclass


def _load_npsso() -> str:
    value = os.environ.get("PSN_NPSSO", "").strip()
    if value:
        return value
    if os.name == "nt":
        try:
            import winreg

            with winreg.OpenKey(winreg.HKEY_CURRENT_USER, "Environment") as key:
                reg_val, _ = winreg.QueryValueEx(key, "PSN_NPSSO")
                if isinstance(reg_val, str) and reg_val.strip():
                    return reg_val.strip()
        except OSError:
            pass
    raise RuntimeError(
        "PSN_NPSSO environment variable is not set. "
        "Sign in at playstation.com, fetch https://ca.account.sony.com/api/v1/ssocookie, "
        "and set PSN_NPSSO to the 64-character npsso value."
    )


@dataclass(frozen=True)
class Config:
    gcp_project: str
    bq_dataset: str
    legacy_gcp_project: str
    legacy_bq_dataset: str
    psn_npsso: str
    country: str
    language: str
    age: int
    concept_batch_size: int
    request_interval_seconds: float
    timeout_seconds: int
    max_retries: int

    @classmethod
    def from_env(cls, *, require_npsso: bool = True) -> Config:
        npsso = _load_npsso() if require_npsso else os.environ.get("PSN_NPSSO", "").strip()
        return cls(
            gcp_project=os.environ.get("GCP_PROJECT", "play-vector"),
            bq_dataset=os.environ.get("BQ_DATASET", "playstation_raw"),
            legacy_gcp_project=os.environ.get("LEGACY_GCP_PROJECT", "ps-store-scraper"),
            legacy_bq_dataset=os.environ.get("LEGACY_BQ_DATASET", "ps_store"),
            psn_npsso=npsso,
            country=os.environ.get("PSN_COUNTRY", "US"),
            language=os.environ.get("PSN_LANGUAGE", "en-US"),
            age=int(os.environ.get("PSN_AGE", "99")),
            concept_batch_size=int(os.environ.get("PSN_CONCEPT_BATCH_SIZE", "500")),
            request_interval_seconds=float(os.environ.get("PSN_REQUEST_INTERVAL_SECONDS", "3.0")),
            timeout_seconds=int(os.environ.get("PSN_TIMEOUT_SECONDS", "30")),
            max_retries=int(os.environ.get("PSN_MAX_RETRIES", "3")),
        )
