"""Konfigurasi dari environment variable. Tidak ada secret yang ditulis di kode."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    data_dir: Path
    source_dir: Path
    results_dir: Path
    chunk_size: int
    quarantine_max_ratio: float
    min_airport_flights: int
    http_timeout: float
    max_retries: int
    backoff_base: float
    min_request_interval: float
    kaggle_dataset: str
    kaggle_username: str | None
    kaggle_key: str | None
    alert_webhook_url: str | None
    airport_lookup_path: Path

    @property
    def raw_dir(self) -> Path:
        return self.data_dir / "raw"

    @property
    def staging_dir(self) -> Path:
        return self.data_dir / "staging"

    @property
    def transformed_dir(self) -> Path:
        return self.data_dir / "transformed"

    @property
    def quarantine_dir(self) -> Path:
        return self.data_dir / "quarantine"

    @property
    def reports_dir(self) -> Path:
        return self.data_dir / "reports"

    @property
    def logs_dir(self) -> Path:
        return self.data_dir / "logs"

    @property
    def warehouse_path(self) -> Path:
        return self.data_dir / "warehouse" / "flights.duckdb"


def load_settings(**overrides) -> Settings:
    """Baca konfigurasi dari env (prefix FLIGHT_). `overrides` dipakai oleh test."""
    data_dir = Path(os.environ.get("FLIGHT_DATA_DIR", "data"))
    values = dict(
        data_dir=data_dir,
        source_dir=Path(os.environ.get("FLIGHT_SOURCE_DIR", str(data_dir / "source"))),
        results_dir=Path(os.environ.get("FLIGHT_RESULTS_DIR", "results")),
        chunk_size=_int("FLIGHT_CHUNK_SIZE", 50_000),
        quarantine_max_ratio=_float("FLIGHT_QUARANTINE_MAX_RATIO", 0.05),
        min_airport_flights=_int("FLIGHT_MIN_AIRPORT_FLIGHTS", 500),
        http_timeout=_float("FLIGHT_HTTP_TIMEOUT", 30.0),
        max_retries=_int("FLIGHT_MAX_RETRIES", 4),
        backoff_base=_float("FLIGHT_BACKOFF_BASE", 1.0),
        min_request_interval=_float("FLIGHT_MIN_REQUEST_INTERVAL", 1.0),
        kaggle_dataset=os.environ.get("FLIGHT_KAGGLE_DATASET", "usdot/flight-delays"),
        kaggle_username=os.environ.get("KAGGLE_USERNAME") or None,
        kaggle_key=os.environ.get("KAGGLE_KEY") or None,
        alert_webhook_url=os.environ.get("FLIGHT_ALERT_WEBHOOK_URL") or None,
        airport_lookup_path=Path(
            os.environ.get("FLIGHT_AIRPORT_LOOKUP", str(data_dir / "reference" / "airport_id_lookup.csv"))
        ),
    )
    values.update(overrides)
    return Settings(**values)
