"""Kontrak data per tabel (Pydantic v2) dan pemeriksaan skema (schema drift).

Nama field sama persis dengan nama kolom CSV sumber (huruf besar) agar pemeriksaan skema langsung
membandingkan kolom berkas dengan kontrak.
"""
from __future__ import annotations

import re
from datetime import date
from typing import Literal, Optional

import pandas as pd
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

CANCELLATION_REASONS = {
    "A": "Airline/Carrier",
    "B": "Weather",
    "C": "National Air System",
    "D": "Security",
}
CAUSE_COLUMNS = (
    "AIR_SYSTEM_DELAY", "SECURITY_DELAY", "AIRLINE_DELAY", "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY",
)
HHMM_FIELDS = (
    "SCHEDULED_DEPARTURE", "DEPARTURE_TIME", "WHEELS_OFF", "WHEELS_ON", "SCHEDULED_ARRIVAL", "ARRIVAL_TIME",
)
NUMERIC_AIRPORT_ID = re.compile(r"^\d{4,6}$")


class SchemaDriftError(RuntimeError):
    """Kolom tabel sumber tidak sesuai kontrak: seluruh batch harus dihentikan."""


class _Row(BaseModel):
    model_config = ConfigDict(extra="forbid")


class FlightRow(_Row):
    YEAR: int = Field(ge=2000, le=2100)
    MONTH: int = Field(ge=1, le=12)
    DAY: int = Field(ge=1, le=31)
    DAY_OF_WEEK: int = Field(ge=1, le=7)
    AIRLINE: str = Field(pattern=r"^[A-Z0-9]{2}$")
    FLIGHT_NUMBER: int = Field(ge=1, le=99999)
    TAIL_NUMBER: Optional[str] = None
    # Kode IATA 3 karakter, atau ID bandara numerik DOT (dipakai sumber untuk seluruh bulan Oktober 2015).
    ORIGIN_AIRPORT: str = Field(pattern=r"^(?:[A-Z0-9]{3}|\d{4,6})$")
    DESTINATION_AIRPORT: str = Field(pattern=r"^(?:[A-Z0-9]{3}|\d{4,6})$")
    SCHEDULED_DEPARTURE: int
    DEPARTURE_TIME: Optional[float] = None
    DEPARTURE_DELAY: Optional[float] = Field(default=None, ge=-300, le=4000)
    TAXI_OUT: Optional[float] = Field(default=None, ge=0, le=1000)
    WHEELS_OFF: Optional[float] = None
    SCHEDULED_TIME: Optional[float] = Field(default=None, ge=0, le=1500)
    ELAPSED_TIME: Optional[float] = Field(default=None, ge=0, le=2500)
    AIR_TIME: Optional[float] = Field(default=None, ge=0, le=1500)
    DISTANCE: int = Field(ge=1, le=10000)
    WHEELS_ON: Optional[float] = None
    TAXI_IN: Optional[float] = Field(default=None, ge=0, le=1000)
    SCHEDULED_ARRIVAL: int
    ARRIVAL_TIME: Optional[float] = None
    ARRIVAL_DELAY: Optional[float] = Field(default=None, ge=-300, le=4000)
    DIVERTED: int = Field(ge=0, le=1)
    CANCELLED: int = Field(ge=0, le=1)
    CANCELLATION_REASON: Optional[Literal["A", "B", "C", "D"]] = None
    AIR_SYSTEM_DELAY: Optional[float] = Field(default=None, ge=0, le=4000)
    SECURITY_DELAY: Optional[float] = Field(default=None, ge=0, le=4000)
    AIRLINE_DELAY: Optional[float] = Field(default=None, ge=0, le=4000)
    LATE_AIRCRAFT_DELAY: Optional[float] = Field(default=None, ge=0, le=4000)
    WEATHER_DELAY: Optional[float] = Field(default=None, ge=0, le=4000)

    @field_validator(*HHMM_FIELDS)
    @classmethod
    def _hhmm(cls, v):
        """Jam format HHMM: 0..2400 (2400 = tengah malam), menit < 60, bilangan bulat."""
        if v is None:
            return v
        if v != int(v):
            raise ValueError("jam HHMM harus bilangan bulat")
        n = int(v)
        if not 0 <= n <= 2400 or n % 100 > 59:
            raise ValueError(f"jam HHMM tidak valid: {n}")
        return v

    @model_validator(mode="after")
    def business_rules(self) -> "FlightRow":
        try:
            d = date(self.YEAR, self.MONTH, self.DAY)
        except ValueError as exc:
            raise ValueError(f"tanggal tidak valid: {self.YEAR}-{self.MONTH}-{self.DAY}") from exc
        if d.isoweekday() != self.DAY_OF_WEEK:
            raise ValueError("DAY_OF_WEEK tidak sesuai dengan tanggal")
        if self.CANCELLED and self.DIVERTED:
            raise ValueError("penerbangan tidak boleh sekaligus CANCELLED dan DIVERTED")
        if self.CANCELLED:
            if self.CANCELLATION_REASON is None:
                raise ValueError("penerbangan batal wajib punya CANCELLATION_REASON")
            if self.ARRIVAL_DELAY is not None:
                raise ValueError("penerbangan batal tidak boleh punya ARRIVAL_DELAY")
        elif self.CANCELLATION_REASON is not None:
            raise ValueError("CANCELLATION_REASON hanya boleh ada pada penerbangan batal")
        if self.DIVERTED and self.ARRIVAL_DELAY is not None:
            raise ValueError("penerbangan dialihkan tidak boleh punya ARRIVAL_DELAY")
        if not self.CANCELLED and not self.DIVERTED:
            if self.DEPARTURE_DELAY is None or self.ARRIVAL_DELAY is None:
                raise ValueError("penerbangan selesai wajib punya DEPARTURE_DELAY dan ARRIVAL_DELAY")
        causes = [getattr(self, c) for c in CAUSE_COLUMNS]
        present = [c is not None for c in causes]
        if any(present):
            if not all(present):
                raise ValueError("kelima kolom penyebab keterlambatan harus terisi semua atau kosong semua")
            if self.ARRIVAL_DELAY is None:
                raise ValueError("penyebab keterlambatan ada tetapi ARRIVAL_DELAY kosong")
            if abs(sum(causes) - self.ARRIVAL_DELAY) > 0.5:
                raise ValueError("total penyebab keterlambatan tidak sama dengan ARRIVAL_DELAY")
        return self


class AirlineRow(_Row):
    IATA_CODE: str = Field(pattern=r"^[A-Z0-9]{2}$")
    AIRLINE: str = Field(min_length=1)


class AirportRow(_Row):
    IATA_CODE: str = Field(pattern=r"^[A-Z0-9]{3}$")
    AIRPORT: str = Field(min_length=1)
    CITY: str = Field(min_length=1)
    STATE: str = Field(pattern=r"^[A-Z]{2}$")
    COUNTRY: str = Field(min_length=1)
    # Tiga bandara di sumber (ECP, PBG, UST) tidak punya koordinat; itu bukan kesalahan baris.
    LATITUDE: Optional[float] = Field(default=None, ge=-90, le=90)
    LONGITUDE: Optional[float] = Field(default=None, ge=-180, le=180)


MODELS: dict[str, type[BaseModel]] = {
    "flights": FlightRow,
    "airlines": AirlineRow,
    "airports": AirportRow,
}

# Kunci alami (grain) tiap tabel; duplikat kunci dikarantina.
KEYS: dict[str, list[str]] = {
    "flights": [
        "YEAR", "MONTH", "DAY", "AIRLINE", "FLIGHT_NUMBER", "TAIL_NUMBER",
        "ORIGIN_AIRPORT", "DESTINATION_AIRPORT", "SCHEDULED_DEPARTURE",
    ],
    "airlines": ["IATA_CODE"],
    "airports": ["IATA_CODE"],
}


def is_numeric_airport_id(code: str) -> bool:
    return bool(NUMERIC_AIRPORT_ID.match(code))


def normalize_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Rapikan nama kolom (spasi di tepi, BOM) sebelum pemeriksaan skema."""
    return df.rename(columns=lambda c: str(c).strip().lstrip("﻿"))


def check_schema(df: pd.DataFrame, table: str) -> None:
    """Kolom harus persis sama dengan kontrak, kalau tidak batch dihentikan (schema drift)."""
    expected = set(MODELS[table].model_fields)
    actual = set(df.columns)
    missing, extra = sorted(expected - actual), sorted(actual - expected)
    if missing or extra:
        raise SchemaDriftError(
            f"Skema tabel '{table}' melanggar kontrak. Kolom hilang: {missing}; kolom tambahan: {extra}"
        )
