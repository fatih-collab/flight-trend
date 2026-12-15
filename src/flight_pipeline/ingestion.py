"""Ingestion inkremental berbasis watermark: satu batch = satu bulan penerbangan (YEAR dan MONTH).

Data mentah disimpan apa adanya (string) sebagai Parquet per batch. Menulis ulang batch yang sama
menghasilkan file yang sama (idempoten) karena file ditimpa secara atomik.
Tabel referensi kecil (airlines, airports) disalin utuh ke setiap batch.
"""
from __future__ import annotations

import logging
import os
from pathlib import Path

import pandas as pd

from .config import Settings
from .source import TABLE_FILES, LocalCsvSource

log = logging.getLogger(__name__)


class EmptyBatchError(RuntimeError):
    pass


def partition_path(base: Path, table: str, batch_id: str) -> Path:
    return base / table / f"batch_id={batch_id}.parquet"


def write_parquet_atomic(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def batch_ids(chunk: pd.DataFrame) -> pd.Series:
    """batch_id 'YYYY-MM' per baris dari kolom YEAR dan MONTH; NaN bila tidak valid."""
    year = pd.to_numeric(chunk["YEAR"], errors="coerce")
    month = pd.to_numeric(chunk["MONTH"], errors="coerce")
    ok = year.between(1900, 2100) & month.between(1, 12) & (year % 1 == 0) & (month % 1 == 0)
    out = year.where(ok).astype("Int64").astype("string") + "-" + month.where(ok).astype("Int64").astype(
        "string"
    ).str.zfill(2)
    return out


def list_batches(source: LocalCsvSource) -> list[str]:
    months: set[str] = set()
    for chunk in source.iter_chunks("flights", usecols=["YEAR", "MONTH"]):
        months.update(batch_ids(chunk).dropna().unique())
    return sorted(months)


def count_unbatchable_flights(source: LocalCsvSource) -> int:
    n = 0
    for chunk in source.iter_chunks("flights", usecols=["YEAR", "MONTH"]):
        n += int(batch_ids(chunk).isna().sum())
    return n


def next_batch(source: LocalCsvSource, watermark: str | None) -> str | None:
    """Batch berikutnya setelah watermark (batch terakhir yang sukses). None bila sudah habis."""
    for b in list_batches(source):
        if watermark is None or b > watermark:
            return b
    return None


def ingest_batch(source: LocalCsvSource, batch_id: str, settings: Settings) -> dict[str, int]:
    """Ambil semua penerbangan bulan `batch_id` dan salin tabel referensi; simpan sebagai Parquet."""
    parts = []
    for chunk in source.iter_chunks("flights"):
        parts.append(chunk[batch_ids(chunk) == batch_id])
    flights = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    if flights.empty:
        raise EmptyBatchError(f"Tidak ada penerbangan untuk batch {batch_id}")

    tables = {
        "flights": flights,
        "airlines": source.read_table("airlines"),
        "airports": source.read_table("airports"),
    }
    counts = {}
    for name, df in tables.items():
        write_parquet_atomic(df, partition_path(settings.raw_dir, name, batch_id))
        counts[name] = len(df)
    log.info("Ingest batch %s selesai: %s", batch_id, counts)
    return counts


def read_raw(settings: Settings, batch_id: str) -> dict[str, pd.DataFrame]:
    return {t: pd.read_parquet(partition_path(settings.raw_dir, t, batch_id)) for t in TABLE_FILES}
