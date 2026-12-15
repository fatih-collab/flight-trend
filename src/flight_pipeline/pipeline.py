"""Tahapan pipeline sebagai fungsi terpisah (dipanggil CLI dan DAG Airflow).

Semua tahap idempoten per batch_id: menjalankan ulang batch yang sama menghasilkan keadaan akhir sama.
Batch baru dinyatakan sukses (watermark maju) hanya setelah load dan data quality test lolos.
"""
from __future__ import annotations

import logging

import pandas as pd

from . import ingestion, quality, transform, validation, warehouse
from .alerts import notify_failure
from .config import Settings
from .ingestion import partition_path, write_parquet_atomic
from .source import TABLE_FILES, LocalCsvSource

log = logging.getLogger(__name__)

INJECT_MODES = ("bad_data", "load_failure")
TRANSFORMED = ("dim_airline", "dim_airport", "dim_cancellation_reason", "dim_date", "fact_flights")


def _source(settings: Settings) -> LocalCsvSource:
    return LocalCsvSource(settings.source_dir, settings.chunk_size)


def plan_batch(settings: Settings) -> str | None:
    con = warehouse.connect(settings.warehouse_path)
    try:
        wm = warehouse.get_watermark(con)
    finally:
        con.close()
    src = _source(settings)
    unbatchable = ingestion.count_unbatchable_flights(src)
    if unbatchable:
        log.warning("%d penerbangan tanpa YEAR/MONTH valid tidak dapat dibatch.", unbatchable)
    batch = ingestion.next_batch(src, wm)
    log.info("Watermark=%s, batch berikutnya=%s", wm, batch)
    return batch


def stage_ingest(settings: Settings, batch_id: str) -> dict[str, int]:
    con = warehouse.connect(settings.warehouse_path)
    try:
        warehouse.log_batch(con, batch_id, "running")
    finally:
        con.close()
    return ingestion.ingest_batch(_source(settings), batch_id, settings)


def _corrupt_flights(raw: dict[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    """Demo kegagalan aman: 40% jarak penerbangan dibuat negatif (hanya di memori, data mentah utuh)."""
    out = dict(raw)
    flights = raw["flights"].copy()
    n = max(1, int(len(flights) * 0.4))
    flights.loc[flights.index[:n], "DISTANCE"] = "-1"
    out["flights"] = flights
    log.warning("INJEKSI KEGAGALAN bad_data: %d jarak penerbangan dibuat negatif", n)
    return out


def stage_validate(settings: Settings, batch_id: str, inject: str | None = None) -> dict:
    raw = ingestion.read_raw(settings, batch_id)
    if inject == "bad_data":
        raw = _corrupt_flights(raw)
    _, stats = validation.run_validation(raw, batch_id, settings)
    return stats


def stage_transform(settings: Settings, batch_id: str) -> dict[str, int]:
    valid = {t: pd.read_parquet(partition_path(settings.staging_dir, t, batch_id)) for t in TABLE_FILES}
    lookup = transform.load_airport_lookup(settings.airport_lookup_path)
    tables = transform.transform(valid, batch_id, lookup)
    for name, df in tables.items():
        write_parquet_atomic(df, partition_path(settings.transformed_dir, name, batch_id))
    return {k: len(v) for k, v in tables.items()}


def _read_transformed(settings: Settings, batch_id: str) -> dict[str, pd.DataFrame]:
    return {t: pd.read_parquet(partition_path(settings.transformed_dir, t, batch_id)) for t in TRANSFORMED}


def _quarantine_count(settings: Settings, batch_id: str) -> int:
    p = partition_path(settings.quarantine_dir, "quarantine", batch_id)
    return len(pd.read_parquet(p)) if p.exists() else 0


def stage_load(settings: Settings, batch_id: str, inject: str | None = None) -> dict[str, int]:
    tables = _read_transformed(settings, batch_id)
    con = warehouse.connect(settings.warehouse_path)
    try:
        counts = warehouse.load_batch(
            con, batch_id, tables, fail_after_delete=(inject == "load_failure")
        )
        warehouse.log_batch(
            con, batch_id, "loaded", rows_flights=counts["fact_flights"],
            rows_quarantined=_quarantine_count(settings, batch_id),
        )
    finally:
        con.close()
    return counts


def stage_quality(settings: Settings, batch_id: str) -> list[quality.CheckResult]:
    fact = _read_transformed(settings, batch_id)["fact_flights"]
    con = warehouse.connect(settings.warehouse_path)
    try:
        results = quality.run_checks(
            con, batch_id, expected_flights=len(fact),
            expected_distance=float(fact["distance"].sum()),
            expected_cancelled=int((fact["flight_status"] == "cancelled").sum()),
        )
    finally:
        con.close()
    quality.enforce(results, batch_id, settings.reports_dir)
    return results


def stage_finalize(settings: Settings, batch_id: str) -> None:
    fact = _read_transformed(settings, batch_id)["fact_flights"]
    con = warehouse.connect(settings.warehouse_path)
    try:
        warehouse.log_batch(
            con, batch_id, "success", rows_flights=len(fact),
            rows_quarantined=_quarantine_count(settings, batch_id),
        )
    finally:
        con.close()
    log.info("Batch %s SUKSES; watermark maju ke %s", batch_id, batch_id)


def record_failure(settings: Settings, batch_id: str, error: BaseException, context: str) -> None:
    con = warehouse.connect(settings.warehouse_path)
    try:
        warehouse.log_batch(con, batch_id, "failed", error=f"{type(error).__name__}: {error}"[:500])
    finally:
        con.close()
    notify_failure(settings, f"{context} batch={batch_id}", error)


def run_batch(settings: Settings, batch_id: str, inject: str | None = None) -> None:
    stage = "ingest"
    try:
        stage_ingest(settings, batch_id)
        stage = "validate"
        stage_validate(settings, batch_id, inject)
        stage = "transform"
        stage_transform(settings, batch_id)
        stage = "load"
        stage_load(settings, batch_id, inject)
        stage = "quality"
        stage_quality(settings, batch_id)
        stage = "finalize"
        stage_finalize(settings, batch_id)
    except Exception as exc:
        record_failure(settings, batch_id, exc, context=f"tahap {stage}")
        raise


def run_pipeline(settings: Settings, max_batches: int | None = None, inject: str | None = None) -> list[str]:
    """Proses batch satu per satu sampai habis (atau sebanyak max_batches)."""
    if inject is not None and inject not in INJECT_MODES:
        raise ValueError(f"inject harus salah satu dari {INJECT_MODES}")
    done: list[str] = []
    while max_batches is None or len(done) < max_batches:
        batch = plan_batch(settings)
        if batch is None:
            log.info("Tidak ada batch baru.")
            break
        run_batch(settings, batch, inject)
        done.append(batch)
    return done
