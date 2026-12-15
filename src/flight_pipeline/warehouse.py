"""Penyimpanan analitik DuckDB: Star Schema, load idempoten dalam satu transaksi, watermark."""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

log = logging.getLogger(__name__)

DDL = """
CREATE TABLE IF NOT EXISTS dim_airline (
    airline_code VARCHAR PRIMARY KEY, airline_name VARCHAR);
CREATE TABLE IF NOT EXISTS dim_airport (
    airport_code VARCHAR PRIMARY KEY, airport_name VARCHAR, city VARCHAR, state VARCHAR,
    country VARCHAR, latitude DOUBLE, longitude DOUBLE, has_details BOOLEAN);
CREATE TABLE IF NOT EXISTS dim_cancellation_reason (
    reason_code VARCHAR PRIMARY KEY, reason_name VARCHAR);
CREATE TABLE IF NOT EXISTS dim_date (
    date_key INTEGER PRIMARY KEY, full_date DATE, year INTEGER, quarter INTEGER, month INTEGER,
    month_name VARCHAR, day INTEGER, day_of_week INTEGER, is_weekend BOOLEAN);
-- Tabel fakta sengaja tanpa PRIMARY KEY: DuckDB (<1.2) menolak DELETE lalu INSERT kunci yang sama dalam
-- satu transaksi. Keunikan grain dijaga oleh data quality test (quality.py) dan load delete-insert per batch.
CREATE TABLE IF NOT EXISTS fact_flights (
    flight_id VARCHAR, date_key INTEGER, airline_code VARCHAR, origin_airport VARCHAR,
    destination_airport VARCHAR, flight_number INTEGER, tail_number VARCHAR,
    scheduled_departure_ts TIMESTAMP, scheduled_departure_hour INTEGER, flight_status VARCHAR,
    cancellation_reason VARCHAR, distance INTEGER, scheduled_time DOUBLE, elapsed_time DOUBLE,
    air_time DOUBLE, taxi_out DOUBLE, taxi_in DOUBLE, departure_delay DOUBLE, arrival_delay DOUBLE,
    is_dep_delayed INTEGER, is_delayed INTEGER, delay_air_system DOUBLE, delay_security DOUBLE,
    delay_airline DOUBLE, delay_late_aircraft DOUBLE, delay_weather DOUBLE, batch_id VARCHAR);
CREATE TABLE IF NOT EXISTS etl_batch_log (
    batch_id VARCHAR PRIMARY KEY, status VARCHAR, rows_flights INTEGER, rows_quarantined INTEGER,
    started_at TIMESTAMP, finished_at TIMESTAMP, error VARCHAR);
"""

DIMS = ["dim_airline", "dim_airport", "dim_cancellation_reason", "dim_date"]
FACTS = ["fact_flights"]


class SimulatedLoadFailure(RuntimeError):
    """Dipakai untuk demo kegagalan aman saat load (rollback)."""


def connect(path: Path | str) -> duckdb.DuckDBPyConnection:
    if str(path) != ":memory:":
        Path(path).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    con.execute(DDL)
    return con


def _now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def get_watermark(con: duckdb.DuckDBPyConnection) -> str | None:
    """Batch terakhir yang berstatus success. Batch gagal tidak menggeser watermark."""
    row = con.execute("SELECT max(batch_id) FROM etl_batch_log WHERE status = 'success'").fetchone()
    return row[0] if row else None


def log_batch(con, batch_id: str, status: str, **fields) -> None:
    prev = con.execute("SELECT started_at FROM etl_batch_log WHERE batch_id = ?", [batch_id]).fetchone()
    started = prev[0] if prev and prev[0] else _now()
    finished = _now() if status in ("success", "failed") else None
    con.execute(
        "INSERT OR REPLACE INTO etl_batch_log VALUES (?,?,?,?,?,?,?)",
        [batch_id, status, fields.get("rows_flights"), fields.get("rows_quarantined"),
         started, finished, fields.get("error")],
    )


def _nullable(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for col in df.columns:
        if pd.api.types.is_float_dtype(df[col]):
            df[col] = df[col].astype("Float64")
    return df


def _insert(con, table: str, df: pd.DataFrame, replace: bool) -> None:
    if df.empty:
        return
    cols = ", ".join(df.columns)
    con.register("_stage_df", _nullable(df))
    verb = "INSERT OR REPLACE INTO" if replace else "INSERT INTO"
    con.execute(f"{verb} {table} ({cols}) SELECT {cols} FROM _stage_df")
    con.unregister("_stage_df")


def load_batch(
    con, batch_id: str, tables: dict[str, pd.DataFrame], fail_after_delete: bool = False
) -> dict[str, int]:
    """Muat satu batch secara atomik: hapus fakta batch lama, sisipkan ulang, upsert dimensi."""
    con.execute("BEGIN TRANSACTION")
    try:
        con.execute("DELETE FROM fact_flights WHERE batch_id = ?", [batch_id])
        if fail_after_delete:
            raise SimulatedLoadFailure("Kegagalan simulasi saat load (setelah DELETE, sebelum INSERT)")
        for dim in DIMS:
            _insert(con, dim, tables[dim], replace=True)
        for fact in FACTS:
            _insert(con, fact, tables[fact], replace=False)
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    return {t: len(tables[t]) for t in DIMS + FACTS}
