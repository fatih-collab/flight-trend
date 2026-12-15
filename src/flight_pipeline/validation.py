"""Validasi baris terhadap kontrak. Baris tidak valid dikarantina beserta alasannya."""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone

import pandas as pd
from pydantic import ValidationError

from .config import Settings
from .contracts import KEYS, MODELS, check_schema, normalize_columns
from .ingestion import partition_path, write_parquet_atomic

log = logging.getLogger(__name__)

QUARANTINE_COLUMNS = ["table_name", "batch_id", "reason", "row_json", "quarantined_at"]
CORE_TABLES = ("flights",)
SLICE = 20_000  # baris per potongan saat membuat dict untuk Pydantic (menjaga memori)


class QuarantineThresholdExceeded(RuntimeError):
    """Terlalu banyak baris dikarantina: batch dianggap tidak layak dimuat."""


def _records(df: pd.DataFrame) -> list[dict]:
    return df.astype(object).where(df.notna(), None).to_dict("records")


def _quarantine_frame(table: str, batch_id: str, df: pd.DataFrame, reasons: list[str]) -> pd.DataFrame:
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    rows = [
        {
            "table_name": table,
            "batch_id": batch_id,
            "reason": reason,
            "row_json": json.dumps(rec, default=str, ensure_ascii=False),
            "quarantined_at": now,
        }
        for rec, reason in zip(_records(df), reasons, strict=True)
    ]
    return pd.DataFrame(rows, columns=QUARANTINE_COLUMNS)


def _reason(exc: ValidationError) -> str:
    return "; ".join(f"{'.'.join(map(str, e['loc'])) or 'record'}: {e['msg']}" for e in exc.errors())


def validate_table(df: pd.DataFrame, table: str, batch_id: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Kembalikan (baris_valid, baris_karantina). Skema salah -> SchemaDriftError."""
    df = normalize_columns(df).reset_index(drop=True)
    check_schema(df, table)
    model = MODELS[table]
    bad_idx: list[int] = []
    bad_reason: list[str] = []
    for start in range(0, len(df), SLICE):
        for offset, rec in enumerate(_records(df.iloc[start:start + SLICE])):
            try:
                model.model_validate(rec)
            except ValidationError as exc:
                bad_idx.append(start + offset)
                bad_reason.append(_reason(exc))
    bad = df.iloc[bad_idx]
    good = df.drop(index=bad_idx)

    dup = good.duplicated(subset=KEYS[table], keep="first")
    dup_rows = good[dup]
    good = good[~dup]
    all_bad = pd.concat([bad, dup_rows]) if len(dup_rows) else bad
    reasons = bad_reason + [f"duplikat kunci {KEYS[table]}"] * len(dup_rows)
    return good.reset_index(drop=True), _quarantine_frame(table, batch_id, all_bad, reasons)


def _split(df: pd.DataFrame, ok: pd.Series, table: str, batch_id: str, reason: str | pd.Series):
    bad = df[~ok]
    reasons = [reason] * len(bad) if isinstance(reason, str) else list(reason[~ok])
    return df[ok].reset_index(drop=True), _quarantine_frame(table, batch_id, bad, reasons)


def enforce_references(valid: dict[str, pd.DataFrame], batch_id: str):
    """Integritas referensial: penerbangan harus merujuk maskapai dan bandara yang valid.

    Kode bandara numerik (ID DOT, dipakai sumber untuk seluruh bulan Oktober) tidak ada di airports.csv
    dan tidak bisa diperiksa di sini; kode itu dipetakan di tahap transformasi (atau ditandai 'belum terpetakan').
    """
    out = dict(valid)
    f = out["flights"]
    airlines = set(out["airlines"]["IATA_CODE"])
    airports = set(out["airports"]["IATA_CODE"])

    def airport_ok(col: str) -> pd.Series:
        s = f[col]
        return s.isin(airports) | s.str.fullmatch(r"\d{4,6}")

    ok_airline = f["AIRLINE"].isin(airlines)
    ok_origin, ok_dest = airport_ok("ORIGIN_AIRPORT"), airport_ok("DESTINATION_AIRPORT")
    reason = pd.Series("", index=f.index)
    reason = reason.mask(~ok_dest, "orphan: DESTINATION_AIRPORT tidak ada di airports")
    reason = reason.mask(~ok_origin, "orphan: ORIGIN_AIRPORT tidak ada di airports")
    reason = reason.mask(~ok_airline, "orphan: AIRLINE tidak ada di airlines")
    out["flights"], q = _split(f, ok_airline & ok_origin & ok_dest, "flights", batch_id, reason)
    return out, [q]


def validate_batch(
    raw: dict[str, pd.DataFrame], batch_id: str
) -> tuple[dict[str, pd.DataFrame], pd.DataFrame]:
    valid: dict[str, pd.DataFrame] = {}
    quarantines: list[pd.DataFrame] = []
    for table, df in raw.items():
        good, bad = validate_table(df, table, batch_id)
        valid[table] = good
        quarantines.append(bad)
    valid, ref_q = enforce_references(valid, batch_id)
    quarantines += ref_q
    nonempty = [q for q in quarantines if len(q)]
    quarantine = (
        pd.concat(nonempty, ignore_index=True) if nonempty else pd.DataFrame(columns=QUARANTINE_COLUMNS)
    )
    return valid, quarantine


def quarantine_ratios(raw: dict[str, pd.DataFrame], quarantine: pd.DataFrame) -> dict[str, float]:
    ratios = {}
    for table in CORE_TABLES:
        total = len(raw[table])
        n_bad = int((quarantine["table_name"] == table).sum()) if len(quarantine) else 0
        ratios[table] = n_bad / total if total else 0.0
    return ratios


def run_validation(
    raw: dict[str, pd.DataFrame], batch_id: str, settings: Settings
) -> tuple[dict[str, pd.DataFrame], dict]:
    """Validasi + tulis staging dan karantina. Lempar error bila ambang karantina terlewati."""
    valid, quarantine = validate_batch(raw, batch_id)
    for table, df in valid.items():
        write_parquet_atomic(df, partition_path(settings.staging_dir, table, batch_id))
    write_parquet_atomic(quarantine, partition_path(settings.quarantine_dir, "quarantine", batch_id))

    ratios = quarantine_ratios(raw, quarantine)
    stats = {
        "valid": {t: len(df) for t, df in valid.items()},
        "quarantined": len(quarantine),
        "ratios": {t: round(r, 4) for t, r in ratios.items()},
    }
    log.info("Validasi batch %s: %s", batch_id, stats)
    worst = max(ratios.items(), key=lambda kv: kv[1])
    if worst[1] > settings.quarantine_max_ratio:
        raise QuarantineThresholdExceeded(
            f"Batch {batch_id}: {worst[1]:.1%} baris tabel '{worst[0]}' dikarantina "
            f"(ambang {settings.quarantine_max_ratio:.0%}). Cek data/quarantine untuk alasannya."
        )
    return valid, stats
