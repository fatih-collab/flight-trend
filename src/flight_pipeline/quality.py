"""Data quality test pada warehouse setelah load (dijalankan sebelum batch dinyatakan sukses)."""
from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass
from pathlib import Path

log = logging.getLogger(__name__)


class QualityCheckFailed(RuntimeError):
    pass


@dataclass
class CheckResult:
    name: str
    passed: bool
    detail: str


def _scalar(con, sql: str, params=None):
    return con.execute(sql, params or []).fetchone()[0]


def run_checks(
    con, batch_id: str, expected_flights: int, expected_distance: float, expected_cancelled: int
) -> list[CheckResult]:
    results: list[CheckResult] = []

    def check(name: str, bad_count: int, detail_ok: str = "0 pelanggaran"):
        results.append(CheckResult(name, bad_count == 0,
                                   detail_ok if bad_count == 0 else f"{bad_count} pelanggaran"))

    check("fact_flights: flight_id unik",
          _scalar(con, "SELECT count(*) - count(DISTINCT flight_id) FROM fact_flights"))
    check("FK fact_flights.airline_code -> dim_airline", _scalar(con, """
        SELECT count(*) FROM fact_flights f
        LEFT JOIN dim_airline a ON a.airline_code = f.airline_code WHERE a.airline_code IS NULL"""))
    check("FK fact_flights.origin_airport -> dim_airport", _scalar(con, """
        SELECT count(*) FROM fact_flights f
        LEFT JOIN dim_airport a ON a.airport_code = f.origin_airport WHERE a.airport_code IS NULL"""))
    check("FK fact_flights.destination_airport -> dim_airport", _scalar(con, """
        SELECT count(*) FROM fact_flights f
        LEFT JOIN dim_airport a ON a.airport_code = f.destination_airport WHERE a.airport_code IS NULL"""))
    check("FK fact_flights.date_key -> dim_date", _scalar(con, """
        SELECT count(*) FROM fact_flights f
        LEFT JOIN dim_date d ON d.date_key = f.date_key WHERE d.date_key IS NULL"""))
    check("FK fact_flights.cancellation_reason -> dim_cancellation_reason", _scalar(con, """
        SELECT count(*) FROM fact_flights f
        LEFT JOIN dim_cancellation_reason r ON r.reason_code = f.cancellation_reason
        WHERE f.cancellation_reason IS NOT NULL AND r.reason_code IS NULL"""))
    check("ukuran valid (distance > 0; waktu, taxi, air_time >= 0)", _scalar(con, """
        SELECT count(*) FROM fact_flights
        WHERE distance <= 0 OR air_time < 0 OR elapsed_time < 0 OR taxi_out < 0 OR taxi_in < 0"""))
    check("status konsisten (batal: ada alasan, tanpa arrival_delay; selesai: ada arrival_delay)",
          _scalar(con, """
        SELECT count(*) FROM fact_flights
        WHERE (flight_status = 'cancelled' AND (cancellation_reason IS NULL OR arrival_delay IS NOT NULL))
           OR (flight_status <> 'cancelled' AND cancellation_reason IS NOT NULL)
           OR (flight_status = 'completed' AND arrival_delay IS NULL)"""))
    check("total penyebab keterlambatan = arrival_delay", _scalar(con, """
        SELECT count(*) FROM fact_flights
        WHERE delay_airline IS NOT NULL AND abs(
            delay_air_system + delay_security + delay_airline + delay_late_aircraft + delay_weather
            - arrival_delay) > 0.5"""))
    check("konsistensi is_delayed dengan arrival_delay (>= 15 menit)", _scalar(con, """
        SELECT count(*) FROM fact_flights
        WHERE is_delayed IS NOT NULL AND (is_delayed = 1) <> (arrival_delay >= 15)"""))

    got = _scalar(con, "SELECT count(*) FROM fact_flights WHERE batch_id = ?", [batch_id])
    results.append(CheckResult("rekonsiliasi jumlah penerbangan batch", got == expected_flights,
                               f"warehouse={got}, staging={expected_flights}"))
    got_dist = _scalar(con, "SELECT coalesce(sum(distance), 0) FROM fact_flights WHERE batch_id = ?", [batch_id])
    results.append(CheckResult("rekonsiliasi total jarak batch", abs(got_dist - expected_distance) < 0.5,
                               f"warehouse={got_dist:.0f}, staging={expected_distance:.0f}"))
    got_cx = _scalar(con, "SELECT count(*) FROM fact_flights WHERE batch_id = ? AND flight_status = 'cancelled'",
                     [batch_id])
    results.append(CheckResult("rekonsiliasi jumlah penerbangan batal batch", got_cx == expected_cancelled,
                               f"warehouse={got_cx}, staging={expected_cancelled}"))

    # Informasi (tidak menggagalkan batch): bandara yang belum punya detail, mis. kode numerik bulan Oktober.
    unresolved = _scalar(con, """
        SELECT count(*) FROM fact_flights f JOIN dim_airport a ON a.airport_code = f.origin_airport
        WHERE f.batch_id = ? AND NOT a.has_details""", [batch_id])
    share = unresolved / got if got else 0.0
    results.append(CheckResult("info: penerbangan dengan bandara asal belum terpetakan", True,
                               f"{unresolved} baris ({share:.1%}); dikecualikan dari analisis per bandara"))
    return results


def enforce(results: list[CheckResult], batch_id: str, reports_dir: Path) -> None:
    reports_dir.mkdir(parents=True, exist_ok=True)
    report = reports_dir / f"quality_{batch_id}.json"
    report.write_text(json.dumps([asdict(r) for r in results], indent=2, ensure_ascii=False), encoding="utf-8")
    failed = [r for r in results if not r.passed]
    for r in results:
        log.info("[%s] %s - %s", "OK" if r.passed else "GAGAL", r.name, r.detail)
    if failed:
        raise QualityCheckFailed(
            f"{len(failed)} data quality test gagal pada batch {batch_id}: "
            + "; ".join(f"{r.name} ({r.detail})" for r in failed)
        )
