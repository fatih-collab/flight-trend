"""Analisis keterlambatan dan pembatalan penerbangan domestik AS 2015.

Pertanyaan analitik (mengikuti pertanyaan dataset: "maskapai mana yang sebaiknya dipilih untuk menghindari
keterlambatan?"):
1. Maskapai mana yang paling sering terlambat atau membatalkan penerbangan?
2. Bulan dan jam berapa keterlambatan paling sering terjadi?
3. Bandara asal mana yang paling sering mengalami keterlambatan keberangkatan?
4. Apa penyebab keterlambatan (menurut menit keterlambatan)?

Agregasi dilakukan di DuckDB (jutaan baris), hasilnya disimpan sebagai CSV, grafik PNG, dan summary.md.
Definisi: penerbangan "terlambat" = tiba >= 15 menit setelah jadwal (standar DOT), dihitung hanya untuk
penerbangan yang selesai (tidak batal, tidak dialihkan).
"""
from __future__ import annotations

import logging
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

log = logging.getLogger(__name__)

CAUSE_LABELS = {
    "delay_late_aircraft": "Pesawat sebelumnya terlambat",
    "delay_airline": "Maskapai",
    "delay_air_system": "Sistem lalu lintas udara",
    "delay_weather": "Cuaca",
    "delay_security": "Keamanan",
}
MONTH_ID = ["Jan", "Feb", "Mar", "Apr", "Mei", "Jun", "Jul", "Agu", "Sep", "Okt", "Nov", "Des"]
SUMMARY_LABELS = {
    "flights_total": "Jumlah penerbangan dianalisis",
    "flights_completed": "Penerbangan selesai (tidak batal, tidak dialihkan)",
    "cancel_rate": "Tingkat pembatalan",
    "diverted_rate": "Tingkat pengalihan",
    "delay_rate_arrival_15min": "Tingkat keterlambatan kedatangan (>= 15 menit)",
    "mean_arrival_delay_min": "Rata-rata keterlambatan kedatangan (menit)",
    "airline_lowest_delay": "Maskapai dengan keterlambatan terendah",
    "airline_highest_delay": "Maskapai dengan keterlambatan tertinggi",
    "month_highest_delay": "Bulan dengan keterlambatan tertinggi",
    "hour_highest_delay": "Jam keberangkatan dengan keterlambatan tertinggi",
    "top_cancellation_reason": "Penyebab pembatalan terbanyak",
    "top_delay_cause": "Penyebab keterlambatan terbesar",
    "pearson_hour_vs_arrival_delay": "Korelasi Pearson jam keberangkatan vs keterlambatan kedatangan",
    "origin_flights_without_airport_detail": (
        "Penerbangan dengan bandara asal belum terpetakan (dikecualikan dari analisis bandara)"
    ),
}

AIRLINE_SQL = """
SELECT a.airline_name, f.airline_code,
       count(*) AS flights,
       count(*) FILTER (WHERE flight_status = 'completed') AS completed,
       count(*) FILTER (WHERE flight_status = 'cancelled') AS cancelled,
       count(*) FILTER (WHERE flight_status = 'diverted') AS diverted,
       avg(is_delayed) AS delay_rate,
       avg(arrival_delay) FILTER (WHERE flight_status = 'completed') AS mean_arrival_delay,
       avg(is_dep_delayed) AS dep_delay_rate
FROM fact_flights f JOIN dim_airline a USING (airline_code)
GROUP BY a.airline_name, f.airline_code
"""

MONTH_SQL = """
SELECT d.month, count(*) AS flights, avg(f.is_delayed) AS delay_rate,
       count(*) FILTER (WHERE f.flight_status = 'cancelled') * 1.0 / count(*) AS cancel_rate,
       avg(f.arrival_delay) FILTER (WHERE f.flight_status = 'completed') AS mean_arrival_delay
FROM fact_flights f JOIN dim_date d USING (date_key)
GROUP BY d.month ORDER BY d.month
"""

CAUSE_SQL = """
SELECT sum(delay_late_aircraft) AS delay_late_aircraft, sum(delay_airline) AS delay_airline,
       sum(delay_air_system) AS delay_air_system, sum(delay_weather) AS delay_weather,
       sum(delay_security) AS delay_security,
       count(delay_airline) AS flights_with_cause
FROM fact_flights
"""

CANCEL_SQL = """
SELECT r.reason_code, r.reason_name, count(*) AS cancelled
FROM fact_flights f JOIN dim_cancellation_reason r ON r.reason_code = f.cancellation_reason
GROUP BY r.reason_code, r.reason_name ORDER BY cancelled DESC
"""

AIRPORT_SQL = """
SELECT a.airport_code, a.airport_name, a.city, a.state, count(*) AS flights,
       avg(f.is_dep_delayed) AS dep_delay_rate, avg(f.departure_delay) AS mean_departure_delay
FROM fact_flights f JOIN dim_airport a ON a.airport_code = f.origin_airport
WHERE a.has_details
GROUP BY a.airport_code, a.airport_name, a.city, a.state
HAVING count(*) >= ?
ORDER BY dep_delay_rate DESC
"""

HOUR_SQL = """
SELECT scheduled_departure_hour AS hour, count(*) AS flights, avg(is_delayed) AS delay_rate,
       avg(arrival_delay) FILTER (WHERE flight_status = 'completed') AS mean_arrival_delay
FROM fact_flights GROUP BY 1 ORDER BY 1
"""


def _save(fig, path: Path) -> None:
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def _chart_airlines(df: pd.DataFrame, out: Path) -> None:
    d = df.sort_values("delay_rate")
    fig, ax = plt.subplots(figsize=(8.5, 5.5))
    bars = ax.barh(d["airline_name"], d["delay_rate"] * 100, color="#1f77b4")
    ax.bar_label(bars, fmt="%.1f%%", padding=3)
    ax.set_xlabel("Penerbangan terlambat >= 15 menit (% dari penerbangan selesai)")
    ax.set_title("Tingkat keterlambatan kedatangan per maskapai, 2015")
    ax.set_xlim(0, max(d["delay_rate"].max() * 100 * 1.15, 1))
    _save(fig, out)


def _chart_months(df: pd.DataFrame, out: Path) -> None:
    labels = [MONTH_ID[m - 1] for m in df["month"]]
    fig, axes = plt.subplots(2, 1, figsize=(8.5, 6), sharex=True)
    axes[0].plot(labels, df["delay_rate"] * 100, marker="o", color="#1f77b4")
    axes[0].set_ylabel("% terlambat >= 15 menit")
    axes[0].set_title("Tren bulanan keterlambatan dan pembatalan, 2015")
    axes[1].bar(labels, df["cancel_rate"] * 100, color="#d62728")
    axes[1].set_ylabel("% dibatalkan")
    _save(fig, out)


def _chart_causes(df: pd.DataFrame, out: Path) -> None:
    fig, ax = plt.subplots(figsize=(8, 4.5))
    bars = ax.bar(df["cause"], df["share"] * 100, color="#ff7f0e")
    ax.bar_label(bars, fmt="%.1f%%", padding=3)
    ax.set_ylabel("Porsi menit keterlambatan (%)")
    ax.set_title("Penyebab keterlambatan (penerbangan terlambat >= 15 menit)")
    ax.set_ylim(0, max(df["share"].max() * 100 * 1.15, 1))
    plt.setp(ax.get_xticklabels(), rotation=15, ha="right")
    _save(fig, out)


def _chart_airports(df: pd.DataFrame, out: Path) -> None:
    d = df.head(15).sort_values("dep_delay_rate")
    fig, ax = plt.subplots(figsize=(8.5, 5.5))
    bars = ax.barh(d["airport_code"] + " " + d["city"].fillna(""), d["dep_delay_rate"] * 100, color="#9467bd")
    ax.bar_label(bars, fmt="%.1f%%", padding=3)
    ax.set_xlabel("Keberangkatan terlambat >= 15 menit (%)")
    ax.set_title("15 bandara asal dengan keterlambatan keberangkatan tertinggi")
    ax.set_xlim(0, max(d["dep_delay_rate"].max() * 100 * 1.15, 1))
    _save(fig, out)


def _chart_hours(df: pd.DataFrame, out: Path) -> None:
    fig, ax = plt.subplots(figsize=(8.5, 4.5))
    ax.plot(df["hour"], df["delay_rate"] * 100, marker="o", color="#2ca02c")
    ax.set_xlabel("Jam keberangkatan terjadwal")
    ax.set_ylabel("% terlambat >= 15 menit")
    ax.set_title("Keterlambatan menumpuk sepanjang hari")
    ax.set_xticks(range(0, 24, 2))
    _save(fig, out)


def run_analysis(con, results_dir: Path, min_airport_flights: int = 500) -> dict:
    results_dir = Path(results_dir)
    results_dir.mkdir(parents=True, exist_ok=True)
    total = con.execute("SELECT count(*) FROM fact_flights").fetchone()[0]
    if not total:
        raise RuntimeError("Tidak ada penerbangan di warehouse untuk dianalisis.")

    overall = con.execute("""
        SELECT count(*), count(*) FILTER (WHERE flight_status = 'completed'),
               count(*) FILTER (WHERE flight_status = 'cancelled'),
               count(*) FILTER (WHERE flight_status = 'diverted'),
               avg(is_delayed), avg(arrival_delay) FILTER (WHERE flight_status = 'completed'),
               corr(scheduled_departure_hour, arrival_delay) FILTER (WHERE flight_status = 'completed')
        FROM fact_flights""").fetchone()
    n, completed, cancelled, diverted, delay_rate, mean_arr, corr_hour = overall

    airlines = con.execute(AIRLINE_SQL).fetchdf()
    airlines["cancel_rate"] = airlines["cancelled"] / airlines["flights"]
    airlines = airlines.sort_values("delay_rate", ascending=False).round(4)
    months = con.execute(MONTH_SQL).fetchdf().round(4)
    hours = con.execute(HOUR_SQL).fetchdf().round(4)
    cancels = con.execute(CANCEL_SQL).fetchdf()
    airports = con.execute(AIRPORT_SQL, [min_airport_flights]).fetchdf().round(4)

    cause_row = con.execute(CAUSE_SQL).fetchdf().iloc[0]
    cause_total = float(sum(cause_row[c] for c in CAUSE_LABELS) or 0)
    causes = pd.DataFrame(
        {
            "cause": [CAUSE_LABELS[c] for c in CAUSE_LABELS],
            "minutes": [float(cause_row[c] or 0) for c in CAUSE_LABELS],
        }
    )
    causes["share"] = (causes["minutes"] / cause_total).round(4) if cause_total else 0.0

    excluded = con.execute("""
        SELECT count(*) FROM fact_flights f JOIN dim_airport a ON a.airport_code = f.origin_airport
        WHERE NOT a.has_details""").fetchone()[0]

    airlines.to_csv(results_dir / "airline_performance.csv", index=False)
    months.to_csv(results_dir / "monthly_trend.csv", index=False)
    hours.to_csv(results_dir / "delay_by_hour.csv", index=False)
    causes.to_csv(results_dir / "delay_causes.csv", index=False)
    cancels.to_csv(results_dir / "cancellation_reasons.csv", index=False)
    airports.to_csv(results_dir / "airport_delay.csv", index=False)

    _chart_airlines(airlines, results_dir / "airline_delay_rate.png")
    _chart_months(months, results_dir / "monthly_trend.png")
    _chart_hours(hours, results_dir / "delay_by_hour.png")
    if cause_total:
        _chart_causes(causes, results_dir / "delay_causes.png")
    if len(airports):
        _chart_airports(airports, results_dir / "airport_delay_rate.png")
    else:
        log.warning("Tidak ada bandara dengan >= %d penerbangan; grafik bandara dilewati.", min_airport_flights)

    best, worst = airlines.iloc[-1], airlines.iloc[0]
    worst_month = months.sort_values("delay_rate", ascending=False).iloc[0]
    # jam yang terlalu sepi (< 0,5% penerbangan) tidak dipakai untuk peringkat agar tidak menyesatkan
    busy_hours = hours[hours["flights"] >= max(1, 0.005 * n)]
    worst_hour = (busy_hours if len(busy_hours) else hours).sort_values("delay_rate", ascending=False).iloc[0]
    summary = {
        "flights_total": int(n),
        "flights_completed": int(completed),
        "cancel_rate": round(cancelled / n, 4),
        "diverted_rate": round(diverted / n, 4),
        "delay_rate_arrival_15min": round(float(delay_rate), 4),
        "mean_arrival_delay_min": round(float(mean_arr), 2),
        "airline_lowest_delay": f"{best['airline_name']} ({best['delay_rate']:.1%})",
        "airline_highest_delay": f"{worst['airline_name']} ({worst['delay_rate']:.1%})",
        "month_highest_delay": f"{MONTH_ID[int(worst_month['month']) - 1]} ({worst_month['delay_rate']:.1%})",
        "hour_highest_delay": f"jam {int(worst_hour['hour'])} ({worst_hour['delay_rate']:.1%})",
        "top_cancellation_reason": (
            f"{cancels.iloc[0]['reason_name']} ({int(cancels.iloc[0]['cancelled'])} penerbangan)"
            if len(cancels) else "tidak ada pembatalan"
        ),
        "top_delay_cause": (
            f"{causes.sort_values('share', ascending=False).iloc[0]['cause']}"
            f" ({causes['share'].max():.1%} dari menit keterlambatan)" if cause_total else "tidak ada data penyebab"
        ),
        "pearson_hour_vs_arrival_delay": round(float(corr_hour), 3) if corr_hour is not None else None,
        "origin_flights_without_airport_detail": int(excluded),
    }
    pct = {"cancel_rate", "diverted_rate", "delay_rate_arrival_15min"}
    lines = "\n".join(
        f"- {SUMMARY_LABELS[k]}: {v:.1%}" if k in pct else f"- {SUMMARY_LABELS[k]}: {v}"
        for k, v in summary.items()
    )
    (results_dir / "summary.md").write_text(
        "# Ringkasan analisis keterlambatan dan pembatalan penerbangan 2015\n\n" + lines + "\n\n"
        "Catatan: analisis per bandara mengecualikan penerbangan yang kode bandaranya belum terpetakan "
        "(lihat docs/data_source.md, bagian keterbatasan).\n",
        encoding="utf-8",
    )
    log.info("Analisis selesai: %s", summary)
    return summary
