"""Hasilkan diagram arsitektur dan star schema (PNG) untuk README dan laporan."""
from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyBboxPatch  # noqa: E402

OUT = Path(__file__).resolve().parent.parent / "docs"


def box(ax, x, y, w, h, text, fc="#dbe9f6", ec="#2b5f8a", fs=9):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08", fc=fc, ec=ec, lw=1.4))
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=fs, wrap=True)


def arrow(ax, x1, y1, x2, y2, text="", color="#333", style="->"):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1), arrowprops=dict(arrowstyle=style, color=color, lw=1.4))
    if text:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2, text, ha="center", va="center", fontsize=7.5, color=color,
                bbox=dict(fc="white", ec="none", pad=1.5))


def architecture() -> None:
    fig, ax = plt.subplots(figsize=(13, 6.2))
    ax.set_xlim(0, 13)
    ax.set_ylim(0, 6.2)
    ax.axis("off")
    ax.text(6.5, 5.95, "Arsitektur dan alur data pipeline penerbangan 2015", ha="center", fontsize=13, weight="bold")

    ax.add_patch(FancyBboxPatch((0.2, 0.8), 12.6, 4.5, boxstyle="round,pad=0.02,rounding_size=0.1",
                                fc="#fafafa", ec="#999", lw=1, ls="--"))
    ax.text(0.4, 5.05, "Orkestrasi: Apache Airflow (flight_incremental_pipeline)", fontsize=8.5, color="#555",
            style="italic")

    box(ax, 0.4, 3.0, 1.7, 1.2, "Sumber\nKaggle: 2015 Flight\nDelays (CC0)\nflights, airlines,\nairports",
        "#fff2cc", "#b8860b", 8.5)
    box(ax, 2.5, 3.0, 1.9, 1.2, "1. Ingestion\nretry+backoff, timeout,\nrate limit, watermark\n(batch bulanan)")
    box(ax, 4.8, 3.0, 1.7, 1.2, "Raw Parquet\ndata/raw/\n(tidak diubah)", "#e2f0d9", "#548235")
    box(ax, 6.9, 3.0, 1.9, 1.2, "2. Validasi kontrak\nPydantic + cek skema\n+ integritas referensial")
    box(ax, 9.2, 3.0, 1.7, 1.2, "Staging Parquet\n(baris valid)", "#e2f0d9", "#548235")
    box(ax, 11.2, 3.0, 1.5, 1.2, "3. Transformasi\ncleaning, dimensi,\nfakta", fs=8.5)
    box(ax, 6.2, 4.5, 3.3, 0.55, "Karantina: baris invalid + alasan tercatat", "#fce4d6", "#c55a11", 8)
    box(ax, 11.2, 1.1, 1.5, 1.2, "4. Load atomik\nDuckDB star\nschema", "#e2f0d9", "#548235")
    box(ax, 9.2, 1.1, 1.7, 1.2, "5. Data quality test\nPK/FK, rekonsiliasi,\nstatus, penyebab", fs=8.5)
    box(ax, 6.9, 1.1, 1.9, 1.2, "6. Finalize\nwatermark maju\n(hanya jika lolos)", "#e2f0d9", "#548235")
    box(ax, 4.8, 1.1, 1.7, 1.2, "7. Analisis\nmaskapai, bulan,\nbandara, penyebab", "#e2f0d9", "#548235", 8.5)
    box(ax, 2.5, 1.1, 1.9, 1.2, "Hasil\nresults/*.csv, *.png\nsummary.md", "#fff2cc", "#b8860b")

    for x1, x2 in [(2.1, 2.5), (4.4, 4.8), (6.5, 6.9), (8.8, 9.2), (10.9, 11.2)]:
        arrow(ax, x1, 3.6, x2, 3.6)
    arrow(ax, 7.85, 4.2, 7.85, 4.5, "", "#c55a11")
    ax.text(8.0, 4.35, "invalid", fontsize=7.5, color="#c55a11", va="center")
    arrow(ax, 11.95, 3.0, 11.95, 2.3)
    arrow(ax, 11.2, 1.7, 10.9, 1.7)
    arrow(ax, 9.2, 1.7, 8.8, 1.7)
    arrow(ax, 6.9, 1.7, 6.5, 1.7)
    arrow(ax, 4.8, 1.7, 4.4, 1.7)

    box(ax, 3.4, 0.1, 6.5, 0.5, "Monitoring dan alert: pipeline.log, alerts.jsonl, webhook, etl_batch_log",
        "#f8cbad", "#c00000", 8)
    fig.savefig(OUT / "architecture.png", dpi=170, bbox_inches="tight")
    plt.close(fig)


def star() -> None:
    fig, ax = plt.subplots(figsize=(12, 6.5))
    ax.set_xlim(0, 12)
    ax.set_ylim(0, 6.5)
    ax.axis("off")
    ax.text(6, 6.2, "Star Schema di DuckDB", ha="center", fontsize=13, weight="bold")
    ff = ("fact_flights (grain: 1 penerbangan)\n"
          "flight_id, date_key, airline_code\n"
          "origin_airport, destination_airport\n"
          "flight_status, cancellation_reason\n"
          "distance, scheduled_departure_hour\n"
          "departure_delay, arrival_delay\n"
          "is_dep_delayed, is_delayed\n"
          "taxi_out, taxi_in, air_time\n"
          "delay_air_system, delay_security,\n"
          "delay_airline, delay_late_aircraft,\n"
          "delay_weather, batch_id")
    box(ax, 4.0, 1.4, 4.0, 3.4, ff, "#fff2cc", "#b8860b", 8.5)
    box(ax, 0.3, 4.5, 2.6, 1.3, "dim_airline\nairline_code, airline_name", fs=8.5)
    box(ax, 9.1, 4.5, 2.6, 1.3, "dim_date\ndate_key, full_date, year,\nquarter, month, day_of_week,\nis_weekend",
        fs=8.5)
    box(ax, 0.3, 0.5, 2.6, 1.6,
        "dim_airport (asal, tujuan)\nairport_code, airport_name,\ncity, state, latitude,\nlongitude, has_details",
        fs=8.5)
    box(ax, 9.1, 0.5, 2.6, 1.3, "dim_cancellation_reason\nreason_code (A-D),\nreason_name",
        fs=8.5)
    arrow(ax, 2.9, 5.1, 4.0, 4.3, "airline_code", style="-")
    arrow(ax, 9.1, 5.1, 8.0, 4.3, "date_key", style="-")
    arrow(ax, 2.9, 1.3, 4.0, 2.3, "origin / destination", style="-")
    arrow(ax, 9.1, 1.2, 8.0, 2.3, "cancellation_reason", style="-")
    ax.text(6, 0.12, "Kunci dimensi memakai kode IATA; dim_date memakai date_key YYYYMMDD.\n"
            "Kode bandara numerik (Oktober) disimpan sebagai 'ID:<kode>' dengan has_details = false.",
            ha="center", va="bottom", fontsize=7.5, style="italic", color="#555")
    fig.savefig(OUT / "star_schema.png", dpi=170, bbox_inches="tight")
    plt.close(fig)


if __name__ == "__main__":
    OUT.mkdir(exist_ok=True)
    architecture()
    star()
    print("docs/architecture.png, docs/star_schema.png")
