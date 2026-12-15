"""Antarmuka baris perintah: python -m flight_pipeline.cli <perintah>."""
from __future__ import annotations

import argparse
import sys

from . import analysis, pipeline, warehouse
from .alerts import setup_logging
from .config import load_settings
from .source import KaggleDownloader


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="flight_pipeline", description=__doc__)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("download", help="Unduh dataset dari Kaggle (butuh KAGGLE_USERNAME dan KAGGLE_KEY)")
    sub.add_parser("plan", help="Tampilkan batch (bulan) berikutnya yang akan diproses")
    run = sub.add_parser("run", help="Jalankan pipeline untuk satu atau beberapa batch")
    run.add_argument("--max-batches", type=int, default=None)
    run.add_argument("--inject", choices=pipeline.INJECT_MODES, default=None,
                     help="Demo kegagalan aman: bad_data atau load_failure")
    sub.add_parser("status", help="Tampilkan watermark dan log batch")
    sub.add_parser("analyze", help="Jalankan analisis dan simpan tabel/grafik ke results/")
    q = sub.add_parser("quarantine", help="Ringkas baris yang dikarantina beserta alasannya")
    q.add_argument("--batch", default=None, help="batch_id (default: semua batch yang punya karantina)")
    sql = sub.add_parser("sql", help="Jalankan query SELECT read-only ke warehouse (untuk bukti dan eksplorasi)")
    sql.add_argument("query")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    settings = load_settings()
    setup_logging(settings)

    if args.cmd == "download":
        names = KaggleDownloader(settings).download(settings.source_dir)
        print(f"{len(names)} file diunduh ke {settings.source_dir}")
        return 0
    if args.cmd == "plan":
        print(pipeline.plan_batch(settings) or "Tidak ada batch baru")
        return 0
    if args.cmd == "run":
        try:
            done = pipeline.run_pipeline(settings, args.max_batches, args.inject)
        except Exception as exc:  # alert sudah dikirim oleh run_batch
            print(f"PIPELINE GAGAL: {type(exc).__name__}: {exc}", file=sys.stderr)
            return 1
        print(f"Selesai. Batch diproses: {done}")
        return 0
    if args.cmd == "status":
        con = warehouse.connect(settings.warehouse_path)
        print("Watermark:", warehouse.get_watermark(con))
        print(con.execute("SELECT * FROM etl_batch_log ORDER BY batch_id").fetchdf().to_string(index=False))
        con.close()
        return 0
    if args.cmd == "analyze":
        con = warehouse.connect(settings.warehouse_path)
        try:
            print(analysis.run_analysis(con, settings.results_dir, settings.min_airport_flights))
        finally:
            con.close()
        return 0
    if args.cmd == "quarantine":
        return _show_quarantine(settings, args.batch)
    if args.cmd == "sql":
        import duckdb

        con = duckdb.connect(str(settings.warehouse_path), read_only=True)
        try:
            print(con.execute(args.query).fetchdf().to_string(index=False))
        finally:
            con.close()
        return 0
    return 2


def _show_quarantine(settings, batch: str | None) -> int:
    import pandas as pd

    files = sorted((settings.quarantine_dir / "quarantine").glob("batch_id=*.parquet"))
    if batch:
        files = [f for f in files if f.name == f"batch_id={batch}.parquet"]
    frames = [pd.read_parquet(f) for f in files]
    frames = [f for f in frames if len(f)]
    if not frames:
        print("Tidak ada baris karantina.")
        return 0
    df = pd.concat(frames, ignore_index=True)
    print(f"Total baris dikarantina: {len(df)}\n")
    summary = df.groupby(["batch_id", "table_name", "reason"]).size().rename("jumlah").reset_index()
    print(summary.to_string(index=False, max_colwidth=90))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
