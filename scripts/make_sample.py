"""Buat sampel kecil dari dataset penuh untuk demo cepat dan CI.

Mengambil N baris acak (seed tetap) dari flights.csv tanpa memuat seluruh berkas (dua kali lintasan,
per potongan) dan menyalin airlines.csv serta airports.csv utuh. Hasilnya bisa dipakai dengan
FLIGHT_SOURCE_DIR=<folder keluaran>.

    python scripts/make_sample.py --source data/source --out data/sample --rows 3000 --seed 1
"""
from __future__ import annotations

import argparse
import shutil
from pathlib import Path

import numpy as np
import pandas as pd


def make_sample(source: Path, out: Path, rows: int, seed: int, chunk_size: int = 200_000) -> int:
    flights = Path(source) / "flights.csv"
    total = sum(len(c) for c in pd.read_csv(flights, usecols=[0], dtype=str, chunksize=chunk_size))
    if rows > total:
        raise SystemExit(f"Diminta {rows} baris tetapi flights.csv hanya {total} baris.")
    chosen = np.sort(np.random.default_rng(seed).choice(total, size=rows, replace=False))

    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    parts, offset = [], 0
    for chunk in pd.read_csv(flights, dtype=str, chunksize=chunk_size):
        lo, hi = offset, offset + len(chunk)
        idx = chosen[(chosen >= lo) & (chosen < hi)] - lo
        parts.append(chunk.iloc[idx])
        offset = hi
    sample = pd.concat(parts, ignore_index=True)
    sample.to_csv(out / "flights.csv", index=False)
    for name in ("airlines.csv", "airports.csv"):
        shutil.copyfile(Path(source) / name, out / name)
    return len(sample)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--source", default="data/source")
    p.add_argument("--out", default="data/sample")
    p.add_argument("--rows", type=int, default=3000)
    p.add_argument("--seed", type=int, default=1)
    args = p.parse_args()
    n = make_sample(Path(args.source), Path(args.out), args.rows, args.seed)
    print(f"Sampel {n} penerbangan ditulis ke {args.out}")


if __name__ == "__main__":
    main()
