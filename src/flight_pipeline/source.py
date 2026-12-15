"""Sumber data: CSV lokal (hasil unduhan Kaggle) dan pengunduh Kaggle dengan retry/timeout."""
from __future__ import annotations

import logging
import os
import time
import zipfile
from collections.abc import Iterator
from pathlib import Path

import pandas as pd
import requests

from .config import Settings
from .retry import RateLimiter, retry

log = logging.getLogger(__name__)

TABLE_FILES: dict[str, str] = {
    "flights": "flights.csv",
    "airlines": "airlines.csv",
    "airports": "airports.csv",
}


class SourceError(RuntimeError):
    pass


class LocalCsvSource:
    """Membaca CSV per potongan (chunk) agar memori tetap kecil (setara paginasi).

    Semua kolom dibaca sebagai string: tipe data baru ditetapkan oleh kontrak (contracts.py),
    sehingga data mentah tersimpan apa adanya.
    """

    def __init__(self, source_dir: Path, chunk_size: int = 50_000):
        self.source_dir = Path(source_dir)
        self.chunk_size = chunk_size

    def path(self, table: str) -> Path:
        p = self.source_dir / TABLE_FILES[table]
        if not p.exists():
            raise SourceError(
                f"File sumber tidak ditemukan: {p}. Unduh dataset Kaggle atau jalankan "
                "`python -m flight_pipeline.cli download`."
            )
        return p

    def iter_chunks(self, table: str, usecols: list[str] | None = None) -> Iterator[pd.DataFrame]:
        reader = pd.read_csv(
            self.path(table), dtype=str, chunksize=self.chunk_size, usecols=usecols, encoding="utf-8-sig"
        )
        yield from reader

    def read_table(self, table: str) -> pd.DataFrame:
        return pd.concat(list(self.iter_chunks(table)), ignore_index=True)


class _RetryableHTTP(Exception):
    """Status HTTP sementara (429/5xx) yang layak dicoba ulang."""


class KaggleDownloader:
    """Unduh dataset lewat REST API Kaggle dengan autentikasi Basic, timeout, retry, dan rate limit.

    Kredensial dibaca dari environment (KAGGLE_USERNAME, KAGGLE_KEY), tidak pernah disimpan di repo.
    Berkas zip (ratusan MB) ditulis ke disk secara streaming, bukan ditahan di memori.
    """

    API = "https://www.kaggle.com/api/v1/datasets/download/{dataset}"

    def __init__(self, settings: Settings, session: requests.Session | None = None, sleep=time.sleep):
        self.s = settings
        self.session = session or requests.Session()
        self.limiter = RateLimiter(settings.min_request_interval)
        self._sleep = sleep
        self._fetch = retry(
            max_attempts=settings.max_retries,
            base_delay=settings.backoff_base,
            retry_on=(requests.ConnectionError, requests.Timeout, _RetryableHTTP),
            sleep=sleep,
        )(self._fetch_once)

    def _fetch_once(self, url: str, target: Path) -> Path:
        self.limiter.wait()
        resp = self.session.get(
            url,
            auth=(self.s.kaggle_username, self.s.kaggle_key),
            timeout=(5, self.s.http_timeout),
            stream=True,
        )
        if resp.status_code == 429 or resp.status_code >= 500:
            raise _RetryableHTTP(f"HTTP {resp.status_code}")
        if resp.status_code in (401, 403):
            raise SourceError("Kaggle menolak kredensial (HTTP %d)." % resp.status_code)
        resp.raise_for_status()
        tmp = target.with_suffix(".part")
        try:
            with open(tmp, "wb") as fh:
                for block in resp.iter_content(chunk_size=1 << 20):
                    fh.write(block)
            os.replace(tmp, target)
        finally:
            tmp.unlink(missing_ok=True)
        return target

    def download(self, dest: Path) -> list[str]:
        if not (self.s.kaggle_username and self.s.kaggle_key):
            raise SourceError("Set KAGGLE_USERNAME dan KAGGLE_KEY (lihat .env.example).")
        dest = Path(dest)
        dest.mkdir(parents=True, exist_ok=True)
        archive = dest / "_download.zip"
        try:
            self._fetch(self.API.format(dataset=self.s.kaggle_dataset), archive)
            return self._safe_extract(archive, dest)
        finally:
            archive.unlink(missing_ok=True)

    @staticmethod
    def _safe_extract(archive: Path, dest: Path) -> list[str]:
        root = dest.resolve()
        with zipfile.ZipFile(archive) as zf:
            for member in zf.infolist():
                target = (dest / member.filename).resolve()
                if root != target and root not in target.parents:
                    raise SourceError(f"Entri zip tidak aman ditolak: {member.filename}")
            zf.extractall(dest)
            names = [m.filename for m in zf.infolist() if not m.is_dir()]
        missing = [f for f in TABLE_FILES.values() if not (dest / f).exists()]
        if missing:
            raise SourceError(f"Dataset tidak lengkap, file hilang: {missing}")
        log.info("Unduhan Kaggle selesai: %d file di %s", len(names), dest)
        return names
