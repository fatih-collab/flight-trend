# Pipeline Data Penerbangan 2015: ingestion inkremental, kontrak data, star schema, orkestrasi Airflow

Proyek akhir mata kuliah Data Processing Workflow (tugas individu). Pipeline end-to-end untuk dataset Kaggle
**2015 Flight Delays and Cancellations** (U.S. DOT, 5,8 juta penerbangan domestik AS) yang menjawab:

> **Maskapai dan bandara mana yang paling sering terlambat atau membatalkan penerbangan pada 2015, kapan itu
> terjadi, dan apa penyebabnya?**

Penilaian proyek menitikberatkan pada keandalan, kualitas, dan keterlacakan workflow, jadi fokus repo ini adalah
pipeline yang dapat dijalankan ulang tanpa duplikasi, menolak data buruk dengan alasan tercatat, memberi tahu saat
gagal, dan dapat diuji otomatis.

![Arsitektur](docs/architecture.png)

## Dataset

| Item | Isi |
| --- | --- |
| Nama | 2015 Flight Delays and Cancellations |
| Tautan | https://www.kaggle.com/datasets/usdot/flight-delays |
| Penerbit | U.S. Department of Transportation, Bureau of Transportation Statistics |
| Lisensi | CC0: Public Domain |
| Periode | 1 Januari sampai 31 Desember 2015 |
| Isi | `flights.csv` (5.819.079 baris), `airlines.csv` (14), `airports.csv` (322) |
| Unit observasi | satu penerbangan terjadwal |
| Tanggal akses | 14 Desember 2026 |

Dokumentasi skema, temuan profil data, dan keterbatasan ada di [docs/data_source.md](docs/data_source.md).
Berkas penuh **tidak** disertakan di repo; sampel asli 3.000 baris ada di `data/sample/`.

**Temuan penting:** seluruh bulan Oktober memakai ID bandara numerik, bukan kode IATA. Pipeline menanganinya secara
eksplisit (lihat bagian *Rancangan*), bukan membuangnya.

## Struktur repo

```
.
├── dags/flight_dag.py             DAG Airflow
├── src/flight_pipeline/
│   ├── source.py                  sumber CSV + pengunduh Kaggle (streaming, timeout, retry, rate limit)
│   ├── retry.py                   retry exponential backoff dan RateLimiter
│   ├── ingestion.py               ingestion inkremental per bulan (watermark), simpan Parquet
│   ├── contracts.py               kontrak data (Pydantic) dan pemeriksaan skema
│   ├── validation.py              validasi baris, karantina beserta alasan, ambang karantina
│   ├── transform.py               cleaning, pemetaan kode bandara, pembentukan dimensi/fakta
│   ├── warehouse.py               DuckDB star schema, load atomik, watermark
│   ├── quality.py                 data quality test pada warehouse
│   ├── analysis.py                analisis dan grafik
│   ├── alerts.py                  log, alerts.jsonl, webhook opsional
│   ├── pipeline.py                tahap-tahap pipeline (dipakai CLI dan DAG)
│   └── cli.py                     antarmuka perintah
├── tests/                         unit test, data quality test, test DAG, uji pada sampel asli
├── scripts/                       make_sample.py, make_diagrams.py
├── data/sample/                   sampel asli 3.000 penerbangan (CC0)
├── docs/                          diagram dan dokumentasi sumber data
├── Dockerfile, docker-compose.yml
├── .github/workflows/ci.yml       lint + test + pipeline pada sampel + test DAG + build Docker
├── .env.example                   contoh konfigurasi (tanpa secret)
└── requirements*.txt, pyproject.toml
```

## Cara menjalankan

### A. Manual lewat CLI (tanpa Docker)

Windows PowerShell (di Linux/macOS ganti aktivasi dengan `source .venv/bin/activate`):

```powershell
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements-dev.txt
pip install -e .

# 1. Siapkan data penuh. Pilih salah satu:
#    a) unduh zip dari halaman Kaggle, ekstrak flights.csv, airlines.csv, airports.csv ke data\source\
#    b) unduh lewat API (kredensial dari environment, bukan dari kode):
$env:KAGGLE_USERNAME = "nama_pengguna_kaggle"
$env:KAGGLE_KEY = "kunci_api_kaggle"
python -m flight_pipeline.cli download

# 2. Jalankan pipeline
python -m flight_pipeline.cli plan                   # batch (bulan) berikutnya
python -m flight_pipeline.cli run --max-batches 3    # proses 3 bulan pertama
python -m flight_pipeline.cli run                    # proses semua batch tersisa
python -m flight_pipeline.cli status                 # watermark dan log tiap batch
python -m flight_pipeline.cli analyze                # tabel dan grafik di results\
python -m flight_pipeline.cli quarantine             # ringkasan baris yang dikarantina dan alasannya
python -m flight_pipeline.cli sql "SELECT count(*) AS flights FROM fact_flights"   # query warehouse (read-only)
```

**Demo cepat pada sampel asli** (tanpa mengunduh 500 MB; hasil analisis hanya ilustrasi karena sampel kecil):

```powershell
$env:FLIGHT_SOURCE_DIR = "data\sample"
$env:FLIGHT_DATA_DIR = "demo_data"
$env:FLIGHT_MIN_AIRPORT_FLIGHTS = "5"
python -m flight_pipeline.cli run
python -m flight_pipeline.cli analyze
```

Kebutuhan sumber daya untuk data penuh (hasil uji satu bulan sintetis 524 ribu baris di sandbox): sekitar 1,3 GB RAM
saat puncak dan 15 sampai 25 detik per batch. Siapkan ruang disk kosong beberapa GB untuk seluruh lapisan data
(perkiraan, belum diukur pada data penuh).

Menjalankan `run` dua kali tidak menggandakan data karena tahap load menghapus lalu menyisipkan ulang fakta milik
batch yang sama dalam satu transaksi, dan dimensi memakai upsert.

### B. Terjadwal dengan Airflow (Docker Compose)

```powershell
copy .env.example .env      # isi jika perlu; CSV penuh ditaruh di data\source\
docker compose up --build   # UI Airflow: http://localhost:8080
```

* Kata sandi admin dibuat otomatis oleh Airflow standalone:
  `docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt` (username `admin`).
* **Terjadwal**: DAG `flight_incremental_pipeline` berjalan `@daily`, satu batch (satu bulan data) per eksekusi,
  `catchup=False`, `max_active_runs=1`.
* **Manual**: tombol *Trigger DAG* di UI, atau
  `docker compose exec airflow airflow dags trigger flight_incremental_pipeline`.
* Jalankan CLI di dalam container: `docker compose run --rm --entrypoint python airflow -m flight_pipeline.cli status`.
* Untuk demo cepat, ubah `FLIGHT_SOURCE_DIR` di `docker-compose.yml` menjadi `/opt/airflow/data/sample`.

## Rancangan

**Ingestion** (`source.py`, `ingestion.py`). Sumber dataset adalah berkas zip dari REST API Kaggle: request memakai
timeout (connect 5 detik, read `FLIGHT_HTTP_TIMEOUT`), retry dengan exponential backoff dan jitter untuk HTTP
429/5xx/koneksi putus, dan `RateLimiter` antar request. Kegagalan autentikasi (401/403) tidak diulang. Zip ditulis ke
disk secara streaming dan diekstrak dengan perlindungan zip-slip. Karena dataset Kaggle berupa berkas, bukan API
berhalaman, **paginasi** diwujudkan sebagai pembacaan CSV per potongan (`chunksize`) agar memori kecil.
**Incremental loading** memakai watermark: satu batch adalah satu bulan (`YEAR`, `MONTH`); batch berikutnya adalah bulan
pertama setelah batch terakhir yang berstatus `success`. Data mentah disimpan apa adanya sebagai Parquet
(`data/raw/<tabel>/batch_id=YYYY-MM.parquet`), ditulis atomik (tulis file sementara lalu `os.replace`).

**Kontrak data dan validasi** (`contracts.py`, `validation.py`). Setiap tabel punya model Pydantic dengan
`extra="forbid"`, tipe, rentang, dan aturan bisnis. Untuk penerbangan, antara lain: tanggal harus valid dan sesuai
`DAY_OF_WEEK`; jam HHMM harus valid (0 sampai 2400, menit < 60); penerbangan batal wajib punya alasan dan tidak boleh
punya `ARRIVAL_DELAY`; penerbangan selesai wajib punya `DEPARTURE_DELAY` dan `ARRIVAL_DELAY`; kelima kolom penyebab
terisi semua atau kosong semua dan jumlahnya sama dengan `ARRIVAL_DELAY`. Tiga lapis penjagaan:

1. **Skema**: kolom harus persis sama dengan kontrak. Menyimpang berarti `SchemaDriftError` dan seluruh batch berhenti.
2. **Baris**: baris tidak valid atau duplikat kunci dikarantina di `data/quarantine/`, lengkap dengan alasan dan JSON baris.
3. **Referensial**: penerbangan dengan maskapai atau bandara (kode IATA) yang tidak ada di tabel referensi ikut dikarantina.

Bila rasio karantina tabel penerbangan melebihi `FLIGHT_QUARANTINE_MAX_RATIO` (default 5%), batch **gagal**, bukan
dimuat sebagian.

**Kode bandara numerik (Oktober).** Sumber memakai ID numerik DOT untuk seluruh penerbangan Oktober. Kode itu lolos
kontrak, tetapi tidak ada di `airports.csv`; pada transformasi menjadi `ID:<kode>` di `dim_airport` dengan
`has_details = false` (atau dipetakan ke IATA bila `data/reference/airport_id_lookup.csv` tersedia). Data quality test
melaporkan porsi baris ini sebagai informasi, dan analisis per bandara mengecualikannya.

**Star schema** (`warehouse.py`). Satu tabel fakta dan empat dimensi di DuckDB:

![Star schema](docs/star_schema.png)

* `fact_flights` (grain satu penerbangan): status (`completed`, `cancelled`, `diverted`), keterlambatan, jarak, waktu
  taxi dan udara, penyebab keterlambatan, `is_delayed` (>= 15 menit, hanya penerbangan selesai).
* `dim_airline`, `dim_airport` (asal dan tujuan), `dim_date`, `dim_cancellation_reason`.
* `etl_batch_log`: status tiap batch (`running`, `loaded`, `success`, `failed`) dan pesan error.

Tabel fakta sengaja tanpa `PRIMARY KEY` karena DuckDB versi lama menolak DELETE lalu INSERT kunci yang sama dalam satu
transaksi; keunikan grain dijaga oleh data quality test.

**Idempotensi dan pemulihan.** Setiap tahap bekerja per `batch_id` dan menimpa keluaran sebelumnya. Load berjalan
dalam satu transaksi (rollback bila gagal). Watermark maju hanya setelah load **dan** data quality test lolos (tahap
`finalize`). Batch gagal bisa dijalankan ulang kapan saja.

**Data quality test** (`quality.py`, dijalankan setiap batch): keunikan `flight_id`, FK fakta ke dimensi, ukuran valid,
konsistensi status dan alasan batal, total penyebab = `ARRIVAL_DELAY`, konsistensi `is_delayed`, serta rekonsiliasi
jumlah penerbangan, total jarak, dan jumlah pembatalan antara staging dan warehouse. Hasil disimpan di
`data/reports/quality_<batch>.json`.

## Pengujian

```powershell
ruff check .
pytest --cov=flight_pipeline --cov-report=term-missing
```

Cakupan test: retry/backoff/rate limit, pengunduh Kaggle (dengan sesi palsu: 429 lalu sukses, 401 tidak diulang,
zip-slip, dataset tidak lengkap, streaming), kontrak (puluhan kasus valid dan tidak valid), karantina, ambang karantina,
schema drift, pemetaan kode bandara numerik, pipeline end-to-end, idempotensi, rollback, pemulihan setelah gagal, data
quality test yang menangkap pelanggaran, analisis, CLI, dan DAG. Dua test berjalan pada **sampel asli** 3.000
penerbangan dan membandingkan hasil warehouse dengan hitungan independen dari CSV (jumlah batal, dialihkan, terlambat,
total jarak). Sebagian test memakai data buatan kecil (`tests/fixtures.py`) hanya untuk membuat baris kotor yang
disengaja; dataset proyek tetap data asli Kaggle. Test DAG memuat `DagBag` Airflow bila Airflow terpasang (dijalankan
di job `dag-test` CI).

## Monitoring, alert, dan demo kegagalan

* Log pipeline: `data/logs/pipeline.log`. Setiap kegagalan menambah satu baris JSON ke `data/logs/alerts.jsonl` dan,
  bila `FLIGHT_ALERT_WEBHOOK_URL` diisi, mengirim pesan ke webhook (Slack/Discord/Teams).
* Di Airflow, `on_failure_callback` mencatat batch `failed` dan mengirim alert yang sama.
* `python -m flight_pipeline.cli status` menampilkan watermark dan riwayat batch.

**Demo kegagalan aman** (tidak merusak data mentah atau warehouse):

```powershell
python -m flight_pipeline.cli run --max-batches 1                  # batch pertama sukses
python -m flight_pipeline.cli run --max-batches 1 --inject bad_data
#   40% jarak penerbangan dibuat negatif di memori -> karantina melewati ambang -> batch GAGAL, alert tercatat
python -m flight_pipeline.cli quarantine                           # ambil screenshot SEKARANG: alasan karantina batch gagal
python -m flight_pipeline.cli status                               # batch kedua berstatus failed, watermark tidak maju
python -m flight_pipeline.cli run --max-batches 1                  # PEMULIHAN: tanpa injeksi, batch sukses
```

Mode lain: `--inject load_failure` memicu error setelah DELETE dan sebelum INSERT untuk membuktikan rollback
(`cli sql "SELECT count(*) FROM fact_flights"` sebelum dan sesudahnya sama).

## CI/CD

`.github/workflows/ci.yml` menjalankan pada setiap push dan pull request: `ruff check`, `pytest` (Python 3.10 dan
3.12), pipeline penuh pada sampel asli, test DAG dengan Airflow 2.10.5, dan `docker compose build`. Konfigurasi tidak
berisi secret; kredensial Kaggle dan webhook hanya dari environment (`.env` ada di `.gitignore`).

## Analisis

`python -m flight_pipeline.cli analyze` menulis ke `results/`:

* `airline_performance.csv` dan `airline_delay_rate.png`: keterlambatan, pembatalan, dan pengalihan per maskapai
  (keluaran analitik utama).
* `monthly_trend.csv` dan `.png`: tren bulanan keterlambatan dan pembatalan.
* `delay_by_hour.csv` dan `.png`: keterlambatan menurut jam keberangkatan terjadwal.
* `airport_delay.csv` dan `.png`: bandara asal dengan keterlambatan keberangkatan tertinggi (minimal
  `FLIGHT_MIN_AIRPORT_FLIGHTS` penerbangan, hanya bandara yang sudah terpetakan).
* `delay_causes.csv` dan `.png`, `cancellation_reasons.csv`: penyebab keterlambatan dan pembatalan.
* `summary.md`: ringkasan angka utama.

## Keterbatasan

* Analisis bersifat deskriptif, bukan kausal: perbedaan antar maskapai belum mengendalikan rute, bandara, dan jam.
* Bulan Oktober tidak ikut analisis per bandara selama ID numerik belum dipetakan ke IATA.
* DuckDB hanya mengizinkan satu penulis, sehingga DAG dibatasi `max_active_runs=1` dan dijalankan berurutan.
* Dataset berhenti di 2015; jadwal `@daily` memproses satu bulan historis per hari sebagai simulasi data masuk bertahap.
* Penerbangan tanpa `YEAR` atau `MONTH` valid tidak bisa dibatch; jumlahnya dilaporkan sebagai peringatan saat `plan`.
* Duplikat kunci alami dikarantina (hanya baris pertama yang dimuat).
