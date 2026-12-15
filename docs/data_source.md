# Dokumentasi sumber data

## Identitas dataset

| Item | Isi |
| --- | --- |
| Nama | 2015 Flight Delays and Cancellations |
| Tautan | https://www.kaggle.com/datasets/usdot/flight-delays |
| Pemilik / penerbit | U.S. Department of Transportation (DOT), Bureau of Transportation Statistics; diunggah ke Kaggle oleh akun "Department of Transportation" |
| Lisensi | CC0: Public Domain (sesuai kotak "License" di halaman Kaggle) |
| Tanggal akses | 14 Desember 2026 |
| Versi Kaggle | (isi nomor versi dari halaman dataset, bagian Data Card) |
| Periode data | 1 Januari sampai 31 Desember 2015 (menurut halaman Kaggle, terakhir diperbarui sekitar 10 tahun lalu; frekuensi pembaruan tidak ditentukan) |
| Isi | `flights.csv` (5.819.079 baris, 31 kolom), `airlines.csv` (14 baris), `airports.csv` (322 baris) |
| Unit observasi | satu penerbangan terjadwal (`flights`), satu maskapai (`airlines`), satu bandara (`airports`) |
| Cakupan | penerbangan domestik AS oleh maskapai besar yang dilaporkan ke DOT |

Dataset berasal dari data pemerintah AS yang dirilis publik dan berlisensi domain publik, sehingga tidak ada
batasan penggunaan atau pengunggahan ulang. Repo ini hanya menyertakan sampel 3.000 baris acak di `data/sample/`
(sumber yang sama), sedangkan berkas penuh diunduh sendiri.

## Skema yang dipakai pipeline (kontrak)

`flights.csv`: YEAR, MONTH, DAY, DAY_OF_WEEK, AIRLINE, FLIGHT_NUMBER, TAIL_NUMBER, ORIGIN_AIRPORT,
DESTINATION_AIRPORT, SCHEDULED_DEPARTURE, DEPARTURE_TIME, DEPARTURE_DELAY, TAXI_OUT, WHEELS_OFF, SCHEDULED_TIME,
ELAPSED_TIME, AIR_TIME, DISTANCE, WHEELS_ON, TAXI_IN, SCHEDULED_ARRIVAL, ARRIVAL_TIME, ARRIVAL_DELAY, DIVERTED,
CANCELLED, CANCELLATION_REASON, AIR_SYSTEM_DELAY, SECURITY_DELAY, AIRLINE_DELAY, LATE_AIRCRAFT_DELAY, WEATHER_DELAY.

`airlines.csv`: IATA_CODE, AIRLINE. `airports.csv`: IATA_CODE, AIRPORT, CITY, STATE, COUNTRY, LATITUDE, LONGITUDE.

Jika berkas Anda punya kolom berbeda dari daftar di atas, pipeline berhenti dengan `SchemaDriftError` yang menyebut
kolom hilang dan kolom tambahan. Daftar kolom di atas sudah dicocokkan dengan profil `flights.csv` penuh
(31 kolom, 5.819.079 baris) dan dengan sampel asli di `data/sample/`.

## Arti kolom penting

| Kolom | Arti |
| --- | --- |
| SCHEDULED_DEPARTURE, DEPARTURE_TIME, SCHEDULED_ARRIVAL, ARRIVAL_TIME, WHEELS_OFF, WHEELS_ON | jam lokal format HHMM (mis. 1945 = 19:45); 2400 berarti tengah malam |
| DEPARTURE_DELAY, ARRIVAL_DELAY | menit; negatif berarti lebih awal dari jadwal |
| CANCELLED, DIVERTED | 1 bila dibatalkan, 1 bila dialihkan ke bandara lain |
| CANCELLATION_REASON | A = maskapai, B = cuaca, C = sistem lalu lintas udara nasional, D = keamanan |
| AIR_SYSTEM_DELAY ... WEATHER_DELAY | menit keterlambatan per penyebab; hanya terisi bila ARRIVAL_DELAY >= 15 menit, dan jumlahnya sama dengan ARRIVAL_DELAY |
| DISTANCE | jarak dalam mil |

Definisi "terlambat" di analisis mengikuti standar DOT: tiba >= 15 menit setelah jadwal, dihitung hanya untuk
penerbangan yang selesai (tidak dibatalkan, tidak dialihkan).

## Temuan profil data dan cara pipeline menanganinya

| Temuan | Bukti | Penanganan |
| --- | --- | --- |
| **Seluruh bulan Oktober memakai ID bandara numerik** (mis. `11618`, `13930`), bukan kode IATA. Jumlahnya 486.165 baris, sama persis dengan jumlah penerbangan Oktober | profil `flights.csv` penuh; sampel: 225 dari 225 baris Oktober | Kontrak menerima kode numerik 4 sampai 6 digit. Kode tidak ada di `airports.csv`, sehingga disimpan sebagai `ID:<kode>` di `dim_airport` dengan `has_details = false`. Analisis per bandara mengecualikan baris ini; analisis per maskapai, bulan, jam, dan penyebab tetap memakai semuanya. Jika Anda punya pemetaan ID ke IATA, taruh di `data/reference/airport_id_lookup.csv` (kolom `airport_id,iata_code`) dan pipeline memakainya otomatis |
| Penerbangan batal: `DEPARTURE_TIME`, `ARRIVAL_DELAY`, dan kolom lain kosong; alasan batal terisi | 89.884 batal (A 25.262, B 48.851, C 15.749, D 22) | Kontrak mewajibkan alasan pada penerbangan batal dan melarang `ARRIVAL_DELAY` terisi |
| Penerbangan dialihkan tidak punya `ARRIVAL_DELAY` | `ARRIVAL_DELAY` kosong pada 105.071 baris: 89.884 di antaranya batal, selisihnya penerbangan dialihkan (pada sampel, semua penerbangan dialihkan memang tanpa `ARRIVAL_DELAY`) | Status `diverted` dan tidak dihitung terlambat |
| Kolom penyebab keterlambatan kosong pada 4.755.640 baris | profil null | Aturan all-or-none dan total penyebab = `ARRIVAL_DELAY`; dicek ulang oleh data quality test |
| `TAIL_NUMBER` kosong 14.721 baris, `SCHEDULED_TIME` kosong 6 baris | profil null | Kedua kolom opsional di kontrak |
| 3 bandara tanpa koordinat (ECP, PBG, UST) | `airports.csv` | `LATITUDE` dan `LONGITUDE` opsional |
| Jam 2400 sebagai tengah malam | sampel | Diterima kontrak; diubah menjadi 00:00 hari berikutnya saat membentuk `scheduled_departure_ts` |

## Keterbatasan data

* Hanya penerbangan domestik AS tahun 2015 oleh maskapai besar (14 maskapai); tidak mewakili maskapai kecil,
  penerbangan internasional, atau tahun lain.
* Keterlambatan dihitung per penerbangan terhadap jadwal; dataset tidak memuat cuaca atau kepadatan lalu lintas
  secara langsung, hanya kategori penyebab yang dilaporkan maskapai.
* Penyebab keterlambatan hanya tersedia untuk penerbangan yang terlambat >= 15 menit.
* Bulan Oktober tidak bisa dianalisis per bandara selama ID numerik belum dipetakan ke kode IATA.
* Kunci alami penerbangan (tanggal, maskapai, nomor penerbangan, nomor ekor, asal, tujuan, jam jadwal) dipakai untuk
  mendeteksi duplikat; baris dengan kunci sama dikarantina sebagai duplikat dan hanya yang pertama dimuat.
* Hasil bersifat deskriptif (asosiasi), bukan kausal. Perbandingan maskapai belum mengendalikan rute, bandara,
  atau jam keberangkatan yang berbeda antar maskapai.
