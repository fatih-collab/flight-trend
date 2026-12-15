# Sampel data asli

`flights.csv` berisi 3.000 baris acak (`DataFrame.sample(3000, random_state=1)`) dari `flights.csv` penuh dataset
**2015 Flight Delays and Cancellations** (Kaggle `usdot/flight-delays`, lisensi CC0: Public Domain, sumber U.S. DOT).
`airlines.csv` (14 baris) dan `airports.csv` (322 baris) adalah salinan utuh dari dataset yang sama.

Kegunaan: demo cepat, pengujian pipeline pada data asli, dan CI. Jalankan pipeline pada sampel ini dengan
`FLIGHT_SOURCE_DIR=data/sample`. Sampel dibuat ulang dengan `scripts/make_sample.py`; sampel acak dari 5,8 juta baris
tidak mewakili seluruh dataset untuk kesimpulan analisis, jadi laporan memakai hasil dari data penuh.
