"""Data uji kecil dan deterministik dengan skema asli dataset (31 kolom flights.csv).

Hanya untuk test: membuat skenario yang tidak bisa dijamin ada di sampel asli (baris kotor yang disengaja).
Dataset proyek tetap '2015 Flight Delays and Cancellations' dari Kaggle; sampel asli ada di data/sample.
"""
from __future__ import annotations

import random
from datetime import date
from pathlib import Path

import pandas as pd

AIRLINES = [("AA", "American Airlines Inc."), ("DL", "Delta Air Lines Inc."),
            ("UA", "United Air Lines Inc."), ("WN", "Southwest Airlines Co.")]
AIRPORTS = [
    ("ATL", "Hartsfield-Jackson Atlanta International Airport", "Atlanta", "GA", "USA", "33.64044", "-84.42694"),
    ("ORD", "Chicago O'Hare International Airport", "Chicago", "IL", "USA", "41.9796", "-87.90446"),
    ("LAX", "Los Angeles International Airport", "Los Angeles", "CA", "USA", "33.94254", "-118.40807"),
    ("JFK", "John F. Kennedy International Airport", "New York", "NY", "USA", "40.63975", "-73.77892"),
    ("DEN", "Denver International Airport", "Denver", "CO", "USA", "39.85841", "-104.66700"),
    ("SFO", "San Francisco International Airport", "San Francisco", "CA", "USA", "37.619", "-122.37484"),
    ("SEA", "Seattle-Tacoma International Airport", "Seattle", "WA", "USA", "47.44898", "-122.30931"),
    ("ECP", "Northwest Florida Beaches International Airport", "Panama City", "FL", "USA", "", ""),
]
COLUMNS = [
    "YEAR", "MONTH", "DAY", "DAY_OF_WEEK", "AIRLINE", "FLIGHT_NUMBER", "TAIL_NUMBER", "ORIGIN_AIRPORT",
    "DESTINATION_AIRPORT", "SCHEDULED_DEPARTURE", "DEPARTURE_TIME", "DEPARTURE_DELAY", "TAXI_OUT", "WHEELS_OFF",
    "SCHEDULED_TIME", "ELAPSED_TIME", "AIR_TIME", "DISTANCE", "WHEELS_ON", "TAXI_IN", "SCHEDULED_ARRIVAL",
    "ARRIVAL_TIME", "ARRIVAL_DELAY", "DIVERTED", "CANCELLED", "CANCELLATION_REASON", "AIR_SYSTEM_DELAY",
    "SECURITY_DELAY", "AIRLINE_DELAY", "LATE_AIRCRAFT_DELAY", "WEATHER_DELAY",
]
MONTHS = (1, 2, 3)
PER_MONTH = 40


def hhmm(minutes: int) -> int:
    minutes %= 1440
    return (minutes // 60) * 100 + minutes % 60


def _split(total: int, rng: random.Random) -> list[int]:
    """Bagi total menit menjadi 5 penyebab (bilangan bulat, jumlahnya persis total)."""
    cuts = sorted(rng.randint(0, total) for _ in range(4))
    parts = [b - a for a, b in zip([0, *cuts], [*cuts, total], strict=True)]
    return parts


def _flight(rng: random.Random, month: int, serial: int) -> dict[str, str]:
    day = rng.randint(1, 28)
    airline = rng.choice(AIRLINES)[0]
    origin, dest = rng.sample([a[0] for a in AIRPORTS[:7]], 2)
    hour = rng.randint(6, 22)
    sched_dep = hour * 60 + rng.choice(range(0, 60, 5))
    sched_time = rng.randint(60, 300)
    dow = date(2015, month, day).isoweekday()
    row = dict.fromkeys(COLUMNS, "")
    row.update(
        YEAR="2015", MONTH=str(month), DAY=str(day), DAY_OF_WEEK=str(dow), AIRLINE=airline,
        FLIGHT_NUMBER=str(100 + serial), TAIL_NUMBER=f"N{serial:04d}XX", ORIGIN_AIRPORT=origin,
        DESTINATION_AIRPORT=dest, SCHEDULED_DEPARTURE=f"{hhmm(sched_dep):04d}".lstrip("0") or "0",
        SCHEDULED_TIME=f"{sched_time}.0", DISTANCE=str(rng.randint(200, 2500)),
        SCHEDULED_ARRIVAL=str(hhmm(sched_dep + sched_time)), DIVERTED="0", CANCELLED="0",
    )
    rng.random()  # menjaga urutan angka acak tetap sama antar versi fixture
    if serial % 20 == 0:  # batal (pasti ada di setiap bulan)
        row.update(CANCELLED="1", CANCELLATION_REASON=rng.choice("ABCD"))
        return row
    # keterlambatan cenderung makin besar pada jam keberangkatan yang makin malam (arah yang diuji)
    delayed = rng.random() < 0.05 + 0.025 * (hour - 6)
    dep_delay = rng.randint(15, 120) if delayed else rng.randint(-10, 10)
    arr_delay = dep_delay + rng.randint(-3, 3) if not delayed else max(15, dep_delay + rng.randint(-3, 3))
    row.update(
        DEPARTURE_TIME=str(hhmm(sched_dep + dep_delay)) + ".0", DEPARTURE_DELAY=f"{dep_delay}.0",
        TAXI_OUT="12.0", WHEELS_OFF=str(hhmm(sched_dep + dep_delay + 12)) + ".0",
    )
    if serial % 17 == 0:  # dialihkan (pasti ada di setiap bulan)
        row.update(DIVERTED="1", ARRIVAL_TIME=str(hhmm(sched_dep + sched_time + 40)) + ".0")
        return row
    row.update(
        ELAPSED_TIME=f"{sched_time}.0", AIR_TIME=f"{sched_time - 20}.0", TAXI_IN="8.0",
        WHEELS_ON=str(hhmm(sched_dep + dep_delay + sched_time - 8)) + ".0",
        ARRIVAL_TIME=str(hhmm(sched_dep + sched_time + arr_delay)) + ".0", ARRIVAL_DELAY=f"{arr_delay}.0",
    )
    if arr_delay >= 15:
        a, s, c, la, w = _split(arr_delay, rng)
        row.update(AIR_SYSTEM_DELAY=f"{a}.0", SECURITY_DELAY=f"{s}.0", AIRLINE_DELAY=f"{c}.0",
                   LATE_AIRCRAFT_DELAY=f"{la}.0", WEATHER_DELAY=f"{w}.0")
    return row


def _dirty_rows(base: dict[str, str]) -> list[dict[str, str]]:
    """Tujuh baris Januari yang sengaja melanggar kontrak atau integritas."""
    def mk(**kw):
        r = dict(base)
        r.update(kw)
        return r

    return [
        mk(FLIGHT_NUMBER="9001", TAIL_NUMBER="D1", DISTANCE="-5"),                       # jarak negatif
        mk(FLIGHT_NUMBER="9002", TAIL_NUMBER="D2", AIRLINE="ZZ"),                        # maskapai tak dikenal
        mk(FLIGHT_NUMBER="9003", TAIL_NUMBER="D3", ORIGIN_AIRPORT="XXX"),                # bandara tak dikenal
        mk(FLIGHT_NUMBER="9004", TAIL_NUMBER="D4", ARRIVAL_DELAY="90.0", AIR_SYSTEM_DELAY="10.0",
           SECURITY_DELAY="0.0", AIRLINE_DELAY="10.0", LATE_AIRCRAFT_DELAY="10.0", WEATHER_DELAY="10.0"),
        mk(FLIGHT_NUMBER="9005", TAIL_NUMBER="D5", CANCELLED="1", CANCELLATION_REASON="B",
           ARRIVAL_DELAY="30.0", AIR_SYSTEM_DELAY="", SECURITY_DELAY="", AIRLINE_DELAY="",
           LATE_AIRCRAFT_DELAY="", WEATHER_DELAY=""),                                    # batal tapi ada arrival_delay
        mk(FLIGHT_NUMBER="9006", TAIL_NUMBER="D6", SCHEDULED_DEPARTURE="2575"),          # jam HHMM tidak valid
    ]


def build_fixture(source_dir: Path, dirty: bool = True) -> dict:
    """Tulis flights.csv, airlines.csv, airports.csv ke source_dir. Kembalikan ringkasan jumlah baris."""
    source_dir = Path(source_dir)
    source_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(7)
    rows: list[dict[str, str]] = []
    serial = 0
    for month in MONTHS:
        for _ in range(PER_MONTH):
            serial += 1
            rows.append(_flight(rng, month, serial))
    # Tiga penerbangan Februari memakai ID bandara numerik seperti bulan Oktober di sumber asli.
    for _ in range(3):
        serial += 1
        r = _flight(rng, 2, serial)
        r.update(ORIGIN_AIRPORT="11618", DESTINATION_AIRPORT="13930")
        rows.append(r)
    n_dirty = 0
    if dirty:
        jan_ok = next(r for r in rows if r["MONTH"] == "1" and r["CANCELLED"] == "0" and r["DIVERTED"] == "0")
        extra = _dirty_rows(jan_ok)
        dup = dict(next(r for r in rows if r["MONTH"] == "1"))  # duplikat kunci persis
        rows.extend(extra + [dup])
        n_dirty = len(extra) + 1
    pd.DataFrame(rows, columns=COLUMNS).to_csv(source_dir / "flights.csv", index=False)
    pd.DataFrame(AIRLINES, columns=["IATA_CODE", "AIRLINE"]).to_csv(source_dir / "airlines.csv", index=False)
    pd.DataFrame(
        AIRPORTS, columns=["IATA_CODE", "AIRPORT", "CITY", "STATE", "COUNTRY", "LATITUDE", "LONGITUDE"]
    ).to_csv(source_dir / "airports.csv", index=False)
    return {"flights": len(rows), "dirty": n_dirty, "numeric_id_flights": 3}
