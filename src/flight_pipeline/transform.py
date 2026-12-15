"""Cleaning dan transformasi data valid menjadi dimensi dan fakta (star schema)."""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

from .contracts import CANCELLATION_REASONS

NUMERIC_ID = r"\d{4,6}"


def _num(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s, errors="coerce")


def load_airport_lookup(path: Path | str | None) -> dict[str, str]:
    """Baca pemetaan opsional ID bandara numerik DOT -> kode IATA (CSV dengan kolom airport_id, iata_code).

    Berkas ini tidak wajib. Tanpa berkas, kode numerik tetap dimuat sebagai 'ID:<kode>' dan ditandai belum terpetakan.
    """
    if path is None or not Path(path).exists():
        return {}
    df = pd.read_csv(path, dtype=str)
    df.columns = [c.strip().lower() for c in df.columns]
    if not {"airport_id", "iata_code"} <= set(df.columns):
        raise ValueError(f"{path} harus punya kolom airport_id dan iata_code (ditemukan: {list(df.columns)})")
    df = df.dropna(subset=["airport_id", "iata_code"])
    df["airport_id"] = df["airport_id"].str.strip()
    df["iata_code"] = df["iata_code"].str.strip().str.upper()
    return dict(zip(df["airport_id"], df["iata_code"], strict=True))


def resolve_airport_codes(codes: pd.Series, lookup: dict[str, str]) -> pd.Series:
    """Kode IATA dibiarkan; kode numerik dipetakan lewat lookup, selain itu menjadi 'ID:<kode>'."""
    numeric = codes.str.fullmatch(NUMERIC_ID)
    placeholder = ("ID:" + codes).astype("object")
    if lookup:
        mapped = codes.map(lookup).astype("object")
        resolved = mapped.where(mapped.notna(), placeholder)
    else:
        resolved = placeholder
    return codes.astype("object").where(~numeric, resolved)


def build_dim_airline(v: dict[str, pd.DataFrame]) -> pd.DataFrame:
    a = v["airlines"]
    return pd.DataFrame({"airline_code": a["IATA_CODE"], "airline_name": a["AIRLINE"].str.strip()})


def build_dim_airport(v: dict[str, pd.DataFrame], used_codes: pd.Series) -> pd.DataFrame:
    a = v["airports"]
    known = pd.DataFrame(
        {
            "airport_code": a["IATA_CODE"],
            "airport_name": a["AIRPORT"].str.strip(),
            "city": a["CITY"].str.strip(),
            "state": a["STATE"].str.upper(),
            "country": a["COUNTRY"].str.strip(),
            "latitude": _num(a["LATITUDE"]),
            "longitude": _num(a["LONGITUDE"]),
            "has_details": True,
        }
    )
    unknown_codes = sorted(set(used_codes.dropna()) - set(known["airport_code"]))
    unknown = pd.DataFrame(
        {
            "airport_code": unknown_codes,
            "airport_name": None, "city": None, "state": None, "country": None,
            "latitude": np.nan, "longitude": np.nan,
            "has_details": False,
        }
    )
    return pd.concat([known, unknown], ignore_index=True) if len(unknown) else known


def build_dim_cancellation_reason() -> pd.DataFrame:
    return pd.DataFrame(
        {"reason_code": list(CANCELLATION_REASONS), "reason_name": list(CANCELLATION_REASONS.values())}
    )


def build_dim_date(keys: pd.Series) -> pd.DataFrame:
    keys = keys.dropna().astype(int)
    cols = ["date_key", "full_date", "year", "quarter", "month", "month_name", "day", "day_of_week", "is_weekend"]
    if keys.empty:
        return pd.DataFrame(columns=cols)
    start = pd.to_datetime(str(keys.min()), format="%Y%m%d")
    end = pd.to_datetime(str(keys.max()), format="%Y%m%d")
    d = pd.DataFrame({"full_date": pd.date_range(start, end, freq="D")})
    d["date_key"] = (d["full_date"].dt.year * 10000 + d["full_date"].dt.month * 100 + d["full_date"].dt.day)
    d["year"] = d["full_date"].dt.year
    d["quarter"] = d["full_date"].dt.quarter
    d["month"] = d["full_date"].dt.month
    d["month_name"] = d["full_date"].dt.month_name()
    d["day"] = d["full_date"].dt.day
    d["day_of_week"] = d["full_date"].dt.day_of_week + 1  # 1=Senin ... 7=Minggu
    d["is_weekend"] = d["day_of_week"] >= 6
    return d[cols]


def build_fact_flights(
    v: dict[str, pd.DataFrame], batch_id: str, lookup: dict[str, str] | None = None
) -> pd.DataFrame:
    f = v["flights"].reset_index(drop=True)
    year, month, day = _num(f["YEAR"]).astype(int), _num(f["MONTH"]).astype(int), _num(f["DAY"]).astype(int)
    date_key = year * 10000 + month * 100 + day
    sched_dep = _num(f["SCHEDULED_DEPARTURE"]).astype(int)

    flight_id = (
        date_key.astype(str) + "-" + f["AIRLINE"] + f["FLIGHT_NUMBER"].astype(str)
        + "-" + f["ORIGIN_AIRPORT"] + "-" + f["DESTINATION_AIRPORT"]
        + "-" + sched_dep.astype(str).str.zfill(4) + "-" + f["TAIL_NUMBER"].fillna("")
    )
    minutes = (sched_dep // 100) * 60 + sched_dep % 100  # 2400 -> 1440 menit = 00:00 hari berikutnya
    sched_ts = pd.to_datetime(pd.DataFrame({"year": year, "month": month, "day": day})) + pd.to_timedelta(
        minutes, unit="m"
    )

    cancelled = _num(f["CANCELLED"]).astype(int)
    diverted = _num(f["DIVERTED"]).astype(int)
    status = np.where(cancelled == 1, "cancelled", np.where(diverted == 1, "diverted", "completed"))
    dep_delay, arr_delay = _num(f["DEPARTURE_DELAY"]), _num(f["ARRIVAL_DELAY"])
    lk = lookup or {}

    out = pd.DataFrame(
        {
            "flight_id": flight_id,
            "date_key": date_key,
            "airline_code": f["AIRLINE"],
            "origin_airport": resolve_airport_codes(f["ORIGIN_AIRPORT"], lk),
            "destination_airport": resolve_airport_codes(f["DESTINATION_AIRPORT"], lk),
            "flight_number": _num(f["FLIGHT_NUMBER"]).astype(int),
            "tail_number": f["TAIL_NUMBER"],
            "scheduled_departure_ts": sched_ts,
            "scheduled_departure_hour": (sched_dep // 100) % 24,
            "flight_status": status,
            "cancellation_reason": f["CANCELLATION_REASON"],
            "distance": _num(f["DISTANCE"]).astype(int),
            "scheduled_time": _num(f["SCHEDULED_TIME"]),
            "elapsed_time": _num(f["ELAPSED_TIME"]),
            "air_time": _num(f["AIR_TIME"]),
            "taxi_out": _num(f["TAXI_OUT"]),
            "taxi_in": _num(f["TAXI_IN"]),
            "departure_delay": dep_delay,
            "arrival_delay": arr_delay,
            "is_dep_delayed": (dep_delay >= 15).astype("Int64").where(dep_delay.notna()),
            "is_delayed": (arr_delay >= 15).astype("Int64").where(arr_delay.notna() & (status == "completed")),
            "delay_air_system": _num(f["AIR_SYSTEM_DELAY"]),
            "delay_security": _num(f["SECURITY_DELAY"]),
            "delay_airline": _num(f["AIRLINE_DELAY"]),
            "delay_late_aircraft": _num(f["LATE_AIRCRAFT_DELAY"]),
            "delay_weather": _num(f["WEATHER_DELAY"]),
            "batch_id": batch_id,
        }
    )
    return out


def transform(
    valid: dict[str, pd.DataFrame], batch_id: str, lookup: dict[str, str] | None = None
) -> dict[str, pd.DataFrame]:
    fact = build_fact_flights(valid, batch_id, lookup)
    used_airports = pd.concat([fact["origin_airport"], fact["destination_airport"]])
    return {
        "dim_airline": build_dim_airline(valid),
        "dim_airport": build_dim_airport(valid, used_airports),
        "dim_cancellation_reason": build_dim_cancellation_reason(),
        "dim_date": build_dim_date(fact["date_key"]),
        "fact_flights": fact,
    }
