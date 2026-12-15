import pandas as pd
import pytest

from flight_pipeline import ingestion, validation
from flight_pipeline.contracts import MODELS, SchemaDriftError, check_schema, normalize_columns
from flight_pipeline.source import LocalCsvSource
from flight_pipeline.validation import QuarantineThresholdExceeded

OK_FLIGHT = {
    "YEAR": "2015", "MONTH": "1", "DAY": "14", "DAY_OF_WEEK": "3", "AIRLINE": "UA", "FLIGHT_NUMBER": "356",
    "TAIL_NUMBER": "N494UA", "ORIGIN_AIRPORT": "ORD", "DESTINATION_AIRPORT": "SFO", "SCHEDULED_DEPARTURE": "1945",
    "DEPARTURE_TIME": "1948.0", "DEPARTURE_DELAY": "3.0", "TAXI_OUT": "21.0", "WHEELS_OFF": "2009.0",
    "SCHEDULED_TIME": "159.0", "ELAPSED_TIME": "136.0", "AIR_TIME": "108.0", "DISTANCE": "719",
    "WHEELS_ON": "2057.0", "TAXI_IN": "7.0", "SCHEDULED_ARRIVAL": "2124", "ARRIVAL_TIME": "2104.0",
    "ARRIVAL_DELAY": "-20.0", "DIVERTED": "0", "CANCELLED": "0", "CANCELLATION_REASON": None,
    "AIR_SYSTEM_DELAY": None, "SECURITY_DELAY": None, "AIRLINE_DELAY": None, "LATE_AIRCRAFT_DELAY": None,
    "WEATHER_DELAY": None,
}
CAUSES_OK = {"ARRIVAL_DELAY": "40.0", "AIR_SYSTEM_DELAY": "10.0", "SECURITY_DELAY": "0.0",
             "AIRLINE_DELAY": "20.0", "LATE_AIRCRAFT_DELAY": "10.0", "WEATHER_DELAY": "0.0"}
CANCELLED = {"CANCELLED": "1", "CANCELLATION_REASON": "B", "DEPARTURE_TIME": None, "DEPARTURE_DELAY": None,
             "ARRIVAL_TIME": None, "ARRIVAL_DELAY": None}


def _flight(**kw):
    return MODELS["flights"].model_validate({**OK_FLIGHT, **kw})


def test_valid_flight_passes():
    _flight()


def test_valid_cancelled_diverted_and_delayed_flights_pass():
    _flight(**CANCELLED)
    _flight(DIVERTED="1", ARRIVAL_DELAY=None)
    _flight(**CAUSES_OK)
    _flight(SCHEDULED_DEPARTURE="2400", ARRIVAL_TIME="2400.0")  # tengah malam ditulis 2400 oleh sumber


@pytest.mark.parametrize("override", [
    {"DISTANCE": "-5"},
    {"DISTANCE": "0"},
    {"MONTH": "13"},
    {"MONTH": "2", "DAY": "30"},                        # 30 Februari
    {"DAY_OF_WEEK": "5"},                               # 14 Jan 2015 hari Rabu (3)
    {"AIRLINE": "united"},
    {"ORIGIN_AIRPORT": "ZZ"},
    {"SCHEDULED_DEPARTURE": "2575"},                    # menit 75
    {"DEPARTURE_TIME": "2461.0"},
    {"DEPARTURE_TIME": "1948.5"},
    {"CANCELLED": "2"},
    {"CANCELLED": "1", "CANCELLATION_REASON": "B", "DIVERTED": "1"},
    {"CANCELLED": "1", "CANCELLATION_REASON": None},    # batal tanpa alasan
    {"CANCELLED": "1", "CANCELLATION_REASON": "B", "ARRIVAL_DELAY": "10.0"},
    {"CANCELLATION_REASON": "A"},                       # alasan pada penerbangan tidak batal
    {"CANCELLATION_REASON": "Z", "CANCELLED": "1"},
    {"ARRIVAL_DELAY": None},                            # penerbangan selesai tanpa arrival_delay
    {"DIVERTED": "1"},                                  # dialihkan tapi masih ada arrival_delay
    {**CAUSES_OK, "ARRIVAL_DELAY": "99.0"},             # total penyebab != arrival_delay
    {**CAUSES_OK, "WEATHER_DELAY": None},               # penyebab terisi sebagian
    {"AIR_TIME": "-1.0"},
    {"FLIGHT_NUMBER": ""},
])
def test_invalid_flights_rejected(override):
    with pytest.raises(Exception):  # noqa: B017
        _flight(**override)


def test_numeric_airport_ids_are_accepted_by_contract():
    f = _flight(ORIGIN_AIRPORT="11618", DESTINATION_AIRPORT="13930")
    assert f.ORIGIN_AIRPORT == "11618"


def test_extra_field_forbidden():
    with pytest.raises(Exception):  # noqa: B017
        _flight(COUPON="X")


def test_reference_row_contracts():
    MODELS["airlines"].model_validate({"IATA_CODE": "UA", "AIRLINE": "United Air Lines Inc."})
    MODELS["airports"].model_validate({"IATA_CODE": "ECP", "AIRPORT": "x", "CITY": "y", "STATE": "FL",
                                       "COUNTRY": "USA", "LATITUDE": None, "LONGITUDE": None})  # tanpa koordinat boleh
    with pytest.raises(Exception):  # noqa: B017
        MODELS["airports"].model_validate({"IATA_CODE": "ABE", "AIRPORT": "x", "CITY": "y", "STATE": "Pennsylvania",
                                           "COUNTRY": "USA", "LATITUDE": 100, "LONGITUDE": 0})


def test_schema_drift_detected():
    df = pd.DataFrame({"YEAR": ["2015"], "SURPRISE": ["x"]})
    with pytest.raises(SchemaDriftError, match="SURPRISE"):
        check_schema(df, "flights")


def test_column_names_are_normalised():
    df = pd.DataFrame(columns=["﻿YEAR", " MONTH "])
    assert list(normalize_columns(df).columns) == ["YEAR", "MONTH"]


def test_batch_ids_from_year_month():
    chunk = pd.DataFrame({"YEAR": ["2015", "2015", "abc", "2015", None], "MONTH": ["1", "12", "3", "13", "5"]})
    got = ingestion.batch_ids(chunk).tolist()
    assert got[:2] == ["2015-01", "2015-12"] and pd.isna(got[2]) and pd.isna(got[3]) and pd.isna(got[4])


def _raw(settings, batch):
    src = LocalCsvSource(settings.source_dir, settings.chunk_size)
    ingestion.ingest_batch(src, batch, settings)
    return ingestion.read_raw(settings, batch)


def test_list_batches_and_watermark_logic(settings, fixture_info):
    src = LocalCsvSource(settings.source_dir, settings.chunk_size)
    assert ingestion.list_batches(src) == ["2015-01", "2015-02", "2015-03"]
    assert ingestion.next_batch(src, None) == "2015-01"
    assert ingestion.next_batch(src, "2015-01") == "2015-02"
    assert ingestion.next_batch(src, "2015-03") is None
    assert ingestion.count_unbatchable_flights(src) == 0


def test_ingestion_is_idempotent_and_keeps_raw_untouched(settings, fixture_info):
    first = _raw(settings, "2015-01")
    second = _raw(settings, "2015-01")
    pd.testing.assert_frame_equal(first["flights"], second["flights"])
    assert set(first["flights"]["MONTH"]) == {"1"}
    assert len(first["airlines"]) == 4 and len(first["airports"]) == 8


def test_validation_quarantines_each_dirty_row_with_reason(settings, fixture_info):
    raw = _raw(settings, "2015-01")
    valid, quarantine = validation.validate_batch(raw, "2015-01")
    assert len(quarantine) == fixture_info["dirty"] == 7
    assert (quarantine["table_name"] == "flights").all() and (quarantine["reason"].str.len() > 0).all()
    reasons = " | ".join(quarantine["reason"])
    for needle in ("DISTANCE", "AIRLINE tidak ada", "ORIGIN_AIRPORT tidak ada", "total penyebab",
                   "penerbangan batal tidak boleh", "jam HHMM", "duplikat kunci"):
        assert needle in reasons, needle
    assert len(valid["flights"]) + len(quarantine) == len(raw["flights"])


def test_numeric_airport_ids_are_not_quarantined(settings, clean_info):
    raw = _raw(settings, "2015-02")
    valid, quarantine = validation.validate_batch(raw, "2015-02")
    assert len(quarantine) == 0
    assert (valid["flights"]["ORIGIN_AIRPORT"] == "11618").sum() == clean_info["numeric_id_flights"]


def test_quarantine_threshold_blocks_batch(settings, fixture_info):
    from dataclasses import replace

    strict = replace(settings, quarantine_max_ratio=0.05)
    raw = _raw(strict, "2015-01")
    with pytest.raises(QuarantineThresholdExceeded, match="flights"):
        validation.run_validation(raw, "2015-01", strict)


def test_schema_drift_stops_validation(settings, fixture_info):
    raw = _raw(settings, "2015-01")
    raw["flights"] = raw["flights"].drop(columns=["DISTANCE"])
    with pytest.raises(SchemaDriftError, match="DISTANCE"):
        validation.run_validation(raw, "2015-01", settings)
