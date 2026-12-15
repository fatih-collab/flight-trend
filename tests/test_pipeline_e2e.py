import json

import pandas as pd
import pytest

from flight_pipeline import analysis, pipeline, transform, warehouse
from flight_pipeline.quality import QualityCheckFailed, enforce, run_checks
from flight_pipeline.validation import QuarantineThresholdExceeded

TABLES = ("fact_flights", "dim_airline", "dim_airport", "dim_date", "dim_cancellation_reason")


def _counts(settings):
    con = warehouse.connect(settings.warehouse_path)
    try:
        return {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in TABLES}
    finally:
        con.close()


def _env(monkeypatch, settings):
    for k, v in {"FLIGHT_DATA_DIR": settings.data_dir, "FLIGHT_SOURCE_DIR": settings.source_dir,
                 "FLIGHT_RESULTS_DIR": settings.results_dir, "FLIGHT_QUARANTINE_MAX_RATIO": "0.2",
                 "FLIGHT_MIN_AIRPORT_FLIGHTS": "1"}.items():
        monkeypatch.setenv(k, str(v))


def test_full_run_processes_all_batches(settings, fixture_info):
    done = pipeline.run_pipeline(settings)
    assert done == ["2015-01", "2015-02", "2015-03"]
    con = warehouse.connect(settings.warehouse_path)
    assert warehouse.get_watermark(con) == "2015-03"
    n = con.execute("SELECT count(*) FROM fact_flights").fetchone()[0]
    con.close()
    assert n == fixture_info["flights"] - fixture_info["dirty"]  # baris kotor tidak dimuat
    assert pipeline.plan_batch(settings) is None  # tidak ada batch baru


def test_rerun_same_batch_is_idempotent(settings, fixture_info):
    pipeline.run_pipeline(settings)
    before = _counts(settings)
    pipeline.run_batch(settings, "2015-02")  # ulang batch tengah
    pipeline.run_batch(settings, "2015-02")
    assert _counts(settings) == before


def test_quarantine_is_recorded_not_loaded(settings, fixture_info):
    pipeline.run_pipeline(settings)
    q = pd.read_parquet(settings.quarantine_dir / "quarantine" / "batch_id=2015-01.parquet")
    assert len(q) == fixture_info["dirty"] and q["reason"].str.len().min() > 0
    con = warehouse.connect(settings.warehouse_path)
    assert con.execute("SELECT count(*) FROM fact_flights WHERE distance <= 0").fetchone()[0] == 0
    assert con.execute("SELECT count(*) FROM fact_flights WHERE airline_code = 'ZZ'").fetchone()[0] == 0
    con.close()


def test_bad_data_failure_blocks_watermark_and_alerts_then_recovers(settings, clean_info):
    pipeline.run_batch(settings, "2015-01")
    with pytest.raises(QuarantineThresholdExceeded):
        pipeline.run_batch(settings, "2015-02", inject="bad_data")

    con = warehouse.connect(settings.warehouse_path)
    assert warehouse.get_watermark(con) == "2015-01"  # watermark tidak maju
    row = con.execute("SELECT status, error FROM etl_batch_log WHERE batch_id='2015-02'").fetchone()
    assert row[0] == "failed" and "QuarantineThresholdExceeded" in row[1]
    assert con.execute("SELECT count(*) FROM fact_flights WHERE batch_id='2015-02'").fetchone()[0] == 0
    con.close()

    alert = json.loads((settings.logs_dir / "alerts.jsonl").read_text().splitlines()[-1])
    assert alert["error_type"] == "QuarantineThresholdExceeded" and "2015-02" in alert["context"]

    pipeline.run_batch(settings, "2015-02")  # pemulihan: jalankan ulang tanpa injeksi
    con = warehouse.connect(settings.warehouse_path)
    assert warehouse.get_watermark(con) == "2015-02"
    con.close()


def test_load_failure_rolls_back_previous_data_intact(settings, clean_info):
    pipeline.run_batch(settings, "2015-01")
    before = _counts(settings)
    with pytest.raises(warehouse.SimulatedLoadFailure):
        pipeline.run_batch(settings, "2015-01", inject="load_failure")  # gagal setelah DELETE
    assert _counts(settings) == before  # rollback: data lama tidak hilang
    con = warehouse.connect(settings.warehouse_path)
    assert con.execute("SELECT status FROM etl_batch_log WHERE batch_id='2015-01'").fetchone()[0] == "failed"
    con.close()
    pipeline.run_batch(settings, "2015-01")
    assert _counts(settings) == before


def test_quality_checks_catch_orphan_and_duplicate(settings, clean_info):
    pipeline.run_batch(settings, "2015-01")
    con = warehouse.connect(settings.warehouse_path)
    con.execute("DELETE FROM dim_airline WHERE airline_code = 'AA'")
    con.execute("INSERT INTO fact_flights SELECT * FROM fact_flights LIMIT 1")  # duplikat grain
    results = run_checks(con, "2015-01", expected_flights=1, expected_distance=0.0, expected_cancelled=0)
    failed = {r.name for r in results if not r.passed}
    assert "FK fact_flights.airline_code -> dim_airline" in failed
    assert "fact_flights: flight_id unik" in failed
    assert "rekonsiliasi jumlah penerbangan batch" in failed
    with pytest.raises(QualityCheckFailed):
        enforce(results, "2015-01", settings.reports_dir)
    con.close()
    assert (settings.reports_dir / "quality_2015-01.json").exists()


def test_quality_catches_inconsistent_status_and_cause_sum(settings, clean_info):
    pipeline.run_batch(settings, "2015-01")
    con = warehouse.connect(settings.warehouse_path)
    con.execute("UPDATE fact_flights SET arrival_delay = 5 WHERE flight_status = 'cancelled'")
    con.execute("UPDATE fact_flights SET arrival_delay = arrival_delay + 100 WHERE delay_airline IS NOT NULL")
    failed = {r.name for r in run_checks(con, "2015-01", 40, 0.0, 0) if not r.passed}
    assert any(n.startswith("status konsisten") for n in failed)
    assert "total penyebab keterlambatan = arrival_delay" in failed
    con.close()


def test_star_schema_shape_and_metrics(settings, clean_info):
    pipeline.run_pipeline(settings)
    con = warehouse.connect(settings.warehouse_path)
    n, uniq = con.execute("SELECT count(*), count(DISTINCT flight_id) FROM fact_flights").fetchone()
    assert n == uniq == clean_info["flights"]
    # is_delayed hanya untuk penerbangan selesai dan konsisten dengan arrival_delay >= 15
    assert con.execute("""SELECT count(*) FROM fact_flights WHERE is_delayed IS NOT NULL
                          AND flight_status <> 'completed'""").fetchone()[0] == 0
    assert con.execute("""SELECT count(*) FROM fact_flights
                          WHERE (is_delayed = 1) <> (arrival_delay >= 15)""").fetchone()[0] == 0
    # jumlah penyebab = arrival_delay
    assert con.execute("""SELECT count(*) FROM fact_flights WHERE delay_airline IS NOT NULL AND abs(
        delay_air_system + delay_security + delay_airline + delay_late_aircraft + delay_weather
        - arrival_delay) > 0.5""").fetchone()[0] == 0
    assert con.execute("SELECT count(*) FROM dim_cancellation_reason").fetchone()[0] == 4
    # jam 2400 / jam keberangkatan di rentang 0..23
    assert con.execute("SELECT max(scheduled_departure_hour) FROM fact_flights").fetchone()[0] <= 23
    # bandara tanpa koordinat (ECP) tetap tersimpan sebagai dimensi dengan detail
    ecp = con.execute("SELECT has_details, latitude FROM dim_airport WHERE airport_code='ECP'").fetchone()
    assert ecp[0] is True and ecp[1] is None
    con.close()


def test_numeric_airport_ids_become_placeholders_without_lookup(settings, clean_info):
    pipeline.run_pipeline(settings)
    con = warehouse.connect(settings.warehouse_path)
    placeholders = con.execute(
        "SELECT airport_code, has_details FROM dim_airport WHERE NOT has_details ORDER BY 1"
    ).fetchall()
    assert placeholders == [("ID:11618", False), ("ID:13930", False)]
    n = con.execute("SELECT count(*) FROM fact_flights WHERE origin_airport = 'ID:11618'").fetchone()[0]
    assert n == clean_info["numeric_id_flights"]
    con.close()


def test_numeric_airport_ids_resolved_with_lookup_file(settings, clean_info):
    settings.airport_lookup_path.parent.mkdir(parents=True, exist_ok=True)
    settings.airport_lookup_path.write_text("airport_id,iata_code\n11618,jfk\n13930,ORD\n", encoding="utf-8")
    pipeline.run_pipeline(settings)
    con = warehouse.connect(settings.warehouse_path)
    assert con.execute("SELECT count(*) FROM dim_airport WHERE NOT has_details").fetchone()[0] == 0
    n = con.execute("SELECT count(*) FROM fact_flights WHERE origin_airport = 'JFK' AND destination_airport = 'ORD'")
    assert n.fetchone()[0] >= clean_info["numeric_id_flights"]
    con.close()


def test_lookup_file_with_wrong_columns_is_rejected(tmp_path):
    bad = tmp_path / "lookup.csv"
    bad.write_text("id,code\n1,AAA\n", encoding="utf-8")
    with pytest.raises(ValueError, match="airport_id"):
        transform.load_airport_lookup(bad)
    assert transform.load_airport_lookup(tmp_path / "tidak_ada.csv") == {}


def test_analysis_outputs_files_and_expected_direction(settings, clean_info):
    pipeline.run_pipeline(settings)
    con = warehouse.connect(settings.warehouse_path)
    summary = analysis.run_analysis(con, settings.results_dir, min_airport_flights=1)
    con.close()
    for f in ("airline_performance.csv", "monthly_trend.csv", "delay_by_hour.csv", "delay_causes.csv",
              "cancellation_reasons.csv", "airport_delay.csv", "airline_delay_rate.png", "monthly_trend.png",
              "delay_by_hour.png", "delay_causes.png", "airport_delay_rate.png", "summary.md"):
        assert (settings.results_dir / f).exists(), f
    assert summary["flights_total"] == clean_info["flights"]
    assert summary["pearson_hour_vs_arrival_delay"] > 0  # fixture dirancang: makin malam, makin telat
    assert 0 < summary["cancel_rate"] < 0.2
    perf = pd.read_csv(settings.results_dir / "airline_performance.csv")
    assert perf["flights"].sum() == clean_info["flights"] and len(perf) == 4
    causes = pd.read_csv(settings.results_dir / "delay_causes.csv")
    assert abs(causes["share"].sum() - 1) < 0.01


def test_analysis_on_empty_warehouse_fails_clearly(settings):
    con = warehouse.connect(settings.warehouse_path)
    with pytest.raises(RuntimeError, match="Tidak ada penerbangan"):
        analysis.run_analysis(con, settings.results_dir)
    con.close()


def test_cli_status_and_failure_exit_code(settings, clean_info, monkeypatch, capsys):
    from flight_pipeline import cli

    _env(monkeypatch, settings)
    assert cli.main(["run", "--max-batches", "1"]) == 0
    assert cli.main(["run", "--max-batches", "1", "--inject", "bad_data"]) == 1
    assert cli.main(["status"]) == 0
    assert "2015-01" in capsys.readouterr().out


def test_cli_quarantine_sql_plan_and_analyze(settings, fixture_info, monkeypatch, capsys):
    from flight_pipeline import cli

    _env(monkeypatch, settings)
    assert cli.main(["plan"]) == 0
    assert capsys.readouterr().out.strip().endswith("2015-01")
    assert cli.main(["run", "--max-batches", "1"]) == 0
    capsys.readouterr()
    assert cli.main(["quarantine"]) == 0
    out = capsys.readouterr().out
    assert "Total baris dikarantina: 7" in out and "flights" in out
    assert cli.main(["sql", "SELECT count(*) AS n FROM fact_flights"]) == 0
    assert "n" in capsys.readouterr().out
    assert cli.main(["analyze"]) == 0
    assert (settings.results_dir / "summary.md").exists()


# ---------- Uji pada sampel asli (3.000 penerbangan acak dari flights.csv Kaggle) ----------

def test_real_sample_runs_all_twelve_batches_and_matches_independent_counts(settings, real_sample):
    done = pipeline.run_pipeline(settings)
    assert done == [f"2015-{m:02d}" for m in range(1, 13)]

    src = pd.read_csv(real_sample / "flights.csv", low_memory=False)
    completed = (src["CANCELLED"] == 0) & (src["DIVERTED"] == 0)
    con = warehouse.connect(settings.warehouse_path)
    q = lambda sql: con.execute(sql).fetchone()[0]  # noqa: E731
    assert warehouse.get_watermark(con) == "2015-12"
    assert q("SELECT count(*) FROM fact_flights") == len(src) == 3000  # tidak ada baris asli yang ditolak
    assert q("SELECT count(*) FROM fact_flights WHERE flight_status = 'cancelled'") == int(src["CANCELLED"].sum())
    assert q("SELECT count(*) FROM fact_flights WHERE flight_status = 'diverted'") == int(src["DIVERTED"].sum())
    assert q("SELECT sum(is_delayed) FROM fact_flights") == int(((src["ARRIVAL_DELAY"] >= 15) & completed).sum())
    assert q("SELECT sum(distance) FROM fact_flights") == int(src["DISTANCE"].sum())
    # seluruh Oktober memakai ID bandara numerik di sumber asli
    n_oct = int((src["MONTH"] == 10).sum())
    assert q("SELECT count(*) FROM fact_flights WHERE origin_airport LIKE 'ID:%'") == n_oct
    assert q("SELECT count(*) FROM fact_flights WHERE origin_airport NOT LIKE 'ID:%' AND batch_id = '2015-10'") == 0
    con.close()


def test_real_sample_analysis_has_sane_numbers(settings, real_sample):
    pipeline.run_pipeline(settings)
    con = warehouse.connect(settings.warehouse_path)
    s = analysis.run_analysis(con, settings.results_dir, min_airport_flights=5)
    con.close()
    assert s["flights_total"] == 3000 and 0.01 < s["cancel_rate"] < 0.05
    assert 0.10 < s["delay_rate_arrival_15min"] < 0.30
    assert s["origin_flights_without_airport_detail"] == 225
