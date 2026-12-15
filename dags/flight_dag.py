"""DAG Airflow: pipeline inkremental penerbangan 2015 (satu batch bulanan per eksekusi).

Alur: plan_batch -> ingest -> validate -> transform -> load -> quality_checks -> finalize -> analyze

* Idempoten: setiap tahap bekerja per batch_id dan menimpa keluaran sebelumnya.
* Watermark hanya maju di tahap `finalize` setelah data quality test lolos.
* Kegagalan di tahap mana pun memicu `on_failure_callback` (log + alerts.jsonl + webhook opsional).
* Manual: `airflow dags trigger flight_incremental_pipeline`. Terjadwal: @daily (1 batch per hari).
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator

from flight_pipeline import analysis, pipeline, warehouse
from flight_pipeline.config import load_settings

BATCH = "{{ ti.xcom_pull(task_ids='plan_batch', key='batch_id') }}"


def _failure_callback(context):
    """Catat batch gagal ke etl_batch_log dan kirim alert."""
    settings = load_settings()
    ti = context["ti"]
    batch_id = ti.xcom_pull(task_ids="plan_batch", key="batch_id") or "unknown"
    error = context.get("exception") or RuntimeError("task gagal tanpa detail exception")
    pipeline.record_failure(settings, batch_id, error, context=f"airflow task {ti.task_id}")


def _plan(ti):
    batch = pipeline.plan_batch(load_settings())
    if batch is None:
        return False  # tidak ada batch baru: tahap lain dilewati (skipped)
    ti.xcom_push(key="batch_id", value=batch)
    return True


def _ingest(batch_id):
    pipeline.stage_ingest(load_settings(), batch_id)


def _validate(batch_id):
    pipeline.stage_validate(load_settings(), batch_id)


def _transform(batch_id):
    pipeline.stage_transform(load_settings(), batch_id)


def _load(batch_id):
    pipeline.stage_load(load_settings(), batch_id)


def _quality(batch_id):
    pipeline.stage_quality(load_settings(), batch_id)


def _finalize(batch_id):
    pipeline.stage_finalize(load_settings(), batch_id)


def _analyze():
    settings = load_settings()
    con = warehouse.connect(settings.warehouse_path)
    try:
        analysis.run_analysis(con, settings.results_dir, settings.min_airport_flights)
    finally:
        con.close()


default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": _failure_callback,
}

with DAG(
    dag_id="flight_incremental_pipeline",
    description="Ingestion inkremental penerbangan 2015 -> validasi kontrak -> star schema DuckDB -> analisis",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,  # DuckDB hanya mengizinkan satu penulis
    default_args=default_args,
    tags=["flights", "data-processing-workflow"],
) as dag:
    plan_batch = ShortCircuitOperator(task_id="plan_batch", python_callable=_plan)
    ingest = PythonOperator(task_id="ingest", python_callable=_ingest, op_args=[BATCH])
    validate = PythonOperator(task_id="validate", python_callable=_validate, op_args=[BATCH])
    transform = PythonOperator(task_id="transform", python_callable=_transform, op_args=[BATCH])
    load = PythonOperator(task_id="load", python_callable=_load, op_args=[BATCH])
    quality_checks = PythonOperator(task_id="quality_checks", python_callable=_quality, op_args=[BATCH])
    finalize = PythonOperator(task_id="finalize", python_callable=_finalize, op_args=[BATCH])
    analyze = PythonOperator(task_id="analyze", python_callable=_analyze)

    plan_batch >> ingest >> validate >> transform >> load >> quality_checks >> finalize >> analyze
