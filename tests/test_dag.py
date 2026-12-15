"""Test DAG: struktur statis (selalu jalan) + DagBag Airflow (jalan bila airflow terpasang)."""
import ast
from pathlib import Path

import pytest

DAG_FILE = Path(__file__).resolve().parent.parent / "dags" / "flight_dag.py"
EXPECTED_ORDER = ["plan_batch", "ingest", "validate", "transform", "load", "quality_checks", "finalize", "analyze"]


def _tree():
    return ast.parse(DAG_FILE.read_text(encoding="utf-8"))


def test_dag_file_defines_expected_tasks():
    task_ids = [
        kw.value.value
        for node in ast.walk(_tree()) if isinstance(node, ast.Call)
        for kw in node.keywords if kw.arg == "task_id"
    ]
    assert task_ids == EXPECTED_ORDER


def test_dag_chain_is_linear_without_cycles():
    chain_names = []
    for node in ast.walk(_tree()):
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.BinOp) and isinstance(node.value.op, ast.RShift):
            names, cur = [], node.value
            while isinstance(cur, ast.BinOp):
                names.append(cur.right.id)
                cur = cur.left
            names.append(cur.id)
            chain_names = names[::-1]
    assert chain_names == EXPECTED_ORDER


def test_dag_settings_are_safe():
    src = DAG_FILE.read_text(encoding="utf-8")
    assert "catchup=False" in src and "max_active_runs=1" in src
    assert '"retries": 2' in src and "on_failure_callback" in src
    assert "KAGGLE_KEY" not in src and "password" not in src.lower()
    assert 'dag_id="flight_incremental_pipeline"' in src


def test_dagbag_loads_without_import_errors():
    pytest.importorskip("airflow")
    from airflow.models import DagBag

    bag = DagBag(dag_folder=str(DAG_FILE.parent), include_examples=False)
    assert not bag.import_errors, bag.import_errors
    dag = bag.get_dag("flight_incremental_pipeline")
    assert [t.task_id for t in dag.topological_sort()] == EXPECTED_ORDER
    assert dag.catchup is False and dag.default_args["retries"] == 2
