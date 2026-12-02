"""Airflow DAG wiring. Imports nothing heavy, so it also runs in the
Airflow-only CI job (Airflow pins its own dependencies, without pandas)."""
import ast
import os
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DAG_FILE = ROOT / "airflow" / "dags" / "cityflow_batch.py"


def _dag_tasks():
    tree = ast.parse(DAG_FILE.read_text())
    ids = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "BashOperator":
            for kw in node.keywords:
                if kw.arg == "task_id":
                    ids.append(kw.value.value)
    return ids, DAG_FILE.read_text()


def test_dag_has_every_pipeline_step():
    ids, _ = _dag_tasks()
    assert {"download_tlc_month", "bronze", "silver", "geo_reference", "gold", "train_forecast",
            "anomaly_baseline", "export_gold", "congestion_did", "weather_effects",
            "publish_postgres"} <= set(ids)


def test_dag_order_runs_export_before_analysis_and_publish():
    _, src = _dag_tasks()
    chain = [line for line in src.splitlines() if ">>" in line][-1]
    order = [p.strip() for p in chain.split(">>")]
    assert order.index("gold") < order.index("models") < order.index("export") < order.index("analytics") \
        < order.index("publish")


def test_dag_commands_reference_real_modules():
    _, src = _dag_tasks()
    for mod in re.findall(r"python -m (cityflow[\w.]+)", src):
        path = ROOT / "src" / Path(*mod.split("."))
        assert path.with_suffix(".py").exists() or (path / "__main__.py").exists(), mod


@pytest.mark.skipif(os.environ.get("AIRFLOW_HOME") is None, reason="Airflow not installed here")
def test_dag_imports_in_airflow():
    from airflow.models import DagBag
    bag = DagBag(dag_folder=str(DAG_FILE.parent), include_examples=False)
    assert not bag.import_errors
    assert "cityflow_monthly_batch" in bag.dags
