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
    mods = re.findall(r"\{PY\} -m (cityflow[\w.]+)", src)
    assert len(mods) >= 11
    for mod in mods:
        path = ROOT / "src" / Path(*mod.split("."))
        assert path.with_suffix(".py").exists() or (path / "__main__.py").exists(), mod


def test_no_command_relies_on_a_bare_python():
    # The Spark base image has python3 only; "python -m" made every task fail.
    _, src = _dag_tasks()
    assert not re.search(r"[\"' ]python -m", src)
    compose = (ROOT / "docker-compose.yml").read_text()
    assert not re.search(r"(command:|>)\s*python -m", compose)


def test_compose_builds_the_shared_image_once():
    compose = (ROOT / "docker-compose.yml").read_text()
    assert compose.count("dockerfile: docker/Dockerfile") == 1


@pytest.mark.skipif(os.environ.get("AIRFLOW_HOME") is None, reason="Airflow not installed here")
def test_dag_imports_in_airflow():
    from airflow.models import DagBag
    bag = DagBag(dag_folder=str(DAG_FILE.parent), include_examples=False)
    assert not bag.import_errors
    assert "cityflow_monthly_batch" in bag.dags


def test_every_task_gets_the_month_it_processes():
    src = DAG_FILE.read_text()
    assert "CITYFLOW_LATEST_MONTH={MONTH}" in src


def test_bronze_and_silver_also_rebuild_the_prior_year_month():
    src = DAG_FILE.read_text()
    assert "relativedelta(years=1)" in src
    for stage in ("bronze", "silver"):
        assert f"cityflow.batch.{stage} --month {{MONTH}} --month {{PRIOR}}" in src
