"""CityFlow batch pipeline, orchestrated by Apache Airflow.

TLC publishes a new month of trip records roughly two months after the month
ends. The DAG runs monthly: download -> Bronze -> Silver -> geo -> Gold ->
models -> export -> analytics -> publish to PostgreSQL. Each task is idempotent (partition overwrite), so a
failed month can be re-run safely, and retries handle flaky downloads.
"""
from __future__ import annotations

import shutil
import sys
from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup

from airflow import DAG

# The interpreter Airflow itself runs on: the Spark base image has `python3` but no
# `python`, which made every task fail with "python: command not found".
PY = sys.executable or shutil.which("python3") or "python3"
# Month to process: two months before the logical run date (TLC publication lag)
MONTH = "{{ macros.ds_format(macros.ds_add(ds, -60), '%Y-%m-%d', '%Y-%m') }}"
# The same month a year earlier: the download task fetches it too, and Bronze/Silver
# (re)build it, so every monthly run has a year-over-year comparison month.
PRIOR = ("{{ (macros.datetime.strptime(macros.ds_add(ds, -60), '%Y-%m-%d')"
         " - macros.dateutil.relativedelta.relativedelta(years=1)).strftime('%Y-%m') }}")
# CITYFLOW_LATEST_MONTH moves the analysis windows and the forecast split forward
# with each new month (see config.py), so the models and estimates use it.
ENV = f"cd /opt/cityflow && PYTHONPATH=/opt/cityflow/src CITYFLOW_LATEST_MONTH={MONTH}"

default_args = {
    "owner": "cityflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=10),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=3),
}

with DAG(
    dag_id="cityflow_monthly_batch",
    description="TLC + MTA + weather -> lakehouse -> analytics -> PostgreSQL",
    start_date=datetime(2025, 1, 1),
    schedule="0 6 15 * *",          # 15th of each month, 06:00
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["cityflow", "batch"],
) as dag:

    with TaskGroup("ingest") as ingest:
        download_trips = BashOperator(
            task_id="download_tlc_month",
            bash_command=f"{ENV} {PY} -m cityflow.ingest.download --month {MONTH} --trips",
        )
        download_reference = BashOperator(
            task_id="download_weather_subway",
            bash_command=f"{ENV} {PY} -m cityflow.ingest.download --month {MONTH} --reference",
        )

    bronze = BashOperator(task_id="bronze", bash_command=f"{ENV} {PY} -m cityflow.batch.bronze --month {MONTH} --month {PRIOR}")
    silver = BashOperator(task_id="silver", bash_command=f"{ENV} {PY} -m cityflow.batch.silver --month {MONTH} --month {PRIOR}")
    geo = BashOperator(task_id="geo_reference", bash_command=f"{ENV} {PY} -m cityflow.batch.geo")
    gold = BashOperator(task_id="gold", bash_command=f"{ENV} {PY} -m cityflow.batch.gold")

    with TaskGroup("models") as models:
        forecast = BashOperator(task_id="train_forecast",
                                bash_command=f"{ENV} {PY} -m cityflow.ml.forecast")
        baseline = BashOperator(task_id="anomaly_baseline",
                                bash_command=f"{ENV} {PY} -m cityflow.ml.anomaly_baseline")

    export = BashOperator(task_id="export_gold",
                          bash_command=f"{ENV} {PY} -m cityflow.batch.export")

    with TaskGroup("analytics") as analytics:
        did = BashOperator(task_id="congestion_did",
                           bash_command=f"{ENV} {PY} -m cityflow.analysis.congestion_did")
        weather = BashOperator(task_id="weather_effects",
                               bash_command=f"{ENV} {PY} -m cityflow.analysis.weather_effects")

    publish = BashOperator(task_id="publish_postgres",
                           bash_command=f"{ENV} {PY} -m cityflow.serving.load_postgres")

    ingest >> bronze >> silver >> geo >> gold >> models >> export >> analytics >> publish
