"""Spark session factory and pipeline-run bookkeeping."""
from __future__ import annotations

import json
import os
import re
import time
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession

from cityflow import config, fs


def launched_by_spark_submit() -> bool:
    """True under spark-submit (YARN, Dataproc): the launcher has already started the
    JVM and passes its gateway port to Python. Then --master and memory settings
    come from spark-submit and must not be overridden here."""
    return "PYSPARK_GATEWAY_PORT" in os.environ


def get_spark(app_name: str, extra_conf: dict | None = None) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.files.maxPartitionBytes", str(128 * 1024 * 1024))
        .config("spark.sql.shuffle.partitions", config.SPARK_SHUFFLE_PARTITIONS)
    )
    for k, v in config.SPARK_TZ_CONF.items():
        builder = builder.config(k, v)
    # A cluster submit decides master and memory; a plain `python -m` run uses ours.
    if not launched_by_spark_submit():
        builder = builder.master(config.SPARK_MASTER).config(
            "spark.driver.memory", config.SPARK_DRIVER_MEMORY)
    for k, v in (extra_conf or {}).items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def run_record_name(metrics: dict) -> str:
    stamp = re.sub(r"[^0-9T]", "", metrics["started_at"])[:21]
    return f"{stamp}-{re.sub(r'[^A-Za-z0-9_.-]', '_', metrics['stage'])}.json"


def write_run(metrics: dict, spark=None) -> str:
    """Store one run record under <lake>/_meta/runs/ and return where it went."""
    line = json.dumps(metrics, default=str)
    name = run_record_name(metrics)
    if not config.META.is_local:
        if spark is None:  # e.g. a pandas-only step during a cluster run
            path = config.LAKE_DIR / "_meta" / "runs" / name
        else:
            uri = config.META / "runs" / name
            fs.write_text(spark, uri, line)
            return uri
    else:
        path = Path(config.META.local_path) / "runs" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(line)
    return str(path)


@contextmanager
def track_stage(stage: str, spark=None):
    """Record wall-clock time, status and row counts for each pipeline stage.

        with track_stage("silver.trips", spark) as m:
            ...
            m["rows_in"] = n_in; m["rows_out"] = n_out

    Records land in <lake>/_meta/runs/, the export step gathers them, and
    PostgreSQL (pipeline_runs) serves them to the dashboard.
    """
    metrics: dict = {"stage": stage, "started_at": datetime.now(timezone.utc).isoformat()}
    t0 = time.time()
    status = "success"
    try:
        yield metrics
    except Exception as exc:  # logged then re-raised
        status = "failed"
        metrics["error"] = repr(exc)[:500]
        raise
    finally:
        metrics["seconds"] = round(time.time() - t0, 2)
        metrics["status"] = status
        write_run(metrics, spark)
        print(f"[cityflow] {stage}: {metrics}", flush=True)
