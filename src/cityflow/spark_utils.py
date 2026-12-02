"""Spark session factory and pipeline-run bookkeeping."""
from __future__ import annotations

import json
import time
from contextlib import contextmanager
from datetime import datetime, timezone

from pyspark.sql import SparkSession

from cityflow import config


def get_spark(app_name: str, extra_conf: dict | None = None) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(config.SPARK_MASTER)
        .config("spark.driver.memory", config.SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", config.SPARK_SHUFFLE_PARTITIONS)
        .config("spark.sql.session.timeZone", "America/New_York")
        .config("spark.sql.parquet.datetimeRebaseModeInRead", "CORRECTED")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.files.maxPartitionBytes", str(128 * 1024 * 1024))
    )
    for k, v in (extra_conf or {}).items():
        builder = builder.config(k, v)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


RUN_LOG = config.LAKE_DIR / "_pipeline_runs.jsonl"


@contextmanager
def track_stage(stage: str):
    """Record wall-clock time and row counts for each pipeline stage.

    Usage:
        with track_stage("silver.trips") as m:
            ...
            m["rows_in"] = n_in; m["rows_out"] = n_out
    The record is appended to lake/_pipeline_runs.jsonl and later loaded
    into PostgreSQL (pipeline_runs table) for the dashboard.
    """
    metrics: dict = {"stage": stage, "started_at": datetime.now(timezone.utc).isoformat()}
    t0 = time.time()
    status = "success"
    try:
        yield metrics
    except Exception as exc:  # pragma: no cover - logged then re-raised
        status = "failed"
        metrics["error"] = repr(exc)[:500]
        raise
    finally:
        metrics["seconds"] = round(time.time() - t0, 2)
        metrics["status"] = status
        RUN_LOG.parent.mkdir(parents=True, exist_ok=True)
        with open(RUN_LOG, "a") as fh:
            fh.write(json.dumps(metrics, default=str) + "\n")
        print(f"[cityflow] {stage}: {metrics}")
