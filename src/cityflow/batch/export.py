"""Export step: small Gold tables + run metadata -> CSV/JSON in EXPORT.

Gold lives in the lake as Parquet (local, hdfs:// or gs://). The analysis
notebooks, the dashboard and the PostgreSQL loader want small local files,
so this Spark job writes:

  <EXPORT>/<table>.csv             for every table in gold.EXPORT_TABLES
  <EXPORT>/forecast_test_h{h}.csv  forecast vs actual on the test month
  <EXPORT>/pipeline_quality.json   Silver data-quality counts
  <EXPORT>/_pipeline_runs.jsonl    every stage's run record
  <EXPORT>/results_forecast.json   forecast metrics (if trained)

Timestamps are written in New York local time (Spark's session time zone).
On a cluster, EXPORT is a gs:// folder and scripts/dataproc/pull.sh copies it
down to lake/gold/ on the laptop.
"""
from __future__ import annotations

import io
import json

import pandas as pd

from cityflow import config, fs
from cityflow.batch.gold import EXPORT_TABLES
from cityflow.spark_utils import get_spark, track_stage


def table_to_csv(spark, name: str, target: str) -> int:
    pdf = spark.read.parquet(config.GOLD / name).toPandas()
    fs.write_text(spark, target, pdf.to_csv(index=False))
    return len(pdf)


def gather_runs(spark) -> list[dict]:
    runs = []
    for uri in fs.glob(spark, config.META / "runs" / "*.json"):
        try:
            runs.append(json.loads(fs.read_text(spark, uri)))
        except ValueError:
            continue
    return sorted(runs, key=lambda r: r.get("started_at", ""))


def forecast_sample(spark) -> int:
    """One week of 1-hour forecasts for the busiest zone: small enough to commit,
    so `make figures` works on a fresh clone (the full test-month files are
    gitignored)."""
    f = pd.read_csv(io.StringIO(fs.read_text(spark, config.EXPORT / "forecast_test_h1.csv")),
                    parse_dates=["target_ts"])
    zid = f.groupby("zone_id").target.sum().idxmax()
    start = f.target_ts.min().normalize() + pd.Timedelta(days=(7 - f.target_ts.min().dayofweek) % 7)
    s = f[(f.zone_id == zid) & (f.target_ts >= start) & (f.target_ts < start + pd.Timedelta(days=7))]
    fs.write_text(spark, config.EXPORT / "forecast_sample_h1.csv", s.to_csv(index=False))
    return len(s)


def export_all(spark) -> dict:
    out: dict = {}
    with track_stage("export", spark) as m:
        for name in EXPORT_TABLES:
            if fs.exists(spark, config.GOLD / name):
                out[name] = table_to_csv(spark, name, config.EXPORT / f"{name}.csv")
        for h in config.FORECAST_HORIZONS:
            name = f"forecast_test_h{h}"
            if fs.exists(spark, config.GOLD / name):
                out[name] = table_to_csv(spark, name, config.EXPORT / f"{name}.csv")
                if h == 1:
                    out["forecast_sample_h1"] = forecast_sample(spark)
        for meta in ("pipeline_quality.json", "results_forecast.json"):
            src = config.META / meta
            if fs.exists(spark, src):
                fs.write_text(spark, config.EXPORT / meta, fs.read_text(spark, src))
                out[meta] = "copied"
        runs = gather_runs(spark)
        fs.write_text(spark, config.EXPORT / "_pipeline_runs.jsonl",
                      "".join(json.dumps(r, default=str) + "\n" for r in runs))
        out["runs"] = len(runs)
        m["exported"] = out
    return out


def main() -> None:
    spark = get_spark("cityflow-export")
    print(export_all(spark))
    spark.stop()


if __name__ == "__main__":
    main()
