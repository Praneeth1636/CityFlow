"""Dataproc entry point: set CityFlow's locations, then run one pipeline module.

`gcloud dataproc jobs submit pyspark` cannot set environment variables on the
driver, so this wrapper takes them as flags, exports them, and only then
imports the CityFlow module (config reads the environment at import time):

    run.py --lake gs://BUCKET/lake --raw gs://BUCKET/raw --export gs://BUCKET/exports \\
           cityflow.batch.bronze [module args...]
"""
from __future__ import annotations

import argparse
import os
import runpy
import sys

ALLOWED = {
    "cityflow.batch.bronze", "cityflow.batch.silver", "cityflow.batch.gold",
    "cityflow.batch.export", "cityflow.ml.forecast", "cityflow.ml.anomaly_baseline",
}


def configure(argv: list[str]) -> tuple[str, list[str]]:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--lake", required=True)
    ap.add_argument("--raw", required=True)
    ap.add_argument("--export", required=True)
    ap.add_argument("module", choices=sorted(ALLOWED))
    args, rest = ap.parse_known_args(argv)
    os.environ["CITYFLOW_LAKE_URI"] = args.lake
    os.environ["CITYFLOW_RAW_URI"] = args.raw
    os.environ["CITYFLOW_EXPORT_URI"] = args.export
    os.environ.setdefault("SPARK_SHUFFLE_PARTITIONS", "200")  # cluster-sized shuffles
    return args.module, rest


def main(argv: list[str] | None = None) -> None:
    module, rest = configure(sys.argv[1:] if argv is None else argv)
    sys.argv = [module] + rest
    runpy.run_module(module, run_name="__main__")


if __name__ == "__main__":
    main()
