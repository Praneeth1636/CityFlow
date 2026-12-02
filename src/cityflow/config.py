"""Central configuration for CityFlow.

All paths are driven by environment variables so the same code runs on a
laptop (local[*] Spark, local folders) and inside Docker / a cluster
(spark://spark-master:7077, shared volume or object storage).
"""
from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(os.environ.get("CITYFLOW_HOME", Path(__file__).resolve().parents[2]))

RAW_DIR = Path(os.environ.get("CITYFLOW_RAW", ROOT / "data" / "raw"))
LAKE_DIR = Path(os.environ.get("CITYFLOW_LAKE", ROOT / "lake"))
BRONZE = LAKE_DIR / "bronze"
SILVER = LAKE_DIR / "silver"
GOLD = LAKE_DIR / "gold"
REPORTS = ROOT / "reports"
FIGURES = REPORTS / "figures"

SPARK_MASTER = os.environ.get("SPARK_MASTER", "local[*]")
SPARK_DRIVER_MEMORY = os.environ.get("SPARK_DRIVER_MEMORY", "4g")
SPARK_SHUFFLE_PARTITIONS = int(os.environ.get("SPARK_SHUFFLE_PARTITIONS", "16"))

PG_DSN = os.environ.get(
    "CITYFLOW_PG_DSN", "postgresql://cityflow:cityflow@localhost:5432/cityflow"
)

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC_TRIPS = os.environ.get("KAFKA_TOPIC_TRIPS", "cityflow.trips")

# Study windows. Congestion pricing (the Central Business District Tolling
# Program) started on 5 January 2025. We compare the same calendar months
# one year apart so seasonality cancels out.
PRE_START, PRE_END = "2024-01-01", "2024-07-01"
POST_START, POST_END = "2025-01-01", "2025-07-01"
CRZ_START_DATE = "2025-01-05"

# Forecasting split (time based, never random).
TRAIN_END = "2025-05-01"   # train on everything before May 2025
VALID_END = "2025-06-01"   # May 2025 = validation, June 2025 = test
TEST_END = "2025-07-01"

# Data-quality thresholds used in the Silver layer.
MAX_TRIP_MINUTES = 180
MIN_TRIP_MINUTES = 1
MAX_TRIP_MILES = 100
MAX_SPEED_MPH = 80
MAX_FARE = 1000


def ensure_dirs() -> None:
    for d in (RAW_DIR, BRONZE, SILVER, GOLD, FIGURES):
        d.mkdir(parents=True, exist_ok=True)


def to_local(ts):
    """Spark writes Parquet timestamps as UTC instants; pandas reads them back as
    naive UTC. Convert such a Series to naive NYC local time (CSV exports from
    Spark are already local and must NOT go through this)."""
    import pandas as pd
    ts = pd.to_datetime(ts)
    if ts.dt.tz is None:
        ts = ts.dt.tz_localize("UTC")
    return ts.dt.tz_convert("America/New_York").dt.tz_localize(None)
