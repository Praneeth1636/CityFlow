"""Central configuration for CityFlow.

Every location is set by an environment variable, so the same code runs on a
laptop (local[*] Spark, local folders), in Docker (spark://spark-master:7077,
a shared volume) and on a cluster such as Google Cloud Dataproc (HDFS or GCS):

  CITYFLOW_RAW_URI     raw source files        data/raw  | gs://bucket/raw
  CITYFLOW_LAKE_URI    Bronze / Silver / Gold  lake      | gs://bucket/lake
  CITYFLOW_EXPORT_URI  small CSV/JSON exports  lake/gold | gs://bucket/exports

Spark jobs only ever see URIs (strings). The analysis, dashboard and serving
code read the small exports from EXPORT_DIR, a local folder (on a cluster run,
`scripts/dataproc/pull.sh` copies them down first).
"""
from __future__ import annotations

import os
import time
from pathlib import Path

# All of CityFlow works in New York local time. Pin it for this process (and the
# Spark JVM it starts) so results do not depend on the machine's clock setting:
# CI runners and the Dataproc cluster run on UTC.
TZ = "America/New_York"
os.environ["TZ"] = TZ
if hasattr(time, "tzset"):
    time.tzset()
SPARK_TZ_CONF = {
    "spark.sql.session.timeZone": TZ,
    "spark.driver.extraJavaOptions": f"-Duser.timezone={TZ}",
    "spark.executor.extraJavaOptions": f"-Duser.timezone={TZ}",
    "spark.executorEnv.TZ": TZ,
}

ROOT = Path(os.environ.get("CITYFLOW_HOME", Path(__file__).resolve().parents[2]))


class Uri(str):
    """A path or URI string that joins with `/` like pathlib, for any scheme."""

    def __truediv__(self, other: str) -> Uri:
        return Uri(self.rstrip("/") + "/" + str(other).lstrip("/"))

    @property
    def is_local(self) -> bool:
        return self.startswith("file:") or "://" not in self

    @property
    def local_path(self) -> Path:
        s = str(self)
        if s.startswith("file://"):
            s = s[len("file://"):]
        elif s.startswith("file:"):
            s = s[len("file:"):]
        return Path(s)


def _uri(env: str, default: Path) -> Uri:
    return Uri(os.environ.get(env, str(default)))


RAW = _uri("CITYFLOW_RAW_URI", ROOT / "data" / "raw")
LAKE = _uri("CITYFLOW_LAKE_URI", ROOT / "lake")
BRONZE = LAKE / "bronze"
SILVER = LAKE / "silver"
GOLD = LAKE / "gold"
META = LAKE / "_meta"            # run log, quality report, result JSON
MODELS = LAKE / "models"
REFERENCE = LAKE / "reference"   # station -> zone map built by batch.geo
EXPORT = _uri("CITYFLOW_EXPORT_URI", ROOT / "lake" / "gold")

# Local folders for code that is not Spark (analysis, dashboard, serving)
RAW_DIR = Path(os.environ.get("CITYFLOW_RAW_DIR", ROOT / "data" / "raw"))
LAKE_DIR = ROOT / "lake"
EXPORT_DIR = Path(os.environ.get("CITYFLOW_EXPORT_DIR", ROOT / "lake" / "gold"))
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
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"

# Study windows. Congestion pricing (the Central Business District Tolling
# Program) started on 5 January 2025. We compare the same calendar months
# one year apart so seasonality cancels out.
#
# LATEST_MONTH is the newest month of data loaded. The monthly Airflow run sets
# CITYFLOW_LATEST_MONTH to the month it just ingested, so the post-toll window,
# the matching pre-toll window and the forecast split all move forward with it.


def _add_months(ym: str, k: int) -> str:
    y, m = map(int, ym.split("-"))
    y, m = divmod(y * 12 + (m - 1) + k, 12)
    return f"{y:04d}-{m + 1:02d}"


LATEST_MONTH = os.environ.get("CITYFLOW_LATEST_MONTH", "2025-06")
CRZ_START_DATE = "2025-01-05"
POST_START = "2025-01-01"
POST_END = f"{_add_months(LATEST_MONTH, 1)}-01"            # exclusive
PRE_START = "2024-01-01"
PRE_END = f"{_add_months(LATEST_MONTH, -11)}-01"           # same months a year earlier

# Forecasting split (time based, never random): the latest month is the test
# month, the one before it validation, everything earlier training.
TRAIN_END = f"{_add_months(LATEST_MONTH, -1)}-01"
VALID_END = f"{LATEST_MONTH}-01"
TEST_END = POST_END
FORECAST_HORIZONS = (1, 2, 3)

# Data-quality thresholds used in the Silver layer.
MAX_TRIP_MINUTES = 180
MIN_TRIP_MINUTES = 1
MAX_TRIP_MILES = 100
MAX_SPEED_MPH = 80
MAX_FARE = 1000


def ensure_dirs() -> None:
    for d in (EXPORT_DIR, FIGURES):
        d.mkdir(parents=True, exist_ok=True)
    for u in (RAW, BRONZE, SILVER, GOLD, META, REFERENCE):
        if u.is_local:
            u.local_path.mkdir(parents=True, exist_ok=True)


def to_local(ts):
    """Spark writes Parquet timestamps as UTC instants; pandas reads them back as
    naive UTC. Convert such a Series to naive NYC local time (CSV exports from
    Spark are already local and must NOT go through this)."""
    import pandas as pd
    ts = pd.to_datetime(ts)
    if ts.dt.tz is None:
        ts = ts.dt.tz_localize("UTC")
    return ts.dt.tz_convert(TZ).dt.tz_localize(None)
