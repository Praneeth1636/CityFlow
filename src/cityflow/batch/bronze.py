"""Bronze layer: land raw files as partitioned Parquet with lineage columns.

Raw TLC files drift over time (new columns such as `cbd_congestion_fee`
appear in 2025, integer columns become doubles, capitalisation changes),
so files are read one at a time, column names are lower-cased, and every
file is aligned to the union schema for its service before being appended.
Nothing is filtered here: Bronze is the untouched, replayable record.

    python -m cityflow.batch.bronze            # all files in data/raw
    python -m cityflow.batch.bronze --month 2025-06   # incremental (Airflow)
"""
from __future__ import annotations

import argparse
import io
import re

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from cityflow import config, fs
from cityflow.spark_utils import get_spark, track_stage

TRIP_FILE = re.compile(r"(yellow|green|fhvhv)_tripdata_(\d{4}-\d{2})\.parquet$")

# Canonical Bronze types per column. Anything not listed keeps Spark's type.
DOUBLE_COLS = {
    "passenger_count", "trip_distance", "ratecodeid", "fare_amount", "extra",
    "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge",
    "total_amount", "congestion_surcharge", "airport_fee", "cbd_congestion_fee",
    "ehail_fee", "trip_type", "payment_type", "trip_miles", "base_passenger_fare",
    "tolls", "bcf", "sales_tax", "tips", "driver_pay", "trip_time",
}
INT_COLS = {"vendorid", "pulocationid", "dolocationid"}


def _normalise(df: DataFrame) -> DataFrame:
    for c in df.columns:
        lc = c.lower()
        col = F.col(f"`{c}`")
        if lc in DOUBLE_COLS:
            col = col.cast(T.DoubleType())
        elif lc in INT_COLS:
            col = col.cast(T.IntegerType())
        elif isinstance(df.schema[c].dataType, (T.TimestampNTZType, T.TimestampType)):
            col = col.cast(T.TimestampType())
        df = df.withColumn(c, col)
        if lc != c:
            df = df.withColumnRenamed(c, lc)
    return df


def group_trip_files(files: list[str]) -> dict[str, list[tuple[str, str]]]:
    """{'yellow': [('2024-01', uri), ...], ...} from a list of raw file URIs."""
    by_service: dict[str, list[tuple[str, str]]] = {}
    for f in files:
        m = TRIP_FILE.search(fs.basename(f))
        if m:
            by_service.setdefault(m.group(1), []).append((m.group(2), f))
    return {k: sorted(v) for k, v in sorted(by_service.items())}


def parse_open_meteo(text: str) -> pd.DataFrame:
    """Open-Meteo CSVs start with a location header block before the data rows,
    and units ride in the column names ("temperature_2m (°C)")."""
    lines = text.splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("time,"))
    df = pd.read_csv(io.StringIO("\n".join(lines[start:])))
    df.columns = [re.sub(r"\s*\(.*\)", "", c).strip() for c in df.columns]
    return df


def land_trip_files(spark, files: list[str]) -> None:
    for service, items in group_trip_files(files).items():
        with track_stage(f"bronze.{service}", spark) as metrics:
            frames = []
            for ym, path in items:
                df = _normalise(spark.read.parquet(path))
                df = (
                    df.withColumn("_source_file", F.lit(fs.basename(path)))
                    .withColumn("_ingested_at", F.current_timestamp())
                    .withColumn("year_month", F.lit(ym))
                )
                frames.append(df)
            out = frames[0]
            for df in frames[1:]:
                out = out.unionByName(df, allowMissingColumns=True)
            target = config.BRONZE / f"trips_{service}"
            (
                out.write.mode("overwrite")
                .option("partitionOverwriteMode", "dynamic")
                .partitionBy("year_month")
                .parquet(str(target))
            )
            metrics["files"] = len(items)
            metrics["rows_out"] = spark.read.parquet(str(target)).where(
                F.col("year_month").isin([ym for ym, _ in items])
            ).count()


def land_reference_files(spark) -> None:
    """Weather, subway ridership and zone lookup are small CSVs; copy them to
    Bronze as Parquet so every downstream job reads one format."""
    with track_stage("bronze.reference", spark) as metrics:
        raw = config.RAW
        zl = raw / "taxi_zone_lookup.csv"
        if fs.exists(spark, zl):
            spark.read.csv(zl, header=True, inferSchema=True).write.mode(
                "overwrite").parquet(str(config.BRONZE / "taxi_zones"))

        weather = fs.glob(spark, raw / "weather_central_park_hourly*.csv")
        if weather:
            wpd = pd.concat(parse_open_meteo(fs.read_text(spark, f)) for f in weather)
            wpd = wpd.drop_duplicates("time")
            w = spark.createDataFrame(wpd)
            w.write.mode("overwrite").parquet(str(config.BRONZE / "weather_hourly"))
            metrics["weather_rows"] = len(wpd)

        for pattern, kind in (("subway_hourly_borough_*.csv", "subway_hourly_borough"),
                              ("subway_station_day_*.csv", "subway_daily_station")):
            files = fs.glob(spark, raw / pattern)
            if files:
                s = spark.read.csv(files, header=True, inferSchema=True)
                s.write.mode("overwrite").parquet(str(config.BRONZE / kind))
                metrics[f"{kind}_rows"] = s.count()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", action="append", help="only land files for YYYY-MM (incremental runs); repeatable")
    args = ap.parse_args()
    config.ensure_dirs()
    spark = get_spark("cityflow-bronze")
    files = fs.glob(spark, config.RAW / "*_tripdata_*.parquet")
    if args.month:
        files = [f for f in files if any(m in fs.basename(f) for m in args.month)]
    land_trip_files(spark, files)
    land_reference_files(spark)
    spark.stop()


if __name__ == "__main__":
    main()
