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
import re
from pathlib import Path

from pyspark.sql import DataFrame, functions as F, types as T

from cityflow import config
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


def land_trip_files(spark, files: list[Path]) -> None:
    by_service: dict[str, list[tuple[str, Path]]] = {}
    for f in files:
        m = TRIP_FILE.search(f.name)
        if m:
            by_service.setdefault(m.group(1), []).append((m.group(2), f))

    for service, items in sorted(by_service.items()):
        with track_stage(f"bronze.{service}") as metrics:
            frames = []
            for ym, path in sorted(items):
                df = _normalise(spark.read.parquet(str(path)))
                df = (
                    df.withColumn("_source_file", F.lit(path.name))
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
    with track_stage("bronze.reference") as metrics:
        raw = config.RAW_DIR
        zl = raw / "taxi_zone_lookup.csv"
        if zl.exists():
            spark.read.csv(str(zl), header=True, inferSchema=True).write.mode(
                "overwrite").parquet(str(config.BRONZE / "taxi_zones"))

        weather = sorted(raw.glob("weather_central_park_hourly*.csv"))
        if weather:
            import pandas as pd
            # Open-Meteo CSVs start with a location header block before the data
            frames = []
            for f in weather:
                lines = Path(f).read_text().splitlines()
                start = next(i for i, l in enumerate(lines) if l.startswith("time,"))
                frames.append(pd.read_csv(f, skiprows=start))
            wpd = pd.concat(frames).drop_duplicates("time")
            wpd.columns = [re.sub(r"\s*\(.*\)", "", c).strip() for c in wpd.columns]
            w = spark.createDataFrame(wpd)
            w.write.mode("overwrite").parquet(str(config.BRONZE / "weather_hourly"))
            metrics["weather_rows"] = len(wpd)

        for pattern, kind in (("subway_hourly_borough_*.csv", "subway_hourly_borough"),
                              ("subway_station_day_*.csv", "subway_daily_station")):
            files = sorted(raw.glob(pattern))
            if files:
                s = spark.read.csv([str(f) for f in files], header=True, inferSchema=True)
                s.write.mode("overwrite").parquet(str(config.BRONZE / kind))
                metrics[f"{kind}_rows"] = s.count()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", help="only land files for YYYY-MM (incremental runs)")
    args = ap.parse_args()
    config.ensure_dirs()
    spark = get_spark("cityflow-bronze")
    files = sorted(config.RAW_DIR.glob("*_tripdata_*.parquet"))
    if args.month:
        files = [f for f in files if args.month in f.name]
    land_trip_files(spark, files)
    land_reference_files(spark)
    spark.stop()


if __name__ == "__main__":
    main()
