"""Silver layer: one clean, typed, conformed trips table for all services.

Yellow taxi, green taxi and high-volume for-hire (Uber/Lyft/Via) records use
different column names and fee structures. Silver maps them onto one schema,
applies explicit data-quality rules, and records how many rows each rule
removed so data quality is measurable (pipeline_quality table).
"""
from __future__ import annotations

import argparse
import json

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from cityflow import config, fs
from cityflow.spark_utils import get_spark, track_stage

SILVER_COLUMNS = [
    "service", "company", "pickup_ts", "dropoff_ts", "pu_zone", "do_zone",
    "trip_miles", "trip_minutes", "speed_mph", "fare", "tip", "tolls",
    "congestion_surcharge", "cbd_fee", "airport_fee", "total_paid",
    "passenger_count", "year_month",
]

COMPANIES = {"HV0002": "Juno", "HV0003": "Uber", "HV0004": "Via", "HV0005": "Lyft"}


def _company_map():
    return F.create_map(*[F.lit(x) for kv in COMPANIES.items() for x in kv])


def _col(df: DataFrame, name: str, default=0.0):
    return F.coalesce(F.col(name), F.lit(default)) if name in df.columns else F.lit(default)


def conform_taxi(df: DataFrame, service: str) -> DataFrame:
    p = "tpep" if service == "yellow" else "lpep"
    return df.select(
        F.lit(service).alias("service"),
        F.lit(service.capitalize() + " taxi").alias("company"),
        F.col(f"{p}_pickup_datetime").alias("pickup_ts"),
        F.col(f"{p}_dropoff_datetime").alias("dropoff_ts"),
        F.col("pulocationid").alias("pu_zone"),
        F.col("dolocationid").alias("do_zone"),
        F.col("trip_distance").alias("trip_miles"),
        F.col("fare_amount").alias("fare"),
        _col(df, "tip_amount").alias("tip"),
        _col(df, "tolls_amount").alias("tolls"),
        _col(df, "congestion_surcharge").alias("congestion_surcharge"),
        _col(df, "cbd_congestion_fee").alias("cbd_fee"),
        _col(df, "airport_fee").alias("airport_fee"),
        F.col("total_amount").alias("total_paid"),
        F.col("passenger_count"),
        F.col("year_month"),
    )


def conform_fhvhv(df: DataFrame) -> DataFrame:
    total = (
        _col(df, "base_passenger_fare") + _col(df, "tolls") + _col(df, "bcf")
        + _col(df, "sales_tax") + _col(df, "congestion_surcharge")
        + _col(df, "airport_fee") + _col(df, "cbd_congestion_fee") + _col(df, "tips")
    )
    return df.select(
        F.lit("fhvhv").alias("service"),
        F.coalesce(_company_map()[F.col("hvfhs_license_num")], F.lit("Other FHV")).alias("company"),
        F.col("pickup_datetime").alias("pickup_ts"),
        F.col("dropoff_datetime").alias("dropoff_ts"),
        F.col("pulocationid").alias("pu_zone"),
        F.col("dolocationid").alias("do_zone"),
        F.col("trip_miles"),
        F.col("base_passenger_fare").alias("fare"),
        _col(df, "tips").alias("tip"),
        _col(df, "tolls").alias("tolls"),
        _col(df, "congestion_surcharge").alias("congestion_surcharge"),
        _col(df, "cbd_congestion_fee").alias("cbd_fee"),
        _col(df, "airport_fee").alias("airport_fee"),
        total.alias("total_paid"),
        F.lit(None).cast("double").alias("passenger_count"),
        F.col("year_month"),
    )


# Each rule is a boolean column that is TRUE when the row is BAD.
def quality_rules(df: DataFrame) -> dict:
    month_start = F.to_timestamp(F.concat(F.col("year_month"), F.lit("-01")))
    return {
        "pickup_outside_file_month": (F.col("pickup_ts") < month_start)
        | (F.col("pickup_ts") >= F.add_months(month_start, 1)),
        "null_or_unknown_zone": F.col("pu_zone").isNull() | F.col("do_zone").isNull()
        | ~F.col("pu_zone").between(1, 263) | ~F.col("do_zone").between(1, 263),
        "bad_duration": ~F.col("trip_minutes").between(config.MIN_TRIP_MINUTES, config.MAX_TRIP_MINUTES)
        | F.col("trip_minutes").isNull(),
        "bad_distance": ~F.col("trip_miles").between(0.01, config.MAX_TRIP_MILES)
        | F.col("trip_miles").isNull(),
        "impossible_speed": F.col("speed_mph") > config.MAX_SPEED_MPH,
        "bad_fare": ~F.col("fare").between(0, config.MAX_FARE) | F.col("fare").isNull(),
    }


def merge_quality(existing: list[dict], new: list[dict]) -> list[dict]:
    """Replace the (service, month) rows that were just re-processed; keep the rest."""
    fresh = {(r["service"], r["year_month"]) for r in new}
    kept = [q for q in existing if (q["service"], q["year_month"]) not in fresh]
    return sorted(kept + new, key=lambda r: (r["service"], r["year_month"]))


def build_silver(spark, months: list[str] | None = None) -> None:
    frames = []
    for service in ("yellow", "green", "fhvhv"):
        path = config.BRONZE / f"trips_{service}"
        if not fs.exists(spark, path):
            continue
        b = spark.read.parquet(str(path))
        if months:
            b = b.where(F.col("year_month").isin(months))
        frames.append(conform_fhvhv(b) if service == "fhvhv" else conform_taxi(b, service))

    trips = frames[0]
    for f in frames[1:]:
        trips = trips.unionByName(f)

    trips = trips.withColumn(
        "trip_minutes",
        (F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long")) / 60.0,
    ).withColumn("speed_mph", F.col("trip_miles") / (F.col("trip_minutes") / 60.0))

    rules = quality_rules(trips)
    flagged = trips
    for name, cond in rules.items():
        flagged = flagged.withColumn(f"_bad_{name}", F.coalesce(cond, F.lit(True)))
    bad_any = F.lit(False)
    for name in rules:
        bad_any = bad_any | F.col(f"_bad_{name}")
    # Not cached: caching ~85M wide rows spilled to disk and was slower than
    # reading the columnar Bronze files twice (once for the quality counts, which
    # only need the rule columns, once for the write).
    flagged = flagged.withColumn("_bad", bad_any)

    with track_stage("silver.quality", spark) as metrics:
        agg = flagged.groupBy("service", "year_month").agg(
            F.count("*").alias("rows_in"),
            F.sum(F.col("_bad").cast("int")).alias("rows_rejected"),
            *[F.sum(F.col(f"_bad_{n}").cast("int")).alias(n) for n in rules],
        ).orderBy("service", "year_month")
        quality = [r.asDict() for r in agg.collect()]
        out = config.META / "pipeline_quality.json"
        existing = json.loads(fs.read_text(spark, out)) if months and fs.exists(spark, out) else []
        fs.write_text(spark, out, json.dumps(merge_quality(existing, quality), indent=1))
        metrics["rows_in"] = sum(q["rows_in"] for q in quality)
        metrics["rows_rejected"] = sum(q["rows_rejected"] for q in quality)

    with track_stage("silver.trips", spark) as metrics:
        clean = flagged.where(~F.col("_bad")).select(*SILVER_COLUMNS)
        (
            clean.repartition("service", "year_month")
            .write.mode("overwrite")
            .option("partitionOverwriteMode", "dynamic")
            .partitionBy("service", "year_month")
            .parquet(str(config.SILVER / "trips"))
        )
        metrics["rows_out"] = metrics_rows = sum(
            q["rows_in"] - q["rows_rejected"] for q in quality)
        print(f"silver rows written: {metrics_rows:,}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", action="append", help="YYYY-MM; repeatable")
    args = ap.parse_args()
    spark = get_spark("cityflow-silver")
    build_silver(spark, args.month)
    spark.stop()


if __name__ == "__main__":
    main()
