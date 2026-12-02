"""Gold layer: business-level aggregates that feed analysis, ML and serving.

Tables (Parquet under <lake>/gold; `cityflow.batch.export` copies the small
ones out as CSV for the analysis, dashboard and serving code):
  crz_zones            which taxi zones are inside the Congestion Relief Zone
  zone_hour            trips / travel time / fares per pickup zone, hour, service
  zone_day             pickups and drop-offs per zone, day, service (DiD input)
  segment_hour         speed and volume for trips inside the CRZ vs elsewhere
  flow_day             trips by CRZ relationship (into, out of, within, outside)
  citywide_hour        all-service hourly totals joined with weather + subway
  station_day          subway entries per station per day with CRZ flag
  top_zones            busiest pickup zones (yellow + green)
  hour_profile         average taxi trips per weekday x hour
"""
from __future__ import annotations

from pyspark.sql import functions as F

from cityflow import config
from cityflow.spark_utils import get_spark, track_stage

CRZ_FEE_SHARE = 0.5  # zone is "inside" if most intra-zone trips paid the CBD toll
# Zones the fee test cannot classify but which lie wholly south of 60th St
# (checked against the MTA Congestion Relief Zone map):
#   12  Battery Park            too few intra-zone trips for the test (<50)
#   232 Two Bridges/Seward Park mixed fee share (0.31) near the FDR Drive exclusion
CRZ_MANUAL_INSIDE = {12, 232}


def derive_crz_zones(spark, trips):
    """Infer the Congestion Relief Zone from the data itself.

    The $0.75 / $1.50 CBD fee is charged when a trip starts, ends or passes
    through the zone. A trip that starts AND ends in the same taxi zone can
    only pay it if that zone is inside the CRZ, so the share of such trips
    with cbd_fee > 0 cleanly separates inside from outside zones.
    """
    post = trips.where(
        (F.col("pickup_ts") >= F.lit(config.CRZ_START_DATE).cast("timestamp"))
        & (F.col("pu_zone") == F.col("do_zone"))
    )
    share = post.groupBy(F.col("pu_zone").alias("zone_id")).agg(
        F.count("*").alias("intra_trips"),
        F.avg((F.col("cbd_fee") > 0).cast("double")).alias("fee_share"),
    )
    zones = spark.read.parquet(str(config.BRONZE / "taxi_zones")).select(
        F.col("LocationID").alias("zone_id"), F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone"), F.col("service_zone"),
    )
    return (
        zones.join(share, "zone_id", "left")
        .withColumn("fee_share", F.coalesce("fee_share", F.lit(0.0)))
        .withColumn(
            "in_crz_by_fee",
            (F.col("fee_share") > CRZ_FEE_SHARE) & (F.col("intra_trips") >= 50)
            & (F.col("borough") == "Manhattan"),
        )
        .withColumn("in_crz", F.col("in_crz_by_fee") | F.col("zone_id").isin(*CRZ_MANUAL_INSIDE))
    )


# Gold tables small enough to export as CSV for pandas / the dashboard
EXPORT_TABLES = ["crz_zones", "zone_day", "segment_hour", "flow_day", "citywide_hour",
                 "station_day", "top_zones", "hour_profile"]


def write(df, name: str) -> int:
    path = config.GOLD / name
    df.write.mode("overwrite").parquet(path)
    return df.sparkSession.read.parquet(path).count()


def build_gold(spark) -> None:
    trips = spark.read.parquet(str(config.SILVER / "trips"))
    trips = trips.withColumn("hour_ts", F.date_trunc("hour", "pickup_ts")).withColumn(
        "date", F.to_date("pickup_ts"))

    with track_stage(spark=spark, stage="gold.crz_zones") as m:
        crz = derive_crz_zones(spark, trips)
        m["rows_out"] = write(crz, "crz_zones")
        m["crz_zone_count"] = spark.read.parquet(str(config.GOLD / "crz_zones")).where("in_crz").count()
    crz = spark.read.parquet(str(config.GOLD / "crz_zones")).select("zone_id", "in_crz", "borough")
    crz_b = F.broadcast(crz)

    t = (
        trips.join(crz_b.select(F.col("zone_id").alias("pu_zone"), F.col("in_crz").alias("pu_in_crz"),
                                F.col("borough").alias("pu_borough")), "pu_zone", "left")
        .join(crz_b.select(F.col("zone_id").alias("do_zone"), F.col("in_crz").alias("do_in_crz"),
                           F.col("borough").alias("do_borough")), "do_zone", "left")
    ).cache()

    with track_stage(spark=spark, stage="gold.zone_hour") as m:
        zh = t.groupBy("pu_zone", "hour_ts", "service").agg(
            F.count("*").alias("trips"),
            F.avg("trip_minutes").alias("avg_minutes"),
            F.avg("trip_miles").alias("avg_miles"),
            F.avg("speed_mph").alias("avg_speed_mph"),
            F.avg("fare").alias("avg_fare"),
            F.sum("total_paid").alias("revenue"),
            F.sum("cbd_fee").alias("cbd_fees"),
        ).withColumnRenamed("pu_zone", "zone_id")
        m["rows_out"] = write(zh, "zone_hour")

    with track_stage(spark=spark, stage="gold.zone_day") as m:
        pu = t.groupBy(F.col("pu_zone").alias("zone_id"), "date", "service").agg(
            F.count("*").alias("pickups"), F.avg("trip_minutes").alias("avg_minutes_from"),
            F.avg("fare").alias("avg_fare_from"))
        do = t.groupBy(F.col("do_zone").alias("zone_id"), F.to_date("dropoff_ts").alias("date"),
                       "service").agg(F.count("*").alias("dropoffs"))
        zd = pu.join(do, ["zone_id", "date", "service"], "full").fillna(
            {"pickups": 0, "dropoffs": 0})
        m["rows_out"] = write(zd, "zone_day")

    with track_stage(spark=spark, stage="gold.segment_hour") as m:
        seg = (
            F.when(F.col("pu_in_crz") & F.col("do_in_crz"), "within_crz")
            .when(F.col("pu_in_crz") | F.col("do_in_crz"), "crosses_crz_boundary")
            .when((F.col("pu_borough") == "Manhattan") & (F.col("do_borough") == "Manhattan"),
                  "manhattan_outside_crz")
            .otherwise("outside_manhattan")
        )
        sh = t.withColumn("segment", seg).groupBy(
            "segment", "service", "date", F.hour("pickup_ts").alias("hour")).agg(
            F.count("*").alias("trips"),
            F.sum("trip_miles").alias("miles"),
            F.sum("trip_minutes").alias("minutes"),
            F.percentile_approx("speed_mph", 0.5, 200).alias("median_speed_mph"),
            F.avg("total_paid").alias("avg_total_paid"),
            F.avg("cbd_fee").alias("avg_cbd_fee"),
        )
        m["rows_out"] = write(sh, "segment_hour")

    with track_stage(spark=spark, stage="gold.flow_day") as m:
        flow = (
            F.when(~F.col("pu_in_crz") & F.col("do_in_crz"), "into_crz")
            .when(F.col("pu_in_crz") & ~F.col("do_in_crz"), "out_of_crz")
            .when(F.col("pu_in_crz") & F.col("do_in_crz"), "within_crz")
            .otherwise("not_touching_crz")
        )
        fd = t.withColumn("flow", flow).groupBy("flow", "service", "date").agg(
            F.count("*").alias("trips"), F.avg("total_paid").alias("avg_total_paid"))
        m["rows_out"] = write(fd, "flow_day")

    with track_stage(spark=spark, stage="gold.citywide_hour") as m:
        cw = t.groupBy("hour_ts", "service").agg(
            F.count("*").alias("trips"), F.avg("trip_minutes").alias("avg_minutes"),
            F.percentile_approx("speed_mph", 0.5, 200).alias("median_speed_mph"))
        w = spark.read.parquet(str(config.BRONZE / "weather_hourly")).select(
            F.to_timestamp("time").alias("hour_ts"), "temperature_2m", "precipitation",
            "rain", "snowfall", "snow_depth", "wind_speed_10m", "weather_code")
        sub = spark.read.parquet(str(config.BRONZE / "subway_hourly_borough")).groupBy(
            F.to_timestamp("transit_timestamp").alias("hour_ts")).agg(
            F.sum("ridership").alias("subway_entries"))
        cw = cw.join(w, "hour_ts", "left").join(sub, "hour_ts", "left")
        m["rows_out"] = write(cw, "citywide_hour")

    with track_stage(spark=spark, stage="gold.station_day") as m:
        sz_df = (spark.read.csv(config.REFERENCE / "station_zone.csv", header=True)
                 .select(F.col("station_complex_id").cast("string"),
                         F.col("zone_id").cast("double").cast("int"))
                 .dropna())
        sd = spark.read.parquet(str(config.BRONZE / "subway_daily_station")).select(
            F.col("station_complex_id").cast("string"), "station_complex", "borough",
            F.to_date("day").alias("date"), F.col("ridership").cast("double"))
        sd = sd.join(F.broadcast(sz_df), "station_complex_id", "left").join(
            crz_b.select("zone_id", "in_crz"), "zone_id", "left").fillna({"in_crz": False})
        m["rows_out"] = write(sd, "station_day")

    with track_stage(spark=spark, stage="gold.top_zones") as m:
        names = spark.read.parquet(config.GOLD / "crz_zones").select("zone_id", "zone", "borough")
        tz = (t.where(F.col("service").isin("yellow", "green"))
              .groupBy(F.col("pu_zone").alias("zone_id")).pivot("service", ["yellow", "green"])
              .count().fillna(0)
              .withColumn("total", F.col("yellow") + F.col("green"))
              .join(names, "zone_id", "left").orderBy(F.desc("total")).limit(15))
        m["rows_out"] = write(tz, "top_zones")

    with track_stage(spark=spark, stage="gold.hour_profile") as m:
        taxi = t.where(F.col("service").isin("yellow", "green"))
        n_dates = taxi.select("date").distinct().count()
        hp = (taxi.groupBy(((F.dayofweek("pickup_ts") + 5) % 7).alias("dow"),  # Monday = 0
                           F.hour("pickup_ts").alias("hour"))
              .count().withColumn("trips", F.col("count") / F.lit(n_dates) * 7).drop("count"))
        m["rows_out"] = write(hp, "hour_profile")

    t.unpersist()


def main() -> None:
    spark = get_spark("cityflow-gold")
    build_gold(spark)
    spark.stop()


if __name__ == "__main__":
    main()
