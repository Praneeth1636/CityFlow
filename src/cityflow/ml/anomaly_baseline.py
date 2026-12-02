"""Normal demand per zone and hour-of-week, used to score the live stream.

For every pickup zone, weekday and hour we compute the mean and standard
deviation of 15-minute pickup counts over the training period (post-toll
weeks only, so the baseline reflects the current regime). Windows with zero
trips are counted, which is why the moments are computed from sums over all
possible 15-minute slots instead of averaging only the non-empty windows.
"""
from __future__ import annotations

from pyspark.sql import functions as F

from cityflow import config, fs
from cityflow.spark_utils import get_spark, track_stage

START, END = config.CRZ_START_DATE, config.TRAIN_END


def build(spark) -> None:
    with track_stage("ml.anomaly_baseline", spark) as m:
        t = spark.read.parquet(str(config.SILVER / "trips")).where(
            F.col("service").isin("yellow", "green")
            & (F.col("pickup_ts") >= F.lit(START)) & (F.col("pickup_ts") < F.lit(END)))
        win = t.groupBy("pu_zone", F.window("pickup_ts", "15 minutes").alias("w")).count()
        win = win.withColumn("dow", F.dayofweek("w.start")).withColumn("hour", F.hour("w.start"))
        n_weeks = spark.sql(
            f"SELECT datediff(to_date('{END}'), to_date('{START}')) / 7.0 AS w").first()["w"]
        slots = n_weeks * 4  # 15-minute slots per (dow, hour) cell
        base = win.groupBy(F.col("pu_zone").alias("zone_id"), "dow", "hour").agg(
            F.sum("count").alias("s1"), F.sum(F.col("count") * F.col("count")).alias("s2"))
        base = (
            base.withColumn("mean_15m", F.col("s1") / F.lit(slots))
            .withColumn("std_15m", F.sqrt(F.greatest(
                F.col("s2") / F.lit(slots) - F.col("mean_15m") ** 2, F.lit(0.0))))
            # Poisson floor: never let std be smaller than sqrt(mean) or 1
            .withColumn("std_15m", F.greatest("std_15m", F.sqrt("mean_15m"), F.lit(1.0)))
            .select("zone_id", "dow", "hour", "mean_15m", "std_15m")
        )
        base.write.mode("overwrite").parquet(str(config.GOLD / "anomaly_baseline"))
        fs.write_text(spark, config.EXPORT / "anomaly_baseline.csv",
                      base.toPandas().to_csv(index=False))
        m["rows_out"] = base.count()
        m["weeks"] = round(float(n_weeks), 1)


def main() -> None:
    spark = get_spark("cityflow-anomaly-baseline")
    build(spark)
    spark.stop()


if __name__ == "__main__":
    main()
