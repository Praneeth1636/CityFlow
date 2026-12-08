"""Short-term demand forecasting with Spark MLlib.

Predict yellow + green taxi pickups per zone 1 hour and 3 hours ahead.

  target      y(zone, t + h)
  features    recent demand (t, t-1, t-2), same hour yesterday and last week
              relative to the target, 24h rolling mean, calendar (hour, weekday,
              holiday) of the target hour, weather observed at t (not at the
              target: that would need a perfect weather forecast), citywide
              subway entries 24 hours before t (MTA publishes them with a lag),
              zone's typical demand level and whether it is inside the CRZ
  baselines   seasonal naive y(zone, t + h - 168) ("same hour last week");
              persistence y(zone, t); and the best simple blend
              a*y(t) + (1-a)*y(t+h-168), a chosen on the training months.
              The model is judged against the best of the three.
  model       gradient-boosted trees learn the CORRECTION to the baseline
              (target - y_week); forecast = y_week + correction. Trees cannot
              predict outside the range of their leaf values, so modelling raw
              counts caps forecasts in the busiest zones; residuals avoid that.
  split       train < config.TRAIN_END <= validation < config.VALID_END <= test < config.TEST_END
              (with the default LATEST_MONTH=2025-06: train < May 2025, May = validation, June = test)
  metrics     MAE, RMSE, WAPE (sum|err| / sum actual) and MAPE on zone-hours
              with >= 10 trips (MAPE is undefined or meaningless near zero)
"""
from __future__ import annotations

import argparse
import json

from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from cityflow import config, fs
from cityflow.analysis.weather_effects import HOLIDAYS
from cityflow.spark_utils import get_spark, track_stage

FEATURES = [
    "y_t", "y_t1", "y_t2", "y_day", "y_week", "y_2week", "roll24", "zone_level",
    "hour", "dow", "is_weekend", "holiday", "month", "in_crz", "post_crz",
    "temperature_2m", "precipitation", "snowfall", "subway_t",
]


def build_frame(spark, horizon: int) -> DataFrame:
    zh = spark.read.parquet(str(config.GOLD / "zone_hour")).where(
        F.col("service").isin("yellow", "green")).groupBy("zone_id", "hour_ts").agg(
        F.sum("trips").alias("y"))

    # complete zone x hour grid (missing hour = 0 trips), study windows only
    hours = spark.sql(
        f"SELECT explode(sequence(to_timestamp('{config.PRE_START}'), to_timestamp('{config.PRE_END}')"
        " - interval 1 hour, interval 1 hour)) AS hour_ts UNION ALL "
        f"SELECT explode(sequence(to_timestamp('{config.POST_START}'), to_timestamp('{config.POST_END}')"
        " - interval 1 hour, interval 1 hour))")
    # choose zones on the training months only, so the test month cannot shape the sample
    active = (zh.where(F.col("hour_ts") < F.lit(config.TRAIN_END)).groupBy("zone_id")
              .agg(F.sum("y").alias("tot")).where("tot >= 2000").select("zone_id"))
    grid = active.crossJoin(hours)
    df = grid.join(zh, ["zone_id", "hour_ts"], "left").fillna({"y": 0})

    w = Window.partitionBy("zone_id").orderBy("hour_ts")
    h = horizon
    df = (
        df.withColumn("target", F.lead("y", h).over(w))
        .withColumn("target_ts", F.lead("hour_ts", h).over(w))
        .withColumn("y_t", F.col("y"))
        .withColumn("y_t1", F.lag("y", 1).over(w))
        .withColumn("y_t2", F.lag("y", 2).over(w))
        .withColumn("y_day", F.lag("y", 24 - h).over(w))
        .withColumn("y_week", F.lag("y", 168 - h).over(w))
        .withColumn("y_2week", F.lag("y", 336 - h).over(w))
        .withColumn("roll24", F.avg("y").over(w.rowsBetween(-23, 0)))
        .withColumn("_ts_2week", F.lag("hour_ts", 336 - h).over(w))
        # lead/lag must land exactly the intended distance away; the grid has a
        # gap (Jul-Dec 2024) and lags must never reach across it
        .where((F.col("target_ts").cast("long") - F.col("hour_ts").cast("long")) == h * 3600)
        .where((F.col("hour_ts").cast("long") - F.col("_ts_2week").cast("long")) == (336 - h) * 3600)
    )
    crz = spark.read.parquet(str(config.GOLD / "crz_zones")).select("zone_id", F.col("in_crz").cast("int"))
    # weather as observed at the forecast time t, not at the target hour
    wx = spark.read.parquet(str(config.BRONZE / "weather_hourly")).select(
        F.to_timestamp("time").alias("hour_ts"), "temperature_2m", "precipitation", "snowfall")
    # subway entries for the same hour one day before t: available at forecast time
    sub = spark.read.parquet(str(config.GOLD / "citywide_hour")).groupBy("hour_ts").agg(
        F.first("subway_entries").alias("subway_t")).withColumn(
        "hour_ts", F.col("hour_ts") + F.expr("INTERVAL 24 HOURS"))
    hol = [d.strftime("%Y-%m-%d") for d in HOLIDAYS]
    df = (
        df.join(F.broadcast(crz), "zone_id", "left")
        .join(F.broadcast(wx), "hour_ts", "left")
        .join(F.broadcast(sub), "hour_ts", "left")
        .withColumn("hour", F.hour("target_ts"))
        .withColumn("dow", F.dayofweek("target_ts"))
        .withColumn("is_weekend", F.col("dow").isin(1, 7).cast("int"))
        .withColumn("holiday", F.to_date("target_ts").cast("string").isin(hol).cast("int"))
        .withColumn("month", F.month("target_ts"))
        .withColumn("post_crz", (F.col("target_ts") >= F.lit(config.CRZ_START_DATE)).cast("int"))
        .dropna(subset=["y_week", "y_2week", "y_day", "y_t2"])
        .fillna({"temperature_2m": 10.0, "precipitation": 0.0, "snowfall": 0.0, "subway_t": 0.0})
    )
    train_level = df.where(F.col("target_ts") < F.lit(config.TRAIN_END)).groupBy("zone_id").agg(
        F.avg("target").alias("zone_level"))
    return df.join(F.broadcast(train_level), "zone_id", "left").fillna({"zone_level": 0.0})


def metrics(df: DataFrame, pred: str) -> dict:
    e = F.col(pred) - F.col("target")
    r = df.agg(
        F.avg(F.abs(e)).alias("mae"),
        F.sqrt(F.avg(e * e)).alias("rmse"),
        (F.sum(F.abs(e)) / F.sum("target")).alias("wape"),
        F.avg(F.when(F.col("target") >= 10, F.abs(e) / F.col("target"))).alias("mape_ge10"),
        F.count("*").alias("n"),
    ).first().asDict()
    return {k: (round(float(v), 4) if k != "n" else int(v)) for k, v in r.items()}


def best_blend_weight(train_df: DataFrame) -> float:
    """Weight a in a*y(t) + (1-a)*y(t+h-168) with the lowest training MAE (grid of 0.05)."""
    grid = [round(i * 0.05, 2) for i in range(21)]
    row = train_df.agg(*[F.avg(F.abs(F.lit(a) * F.col("y_t") + F.lit(1 - a) * F.col("y_week")
                                     - F.col("target"))).alias(f"a{i}") for i, a in enumerate(grid)]).first()
    return min(grid, key=lambda a: row[f"a{grid.index(a)}"])


def train(spark, horizon: int, max_iter: int = 60) -> dict:
    with track_stage(f"ml.forecast_h{horizon}", spark) as m:
        df = build_frame(spark, horizon).withColumn("resid", F.col("target") - F.col("y_week")).cache()
        train_df = df.where(F.col("target_ts") < F.lit(config.TRAIN_END))
        valid_df = df.where((F.col("target_ts") >= F.lit(config.TRAIN_END))
                            & (F.col("target_ts") < F.lit(config.VALID_END)))
        test_df = df.where(F.col("target_ts") >= F.lit(config.VALID_END))
        m["train_rows"], m["valid_rows"], m["test_rows"] = (
            train_df.count(), valid_df.count(), test_df.count())

        gbt = GBTRegressor(featuresCol="features", labelCol="resid", maxIter=max_iter,
                           maxDepth=6, stepSize=0.1, subsamplingRate=0.8, seed=42)
        pipe = Pipeline(stages=[VectorAssembler(inputCols=FEATURES, outputCol="features"), gbt])
        model = pipe.fit(train_df)
        alpha = best_blend_weight(train_df)
        m["blend_alpha"] = alpha
        model.write().overwrite().save(config.MODELS / f"gbt_h{horizon}")

        out = {}
        for name, part in [("validation", valid_df), ("test", test_df)]:
            p = model.transform(part).withColumn(
                "prediction", F.greatest(F.col("y_week") + F.col("prediction"), F.lit(0.0)))
            p = (p.withColumn("baseline", F.col("y_week"))
                 .withColumn("persistence", F.col("y_t").cast("double"))
                 .withColumn("blend", F.lit(alpha) * F.col("y_t") + F.lit(1 - alpha) * F.col("y_week")))
            out[name] = {"gbt": metrics(p, "prediction"), "seasonal_naive": metrics(p, "baseline"),
                         "persistence": metrics(p, "persistence"), "blend": metrics(p, "blend")}
            if name == "test":
                (p.select("zone_id", "hour_ts", "target_ts", "target", "prediction", "baseline")
                 .write.mode("overwrite").parquet(config.GOLD / f"forecast_test_h{horizon}"))
                # error by zone type (inside vs outside CRZ, busy vs quiet)
                seg = p.withColumn("segment", F.when(F.col("in_crz") == 1, "crz").otherwise("other"))
                out["test_by_segment"] = {
                    s: {"gbt": metrics(seg.where(F.col("segment") == s), "prediction"),
                        "seasonal_naive": metrics(seg.where(F.col("segment") == s), "baseline")}
                    for s in ("crz", "other")}
        imp = model.stages[-1].featureImportances.toArray()
        out["feature_importance"] = dict(sorted(
            {f: round(float(v), 4) for f, v in zip(FEATURES, imp)}.items(), key=lambda kv: -kv[1]))
        out["zones_modelled"] = df.select("zone_id").distinct().count()
        gain = 1 - out["test"]["gbt"]["mae"] / out["test"]["seasonal_naive"]["mae"]
        out["test_mae_improvement_pct"] = round(gain * 100, 1)   # vs same hour last week
        best = min(("seasonal_naive", "persistence", "blend"), key=lambda k: out["test"][k]["mae"])
        out["best_simple_baseline"] = best
        out["blend_alpha"] = alpha
        out["test_mae_improvement_vs_best_baseline_pct"] = round(
            (1 - out["test"]["gbt"]["mae"] / out["test"][best]["mae"]) * 100, 1)
        m["test_mae"] = out["test"]["gbt"]["mae"]
        m["baseline_mae"] = out["test"]["seasonal_naive"]["mae"]
        df.unpersist()
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--horizons", default=",".join(map(str, config.FORECAST_HORIZONS)))
    ap.add_argument("--max-iter", type=int, default=60)
    args = ap.parse_args()
    spark = get_spark("cityflow-forecast")
    res = {f"h{h}": train(spark, int(h), args.max_iter) for h in args.horizons.split(",")}
    text = json.dumps(res, indent=1)
    fs.write_text(spark, config.META / "results_forecast.json", text)
    config.REPORTS.mkdir(parents=True, exist_ok=True)
    (config.REPORTS / "results_forecast.json").write_text(text)
    print(text)
    spark.stop()


if __name__ == "__main__":
    main()
