"""Spark Structured Streaming: live 15-minute demand per zone + anomaly alerts.

Source:  Kafka topic `cityflow.trips` (production / Docker) or a folder of
         JSON files (local testing without a broker). Both feed the same
         transformation code below.
Logic:   event-time tumbling windows of 15 minutes per pickup zone, 20-minute
         watermark for late events, joined to the historical baseline for that
         zone / weekday / hour to produce a z-score.
Sinks:   PostgreSQL (live_zone_window, alerts, stream_batches) via
         foreachBatch, or Parquet when --sink parquet.

    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
        -m cityflow.streaming.stream_job --source kafka --sink postgres
"""
from __future__ import annotations

import argparse
import json
from datetime import timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from cityflow import config
from cityflow.spark_utils import get_spark

EVENT_SCHEMA = T.StructType([
    T.StructField("trip_id", T.LongType()),
    T.StructField("service", T.StringType()),
    T.StructField("pickup_ts", T.StringType()),
    T.StructField("dropoff_ts", T.StringType()),
    T.StructField("pu_zone", T.IntegerType()),
    T.StructField("do_zone", T.IntegerType()),
    T.StructField("trip_miles", T.DoubleType()),
    T.StructField("fare", T.DoubleType()),
    T.StructField("total_paid", T.DoubleType()),
    T.StructField("cbd_fee", T.DoubleType()),
])

WATERMARK = "20 minutes"
WATERMARK_DELTA = timedelta(minutes=20)
Z_ALERT = 4.0
MIN_TRIPS_FOR_SURGE = 20
MIN_EXPECTED_FOR_DROP = 10.0


def read_source(spark, source: str, path: str, starting_offsets: str = "latest") -> DataFrame:
    if source == "kafka":
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
               .option("subscribe", config.KAFKA_TOPIC_TRIPS)
               .option("startingOffsets", starting_offsets)
               .option("maxOffsetsPerTrigger", 200000)
               .load())
        ev = raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e")).select("e.*")
    else:
        ev = (spark.readStream.schema(EVENT_SCHEMA).option("maxFilesPerTrigger", 20)
              .json(path))
    return ev.withColumn("event_ts", F.to_timestamp("pickup_ts"))


class Writer:
    """Holds sink choice + small driver-side state (max event time seen)."""

    def __init__(self, sink: str, baseline: pd.DataFrame):
        self.sink = sink
        self.max_event = None
        self.level = None
        self.base = baseline.set_index(["zone_id", "dow", "hour"])
        self.out = config.LAKE_DIR / "stream_out"
        if sink == "postgres":
            from cityflow.serving import pg
            pg.init_schema()
            self.pg = pg

    # ---- raw events: throughput + late-arrival accounting ----------------
    def raw_batch(self, df: DataFrame, batch_id: int) -> None:
        r = df.agg(F.count("*").alias("n"), F.max("event_ts").alias("mx")).first()
        late = 0
        if self.max_event is not None:
            late = df.where(F.col("event_ts") < F.lit(self.max_event - WATERMARK_DELTA)).count()
        if r["mx"] is not None and (self.max_event is None or r["mx"] > self.max_event):
            self.max_event = r["mx"]
        rec = pd.DataFrame([{"query": "raw_events", "batch_id": batch_id, "rows_in": int(r["n"]),
                             "late_rows": int(late), "max_event_ts": self.max_event}])
        self._emit("stream_batches", rec, ["query", "batch_id"])

    # ---- windowed counts + anomaly scoring -------------------------------
    def window_batch(self, df: DataFrame, batch_id: int) -> None:
        pdf = df.toPandas()
        if pdf.empty:
            return
        # Spark dayofweek convention: 1 = Sunday ... 7 = Saturday
        pdf["dow"] = (pd.to_datetime(pdf.window_start).dt.dayofweek + 1) % 7 + 1
        pdf["hour"] = pd.to_datetime(pdf.window_start).dt.hour
        b = self.base.reindex(list(zip(pdf.zone_id, pdf.dow, pdf.hour)))
        base_mean = b["mean_15m"].fillna(0).to_numpy()
        base_std = b["std_15m"].fillna(1.0).to_numpy()
        # Citywide level adjustment: if the whole city is 15% busier than the
        # baseline (season, growth), a zone is only anomalous relative to that.
        tot_exp = base_mean.sum()
        level = float(np.clip(pdf.trips.sum() / tot_exp, 0.5, 2.0)) if tot_exp > 0 else 1.0
        self.level = 0.8 * self.level + 0.2 * level if self.level else level
        pdf["expected"] = base_mean * self.level
        pdf["z_score"] = (pdf.trips - pdf.expected) / (base_std * np.sqrt(self.level))
        cols = ["zone_id", "window_start", "window_end", "trips", "avg_fare", "expected", "z_score"]
        self._emit("live_zone_window", pdf[cols], ["zone_id", "window_start"])

        final = pd.to_datetime(pdf.window_end) <= (pd.Timestamp(self.max_event) - WATERMARK_DELTA
                                                    if self.max_event is not None else pd.Timestamp.min)
        surge = (pdf.z_score >= Z_ALERT) & (pdf.trips >= MIN_TRIPS_FOR_SURGE)
        drop = final & (pdf.z_score <= -Z_ALERT) & (pdf.expected >= MIN_EXPECTED_FOR_DROP)
        al = pd.concat([pdf[surge].assign(kind="surge"), pdf[drop].assign(kind="drop")])
        if not al.empty:
            self._emit("alerts", al[["zone_id", "window_start", "kind", "trips", "expected", "z_score"]],
                       ["zone_id", "window_start", "kind"])
            print(f"[batch {batch_id}] {len(al)} alert(s): "
                  + ", ".join(f"zone {r.zone_id} {r.kind} z={r.z_score:.1f}" for r in al.itertuples()))

    def _emit(self, table: str, pdf: pd.DataFrame, keys: list[str]) -> None:
        if self.sink == "postgres":
            self.pg.upsert(table, pdf, keys)
        else:
            d = self.out / table
            d.mkdir(parents=True, exist_ok=True)
            pdf.to_csv(d / f"{pd.Timestamp.now().value}.csv", index=False)


def zone_windows(events: DataFrame) -> DataFrame:
    """15-minute event-time windows per pickup zone, with a watermark for late data."""
    return (
        events.withWatermark("event_ts", WATERMARK)
        .groupBy(F.col("pu_zone").alias("zone_id"), F.window("event_ts", "15 minutes").alias("w"))
        .agg(F.count("*").alias("trips"), F.avg("fare").alias("avg_fare"))
        .select("zone_id", F.col("w.start").alias("window_start"),
                F.col("w.end").alias("window_end"), "trips", "avg_fare")
    )


def start_queries(events: DataFrame, writer: Writer, checkpoints: str, trigger: str):
    """Two queries on one stream: raw accounting and windowed anomaly scoring."""
    q_raw = (events.writeStream.foreachBatch(writer.raw_batch).queryName("raw_events")
             .option("checkpointLocation", str(checkpoints) + "/raw")
             .trigger(processingTime=trigger).start())
    q_win = (zone_windows(events).writeStream.outputMode("update").queryName("zone_windows")
             .foreachBatch(writer.window_batch)
             .option("checkpointLocation", str(checkpoints) + "/windows")
             .trigger(processingTime=trigger).start())
    return q_raw, q_win


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["kafka", "files"], default="kafka")
    ap.add_argument("--path", default=str(config.LAKE_DIR / "stream_in"))
    ap.add_argument("--sink", choices=["postgres", "files"], default="postgres")
    ap.add_argument("--trigger", default="5 seconds")
    ap.add_argument("--run-seconds", type=int, default=0, help="stop after N seconds (0 = forever)")
    args = ap.parse_args()

    extra = {"spark.jars.packages": config.KAFKA_PACKAGE} if args.source == "kafka" else {}
    spark = get_spark("cityflow-stream", extra)
    spark.conf.set("spark.sql.shuffle.partitions", "8")
    writer = Writer(args.sink, pd.read_csv(config.EXPORT_DIR / "anomaly_baseline.csv"))
    if args.source == "files":
        Path(args.path).mkdir(parents=True, exist_ok=True)
    events = read_source(spark, args.source, args.path)
    q_raw, q_win = start_queries(events, writer, str(config.LAKE_DIR / "_checkpoints"), args.trigger)

    if args.run_seconds:
        q_win.awaitTermination(args.run_seconds)
        for q in (q_raw, q_win):
            p = q.lastProgress
            if p:
                print(json.dumps({"query": q.name, "inputRowsPerSecond": p.get("inputRowsPerSecond"),
                                  "processedRowsPerSecond": p.get("processedRowsPerSecond"),
                                  "watermark": p.get("eventTime", {}).get("watermark")}))
            q.stop()
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
