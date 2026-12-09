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
import threading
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
WINDOW = timedelta(minutes=15)
Z_ALERT = 4.0
MIN_TRIPS_FOR_SURGE = 20
MIN_EXPECTED_FOR_DROP = 10.0


def ensure_topic(bootstrap: str, topic: str, partitions: int = 6, wait_s: int = 60) -> bool:
    """Create the trips topic if it is missing. Spark's Kafka source fails at start-up
    on an unknown topic, and in the Docker stack the stream job usually starts before
    the producer has sent anything. Returns True if this call created the topic."""
    import time

    from kafka.admin import KafkaAdminClient, NewTopic  # kafka-python-ng
    from kafka.errors import NoBrokersAvailable, TopicAlreadyExistsError

    deadline = time.time() + wait_s
    while True:
        try:
            admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="cityflow-stream")
            break
        except NoBrokersAvailable:
            if time.time() > deadline:
                raise
            time.sleep(2)
    try:
        if topic in admin.list_topics():
            return False
        admin.create_topics([NewTopic(name=topic, num_partitions=partitions, replication_factor=1)])
        return True
    except TopicAlreadyExistsError:
        return False
    finally:
        admin.close()


def read_source(spark, source: str, path: str, starting_offsets: str = "earliest") -> DataFrame:
    # "earliest": a stream started after the producer still sees the replay from its
    # first event (midnight), not just what arrives after it subscribes. Kafka only
    # uses this on a fresh checkpoint; a restarted query resumes where it stopped.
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
    """Turns micro-batches into PostgreSQL (or file) rows and alerts.

    The two streaming queries run on separate threads, so they share no state:
    the raw query owns `max_event` (guarded by a lock), and the window query
    tracks its own event-time frontier from the windows it sees.

    Surges are called as soon as a window's running count is already far above
    its expected value (the count can only grow). Drops can only be judged once a
    window is complete, so the window query keeps every open window and, once it
    is past the watermark, scores ALL baseline zones for that slot, including
    zones with no trips at all (Spark never emits a row for those). The citywide
    busyness factor is computed only from these complete slots: computing it from
    half-filled windows made expected demand too low and inflated surge scores.
    """

    def __init__(self, sink: str, baseline: pd.DataFrame):
        self.sink = sink
        self._lock = threading.Lock()
        self.max_event = None          # raw query only
        self.level = 1.0               # citywide busyness, from complete slots only
        self._level_seen = False
        self.open: dict = {}           # window_start -> {zone_id: trips}, not yet final
        self.final_upto = None         # every window starting at or before this is closed
        self.frontier = None           # latest window_start seen by the window query
        self.base = baseline.set_index(["zone_id", "dow", "hour"])
        self.base_by_slot = baseline.set_index(["dow", "hour"])
        self.out = config.LAKE_DIR / "stream_out"
        if sink == "postgres":
            from cityflow.serving import pg
            pg.init_schema()
            self.pg = pg

    @staticmethod
    def _dow_hour(ts) -> tuple[pd.Series, pd.Series]:
        t = pd.to_datetime(ts)
        # Spark dayofweek convention: 1 = Sunday ... 7 = Saturday
        return (t.dt.dayofweek + 1) % 7 + 1, t.dt.hour

    # ---- raw events: throughput + late-arrival accounting ----------------
    def raw_batch(self, df: DataFrame, batch_id: int) -> None:
        r = df.agg(F.count("*").alias("n"), F.max("event_ts").alias("mx")).first()
        with self._lock:
            seen = self.max_event
        late = 0
        if seen is not None:
            late = df.where(F.col("event_ts") < F.lit(seen - WATERMARK_DELTA)).count()
        with self._lock:
            if r["mx"] is not None and (self.max_event is None or r["mx"] > self.max_event):
                self.max_event = r["mx"]
            seen = self.max_event
        rec = pd.DataFrame([{"query": "raw_events", "batch_id": batch_id, "rows_in": int(r["n"]),
                             "late_rows": int(late), "max_event_ts": seen}])
        self._emit("stream_batches", rec, ["query", "batch_id"])

    # ---- windowed counts + anomaly scoring -------------------------------
    def window_batch(self, df: DataFrame, batch_id: int) -> None:
        pdf = df.toPandas()
        if pdf.empty:
            return
        pdf["window_start"] = pd.to_datetime(pdf.window_start)
        for z, ws, n in zip(pdf.zone_id, pdf.window_start, pdf.trips):
            if self.final_upto is not None and ws <= self.final_upto:
                continue                    # late update to a closed window: never reopen it
            self.open.setdefault(ws, {})[int(z)] = int(n)   # update mode sends full counts
        top = pdf.window_start.max()
        self.frontier = top if self.frontier is None else max(self.frontier, top)

        # 1. complete slots: update the busyness factor, call drops
        cutoff = self.frontier - WATERMARK_DELTA
        for ws in sorted(k for k in self.open if k + WINDOW <= cutoff):
            self._finalize(ws, self.open.pop(ws))
            self.final_upto = ws if self.final_upto is None else max(self.final_upto, ws)

        # 2. live scores for the windows in this batch; surges can be called early
        pdf["dow"], pdf["hour"] = self._dow_hour(pdf.window_start)
        b = self.base.reindex(list(zip(pdf.zone_id, pdf.dow, pdf.hour)))
        base_mean = b["mean_15m"].fillna(0).to_numpy()
        base_std = b["std_15m"].fillna(1.0).to_numpy()
        pdf["expected"] = base_mean * self.level
        pdf["z_score"] = (pdf.trips - pdf.expected) / (base_std * np.sqrt(self.level))
        cols = ["zone_id", "window_start", "window_end", "trips", "avg_fare", "expected", "z_score"]
        self._emit("live_zone_window", pdf[cols], ["zone_id", "window_start"])
        surge = (pdf.z_score >= Z_ALERT) & (pdf.trips >= MIN_TRIPS_FOR_SURGE)
        self._alert(pdf[surge].assign(kind="surge"), batch_id)

    def _finalize(self, ws: pd.Timestamp, counts: dict) -> None:
        dow, hour = self._dow_hour(pd.Series([ws]))
        try:
            slot = self.base_by_slot.loc[[(int(dow[0]), int(hour[0]))]].reset_index()
        except KeyError:
            return
        slot["trips"] = [counts.get(int(z), 0) for z in slot.zone_id]
        tot_exp = slot.mean_15m.sum()
        if tot_exp <= 0:
            return
        slot_level = float(np.clip(slot.trips.sum() / tot_exp, 0.5, 2.0))
        self.level = 0.8 * self.level + 0.2 * slot_level if self._level_seen else slot_level
        self._level_seen = True
        slot["expected"] = slot.mean_15m * slot_level
        slot["z_score"] = (slot.trips - slot.expected) / (slot.std_15m.replace(0, 1.0) * np.sqrt(slot_level))
        slot["window_start"] = ws
        drop = (slot.z_score <= -Z_ALERT) & (slot.expected >= MIN_EXPECTED_FOR_DROP)
        self._alert(slot[drop].assign(kind="drop"), None)

    def _alert(self, al: pd.DataFrame, batch_id) -> None:
        if al.empty:
            return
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
    else:
        ensure_topic(config.KAFKA_BOOTSTRAP, config.KAFKA_TOPIC_TRIPS)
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
