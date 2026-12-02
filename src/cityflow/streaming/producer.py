"""Replay historical trips as a live event stream.

Reads real trips from the Silver layer, orders them by pickup time and
publishes one JSON event per trip, compressing time by --speedup (600x means
one hour of city traffic arrives in six seconds).

    # into Kafka (Docker setup)
    python -m cityflow.streaming.producer --sink kafka --start 2025-06-09 --days 2

    # into a folder of JSON files (no broker; used for local testing)
    python -m cityflow.streaming.producer --sink files --out lake/stream_in ...

--late-fraction holds back a share of events and sends them 10-40 simulated
minutes late, so the streaming job's watermark / late-data handling is
exercised the way it would be with real GPS or meter uploads.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import time
from datetime import datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from cityflow import config

FIELDS = ["service", "pickup_ts", "dropoff_ts", "pu_zone", "do_zone", "trip_miles",
          "fare", "total_paid", "cbd_fee"]


def load_trips(start: str, days: int, services: list[str]):
    d0 = datetime.fromisoformat(start)
    d1 = d0 + timedelta(days=days)
    months = sorted({d0.strftime("%Y-%m"), (d1 - timedelta(seconds=1)).strftime("%Y-%m")})
    # Spark stores timestamps as UTC instants; NYC local time is what we replay.
    import pandas as pd
    tz = "America/New_York"
    u0 = pd.Timestamp(d0).tz_localize(tz).tz_convert("UTC").tz_localize(None)
    u1 = pd.Timestamp(d1).tz_localize(tz).tz_convert("UTC").tz_localize(None)
    frames = []
    for s in services:
        for ym in months:
            # the replay reads a local copy of Silver (on a cluster run, pull one week first)
            p = Path(config.SILVER.local_path) / "trips" / f"service={s}" / f"year_month={ym}"
            if not p.exists():
                continue
            t = ds.dataset(str(p), format="parquet").to_table(columns=FIELDS[1:])
            ts = pc.cast(t["pickup_ts"], "timestamp[us]")
            mask = pc.and_(pc.greater_equal(ts, pa.scalar(u0.to_pydatetime(), type=pa.timestamp("us"))),
                           pc.less(ts, pa.scalar(u1.to_pydatetime(), type=pa.timestamp("us"))))
            f = t.filter(mask).to_pandas()
            f["service"] = s
            frames.append(f)
    df = pd.concat(frames, ignore_index=True)
    for c in ("pickup_ts", "dropoff_ts"):
        df[c] = pd.to_datetime(df[c]).dt.tz_localize("UTC").dt.tz_convert(tz).dt.tz_localize(None)
    df = df.sort_values("pickup_ts")
    return [dict(zip(df.columns, r)) for r in df.itertuples(index=False, name=None)]


class KafkaSink:
    def __init__(self, bootstrap: str, topic: str):
        from kafka import KafkaProducer  # kafka-python-ng
        self.topic = topic
        self.p = KafkaProducer(bootstrap_servers=bootstrap, linger_ms=50, acks=1,
                               value_serializer=lambda v: json.dumps(v).encode(),
                               key_serializer=lambda k: str(k).encode())

    def send(self, events):
        for e in events:
            self.p.send(self.topic, key=e["pu_zone"], value=e)  # key = zone keeps order per zone

    def close(self):
        self.p.flush()
        self.p.close()


class FileSink:
    """Writes one JSON-lines file per tick; rename makes each file appear atomically."""

    def __init__(self, out: str):
        self.out = Path(out)
        self.out.mkdir(parents=True, exist_ok=True)
        self.n = 0

    def send(self, events):
        if not events:
            return
        tmp = self.out / f".part-{self.n:06d}.tmp"
        with open(tmp, "w") as fh:
            for e in events:
                fh.write(json.dumps(e) + "\n")
        os.replace(tmp, self.out / f"part-{self.n:06d}.json")
        self.n += 1

    def close(self):
        pass


def to_event(r, i):
    return {
        "trip_id": i, "service": r["service"],
        "pickup_ts": r["pickup_ts"].strftime("%Y-%m-%d %H:%M:%S"),
        "dropoff_ts": r["dropoff_ts"].strftime("%Y-%m-%d %H:%M:%S"),
        "pu_zone": int(r["pu_zone"]), "do_zone": int(r["do_zone"]),
        "trip_miles": float(r["trip_miles"]), "fare": float(r["fare"]),
        "total_paid": float(r["total_paid"] or 0), "cbd_fee": float(r["cbd_fee"] or 0),
    }


def schedule(rows: list[dict], sim_step: timedelta, late_fraction: float = 0.0,
             seed: int = 7):
    """Yield (sim_time, batch, n_late) per tick, replaying rows in pickup order.

    Each tick advances simulated time by `sim_step` and releases every trip that
    started before it. A `late_fraction` of trips is held back 10-40 simulated
    minutes and released later, the way delayed meter uploads arrive.
    """
    if not rows:
        return
    rng = random.Random(seed)
    rows = sorted(rows, key=lambda r: r["pickup_ts"])
    sim_t = rows[0]["pickup_ts"].replace(tzinfo=None)
    held: list[tuple[datetime, dict]] = []
    i = 0
    while i < len(rows) or held:
        sim_t += sim_step
        batch = []
        while i < len(rows) and rows[i]["pickup_ts"].replace(tzinfo=None) < sim_t:
            ev = to_event(rows[i], i)
            if rng.random() < late_fraction:
                held.append((sim_t + timedelta(minutes=rng.uniform(10, 40)), ev))
            else:
                batch.append(ev)
            i += 1
        due = [e for (when, e) in held if when <= sim_t]
        held = [(w, e) for (w, e) in held if w > sim_t]
        yield sim_t, batch + due, len(due)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sink", choices=["kafka", "files"], default="kafka")
    ap.add_argument("--out", default=str(config.LAKE_DIR / "stream_in"))
    ap.add_argument("--start", default="2025-06-09")
    ap.add_argument("--days", type=int, default=1)
    ap.add_argument("--services", default="yellow,green")
    ap.add_argument("--speedup", type=float, default=600.0)
    ap.add_argument("--tick-seconds", type=float, default=1.0, help="wall-clock seconds per send")
    ap.add_argument("--late-fraction", type=float, default=0.01)
    ap.add_argument("--max-ticks", type=int, default=0, help="stop early (0 = run to the end)")
    args = ap.parse_args()

    rows = load_trips(args.start, args.days, args.services.split(","))
    print(f"replaying {len(rows):,} trips from {args.start} for {args.days} day(s) at {args.speedup}x")
    sink = KafkaSink(config.KAFKA_BOOTSTRAP, config.KAFKA_TOPIC_TRIPS) if args.sink == "kafka" \
        else FileSink(args.out)
    sent = late = 0
    t0 = time.time()
    step = timedelta(seconds=args.tick_seconds * args.speedup)
    for tick, (sim_t, batch, n_late) in enumerate(schedule(rows, step, args.late_fraction), 1):
        sink.send(batch)
        sent += len(batch)
        late += n_late
        if tick % 30 == 0:
            rate = sent / (time.time() - t0)
            print(f"sim {sim_t:%Y-%m-%d %H:%M} | sent {sent:,} ({rate:,.0f} ev/s) | late {late}")
        if args.max_ticks and tick >= args.max_ticks:
            break
        time.sleep(args.tick_seconds)
    sink.close()
    print(f"done: {sent:,} events, {late} delivered late, {time.time() - t0:.1f}s")


if __name__ == "__main__":
    main()
