"""End to end through real services: producer -> Kafka -> Spark Structured
Streaming (Kafka source) -> PostgreSQL.

Needs a Kafka broker on $KAFKA_BOOTSTRAP and PostgreSQL on $CITYFLOW_PG_DSN.
GitHub Actions starts both as service containers (.github/workflows/ci.yml);
locally: `docker compose up -d kafka postgres && make test-integration`.
"""
import time
import uuid
from datetime import datetime, timedelta

import pandas as pd
import pytest

from cityflow import config

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def kafka_spark():
    from pyspark.sql import SparkSession
    active = SparkSession.getActiveSession()
    if active:
        active.stop()
    s = (SparkSession.builder.master("local[2]").appName("cityflow-kafka-it")
         .config("spark.jars.packages", config.KAFKA_PACKAGE)
         .config(map=config.SPARK_TZ_CONF)
         .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    yield s
    s.stop()


def test_trips_flow_from_kafka_through_spark_into_postgres(kafka_spark, tmp_path, monkeypatch):
    from cityflow.serving import pg
    from cityflow.streaming import producer, stream_job

    topic = f"cityflow.it.{uuid.uuid4().hex[:8]}"
    monkeypatch.setattr(config, "KAFKA_TOPIC_TRIPS", topic)
    monkeypatch.setattr(config, "LAKE_DIR", tmp_path)
    pg.init_schema()
    with pg.connect() as c, c.cursor() as cur:
        cur.execute("truncate live_zone_window, alerts, stream_batches")

    # 1. start the stream first, as in the Docker stack: the topic does not exist yet,
    #    so the job must create it rather than crash
    assert stream_job.ensure_topic(config.KAFKA_BOOTSTRAP, topic) is True
    assert stream_job.ensure_topic(config.KAFKA_BOOTSTRAP, topic) is False
    baseline = pd.DataFrame([{"zone_id": z, "dow": d, "hour": h, "mean_15m": 5.0, "std_15m": 2.0}
                             for z in (161, 162, 236) for d in range(1, 8) for h in range(24)])
    writer = stream_job.Writer("postgres", baseline)
    events = stream_job.read_source(kafka_spark, "kafka", "", starting_offsets="earliest")
    q_raw, q_win = stream_job.start_queries(events, writer, str(tmp_path / "ck"), "2 seconds")

    # 2. then produce one simulated hour of trips for two zones, plus a surge
    start = datetime(2031, 6, 9, 8, 0)
    rows = [{"service": "yellow", "pickup_ts": start + timedelta(seconds=30 * i),
             "dropoff_ts": start + timedelta(seconds=30 * i + 600), "pu_zone": 161 if i % 3 else 236,
             "do_zone": 230, "trip_miles": 1.2, "fare": 11.0, "total_paid": 17.0, "cbd_fee": 0.75}
            for i in range(120)]
    rows += [dict(rows[0], pu_zone=162, pickup_ts=start + timedelta(minutes=20, seconds=i)) for i in range(60)]
    sink = producer.KafkaSink(config.KAFKA_BOOTSTRAP, topic)
    for _, batch, _ in producer.schedule(rows, timedelta(minutes=15)):
        sink.send(batch)
    sink.close()

    deadline = time.time() + 120
    while time.time() < deadline:
        q_raw.processAllAvailable()
        q_win.processAllAvailable()
        with pg.connect() as c, c.cursor() as cur:
            cur.execute("select coalesce(sum(rows_in), 0) from stream_batches")
            if cur.fetchone()[0] >= len(rows):
                break
        time.sleep(2)
    q_raw.stop()
    q_win.stop()

    # 3. everything arrived, was windowed, and the surge raised an alert
    with pg.connect() as c, c.cursor() as cur:
        cur.execute("select sum(rows_in) from stream_batches")
        assert cur.fetchone()[0] == len(rows)
        cur.execute("select sum(trips) from live_zone_window where window_start >= %s", (start,))
        assert cur.fetchone()[0] == len(rows)
        cur.execute("select zone_id, kind from alerts where window_start >= %s", (start,))
        alerts = cur.fetchall()
    assert (162, "surge") in alerts
