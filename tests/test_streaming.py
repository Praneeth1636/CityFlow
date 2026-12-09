"""Replay producer, anomaly scoring and the Structured Streaming job."""
import json
import time
from datetime import datetime, timedelta

import pandas as pd
import pytest

from cityflow import config
from cityflow.streaming import producer, stream_job
from cityflow.streaming.stream_job import Writer


def _rows(n=50, start=datetime(2025, 6, 9, 8, 0), every_s=60, zone=161):
    return [{"service": "yellow", "pickup_ts": start + timedelta(seconds=i * every_s),
             "dropoff_ts": start + timedelta(seconds=i * every_s + 600), "pu_zone": zone,
             "do_zone": 230, "trip_miles": 1.5, "fare": 12.0, "total_paid": 18.0, "cbd_fee": 0.75}
            for i in range(n)]


# ---------------------------------------------------------------- producer
def test_schedule_delivers_every_event_exactly_once_in_order():
    rows = _rows(200)[::-1]  # out of order on purpose
    ticks = list(producer.schedule(rows, timedelta(minutes=10)))
    ids = [e["trip_id"] for _, b, _ in ticks for e in b]
    assert sorted(ids) == list(range(200))
    pickups = [e["pickup_ts"] for _, b, _ in ticks for e in b]
    assert pickups == sorted(pickups)


def test_schedule_releases_trips_by_simulated_time():
    ticks = list(producer.schedule(_rows(60), timedelta(minutes=10)))
    assert [len(b) for _, b, _ in ticks][:3] == [10, 10, 10]


def test_late_events_arrive_10_to_40_minutes_after_their_slot():
    ticks = list(producer.schedule(_rows(500), timedelta(minutes=1), late_fraction=0.2, seed=1))
    late = sum(n for *_, n in ticks)
    assert 60 < late < 140
    delivered = {e["trip_id"]: t for t, b, _ in ticks for e in b}
    assert len(delivered) == 500
    for t, b, _ in ticks:
        for e in b:
            lag = t - datetime.strptime(e["pickup_ts"], "%Y-%m-%d %H:%M:%S")
            assert lag <= timedelta(minutes=42)


def test_schedule_of_nothing_yields_nothing():
    assert list(producer.schedule([], timedelta(minutes=1))) == []


def test_event_json_shape():
    e = producer.to_event(_rows(1)[0], 7)
    assert e["trip_id"] == 7 and e["pickup_ts"] == "2025-06-09 08:00:00"
    assert set(e) == {"trip_id", "service", "pickup_ts", "dropoff_ts", "pu_zone", "do_zone",
                      "trip_miles", "fare", "total_paid", "cbd_fee"}
    json.dumps(e)


def test_file_sink_writes_complete_files_only(tmp_path):
    sink = producer.FileSink(str(tmp_path / "in"))
    sink.send([{"a": 1}, {"a": 2}])
    sink.send([])  # empty ticks write nothing
    sink.send([{"a": 3}])
    files = sorted((tmp_path / "in").glob("part-*.json"))
    assert len(files) == 2 and not list((tmp_path / "in").glob(".part-*"))
    assert [json.loads(line)["a"] for line in files[0].read_text().splitlines()] == [1, 2]


def test_load_trips_replays_new_york_local_time(spark, lake):
    df = pd.DataFrame(_rows(5, start=datetime(2025, 6, 9, 23, 58)))
    sdf = spark.createDataFrame(df.drop(columns="service")).withColumnRenamed("pu_zone", "pu_zone")
    out = config.SILVER / "trips" / "service=yellow" / "year_month=2025-06"
    sdf.write.parquet(out)  # Spark stores UTC instants
    rows = producer.load_trips("2025-06-09", 1, ["yellow"])
    assert len(rows) == 2  # 23:58 and 23:59; the rest fall on 10 June
    assert rows[0]["pickup_ts"].hour == 23 and rows[0]["service"] == "yellow"


# ---------------------------------------------------------------- scoring
def _baseline():
    rows = [{"zone_id": z, "dow": d, "hour": h, "mean_15m": 10.0, "std_15m": 3.0}
            for z in (161, 162) for d in range(1, 8) for h in range(24)]
    return pd.DataFrame(rows)


def _windows(spark, counts, start=datetime(2025, 6, 9, 8, 0)):  # a Monday
    pdf = pd.DataFrame([{"zone_id": z, "window_start": start, "window_end": start + timedelta(minutes=15),
                         "trips": n, "avg_fare": 12.0} for z, n in counts.items()])
    return spark.createDataFrame(pdf)


def _read_out(lake, table):
    files = sorted((config.LAKE_DIR / "stream_out" / table).glob("*.csv"))
    return pd.concat(pd.read_csv(f) for f in files) if files else pd.DataFrame()


def test_window_scores_against_baseline_and_flags_a_surge(spark, lake):
    w = Writer("files", _baseline())
    w.window_batch(_windows(spark, {161: 60, 162: 10}), 0)
    out = _read_out(lake, "live_zone_window").set_index("zone_id")
    assert out.loc[162, "z_score"] < out.loc[161, "z_score"]
    alerts = _read_out(lake, "alerts")
    assert list(alerts.zone_id) == [161] and list(alerts.kind) == ["surge"]


def test_citywide_busyness_comes_from_complete_windows(spark, lake):
    w = Writer("files", _baseline())
    w.window_batch(_windows(spark, {161: 15, 162: 15}), 0)   # whole city 1.5x busier
    assert w.level == 1.0                                     # 08:00 window still open
    later = datetime(2025, 6, 9, 8, 45)                       # pushes 08:00 past the watermark
    w.window_batch(_windows(spark, {161: 15, 162: 15}, start=later), 1)
    assert w.level == pytest.approx(1.5)
    out = _read_out(lake, "live_zone_window")
    assert out[out.window_start == str(later)].expected.iloc[0] == pytest.approx(15.0)
    assert _read_out(lake, "alerts").empty


def test_half_filled_windows_do_not_inflate_surges(spark, lake):
    # A window that has only just opened has few trips everywhere; it must not
    # drag the busyness factor down and make a normal zone look like a surge.
    w = Writer("files", _baseline())
    w.window_batch(_windows(spark, {161: 2, 162: 2}), 0)
    w.window_batch(_windows(spark, {161: 21, 162: 2}), 1)     # 161 normal-ish, 162 still filling
    assert w.level == 1.0
    assert _read_out(lake, "alerts").empty


def test_small_surges_are_ignored(spark, lake):
    base = _baseline().assign(mean_15m=1.0, std_15m=1.0)
    w = Writer("files", base)
    w.window_batch(_windows(spark, {161: 12, 162: 1}), 0)  # huge z but under 20 trips
    assert _read_out(lake, "alerts").empty


def test_drops_are_only_called_on_final_windows(spark, lake):
    base = _baseline().assign(mean_15m=40.0, std_15m=3.0)
    w = Writer("files", base)
    w.window_batch(_windows(spark, {161: 5, 162: 40}), 0)
    assert _read_out(lake, "alerts").empty                    # 08:00 not final yet
    w.window_batch(_windows(spark, {161: 22, 162: 22}, start=datetime(2025, 6, 9, 8, 45)), 1)
    alerts = _read_out(lake, "alerts")
    assert list(alerts.kind) == ["drop"] and list(alerts.zone_id) == [161]
    assert alerts.window_start.iloc[0] == "2025-06-09 08:00:00"


def test_a_zone_with_no_trips_at_all_can_raise_a_drop(spark, lake):
    # Spark emits no row for a zone with zero trips; the final check must still see it.
    base = _baseline().assign(mean_15m=40.0, std_15m=3.0)
    w = Writer("files", base)
    w.window_batch(_windows(spark, {162: 60}), 0)             # 161 silent
    w.window_batch(_windows(spark, {161: 30, 162: 30}, start=datetime(2025, 6, 9, 8, 45)), 1)
    drops = _read_out(lake, "alerts").query("kind == 'drop'")
    assert list(drops.zone_id) == [161] and drops.trips.iloc[0] == 0


def test_raw_batch_counts_late_events(spark, lake):
    w = Writer("files", _baseline())
    ev = lambda ts: spark.createDataFrame(pd.DataFrame({"event_ts": pd.to_datetime(ts)}))  # noqa: E731
    w.raw_batch(ev(["2025-06-09 09:00:00", "2025-06-09 09:05:00"]), 0)
    w.raw_batch(ev(["2025-06-09 08:30:00", "2025-06-09 09:10:00"]), 1)  # 08:30 is 35 min behind
    b = _read_out(lake, "stream_batches").sort_values("batch_id")
    assert list(b.rows_in) == [2, 2] and list(b.late_rows) == [0, 1]


def test_weekday_mapping_matches_spark(spark):
    from pyspark.sql import functions as F
    ts = pd.Series(pd.date_range("2025-06-01", periods=7, freq="D"))
    ours = ((ts.dt.dayofweek + 1) % 7 + 1).tolist()
    sp = [r[0] for r in spark.createDataFrame(pd.DataFrame({"t": ts})).select(F.dayofweek("t")).collect()]
    assert ours == sp


# ---------------------------------------------------------------- end to end (file source)
def test_structured_streaming_end_to_end_with_file_source(spark, lake):
    src = config.LAKE_DIR / "stream_in"
    sink = producer.FileSink(str(src))
    for _, batch, _ in producer.schedule(_rows(120, every_s=30) + _rows(40, zone=162),
                                         timedelta(minutes=15)):
        sink.send(batch)
    w = Writer("files", _baseline())
    events = stream_job.read_source(spark, "files", str(src))
    q_raw, q_win = stream_job.start_queries(events, w, str(config.LAKE_DIR / "_ck"), "1 second")
    deadline = time.time() + 60
    while time.time() < deadline:
        q_win.processAllAvailable()
        q_raw.processAllAvailable()
        if not _read_out(lake, "stream_batches").empty:
            break
    q_raw.stop()
    q_win.stop()
    batches = _read_out(lake, "stream_batches")
    assert batches.rows_in.sum() == 160
    windows = _read_out(lake, "live_zone_window")
    final = windows.sort_values("trips").drop_duplicates(["zone_id", "window_start"], keep="last")
    assert final.trips.sum() == 160
    assert set(final.zone_id) == {161, 162}


def test_a_late_update_never_reopens_a_closed_window(spark, lake):
    # Spark can still send an update for a window after we have closed it; it must
    # not come back as a new, nearly empty window full of "drops".
    base = _baseline().assign(mean_15m=40.0, std_15m=3.0)
    w = Writer("files", base)
    w.window_batch(_windows(spark, {161: 40, 162: 40}), 0)
    w.window_batch(_windows(spark, {161: 40, 162: 40}, start=datetime(2025, 6, 9, 8, 45)), 1)
    w.window_batch(_windows(spark, {161: 41}), 2)            # late update for 08:00
    w.window_batch(_windows(spark, {161: 40, 162: 40}, start=datetime(2025, 6, 9, 9, 30)), 3)
    assert _read_out(lake, "alerts").empty


def test_kafka_is_read_from_the_start_of_the_topic_by_default():
    # a stream started after the producer must still see the replay from midnight
    import inspect
    assert inspect.signature(stream_job.read_source).parameters["starting_offsets"].default == "earliest"
