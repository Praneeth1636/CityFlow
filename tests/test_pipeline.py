"""Unit tests for the transformation rules (run: make test)."""
from datetime import datetime

import pandas as pd
import pytest
from pyspark.sql import SparkSession, functions as F

from cityflow.batch.silver import quality_rules
from cityflow.batch import gold


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.sql.session.timeZone", "America/New_York").getOrCreate())
    yield s
    s.stop()


def _trip(**kw):
    base = dict(pickup_ts=datetime(2025, 3, 3, 8, 0), dropoff_ts=datetime(2025, 3, 3, 8, 20),
                pu_zone=161, do_zone=230, trip_miles=2.0, fare=15.0, year_month="2025-03")
    base.update(kw)
    base["trip_minutes"] = (base["dropoff_ts"] - base["pickup_ts"]).total_seconds() / 60
    base["speed_mph"] = base["trip_miles"] / (base["trip_minutes"] / 60) if base["trip_minutes"] else None
    return base


def test_quality_rules_flag_the_right_rows(spark):
    rows = [
        _trip(),                                                    # good
        _trip(pickup_ts=datetime(2025, 2, 28, 23, 50),
              dropoff_ts=datetime(2025, 3, 1, 0, 10)),               # wrong month
        _trip(pu_zone=264),                                          # unknown zone
        _trip(dropoff_ts=datetime(2025, 3, 3, 8, 0, 30)),            # 30-second trip
        _trip(trip_miles=0.0),                                       # zero distance
        _trip(trip_miles=40.0, dropoff_ts=datetime(2025, 3, 3, 8, 10)),  # 240 mph
        _trip(fare=-5.0),                                            # negative fare
    ]
    df = spark.createDataFrame(pd.DataFrame(rows))
    rules = quality_rules(df)
    bad = F.lit(False)
    for c in rules.values():
        bad = bad | F.coalesce(c, F.lit(True))
    flags = [r["bad"] for r in df.select(bad.alias("bad")).collect()]
    assert flags == [False, True, True, True, True, True, True]


def test_crz_zone_inferred_from_fees(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(gold.config, "BRONZE", tmp_path)
    spark.createDataFrame(pd.DataFrame({
        "LocationID": [161, 236], "Borough": ["Manhattan", "Manhattan"],
        "Zone": ["Midtown Center", "Upper East Side North"], "service_zone": ["Yellow Zone"] * 2,
    })).write.parquet(str(tmp_path / "taxi_zones"))
    t = pd.DataFrame({
        "pickup_ts": [datetime(2025, 2, 1, 9)] * 120,
        "pu_zone": [161] * 60 + [236] * 60, "do_zone": [161] * 60 + [236] * 60,
        "cbd_fee": [0.75] * 60 + [0.0] * 60,
    })
    out = gold.derive_crz_zones(spark, spark.createDataFrame(t)).toPandas().set_index("zone_id")
    assert bool(out.loc[161, "in_crz"]) and not bool(out.loc[236, "in_crz"])


def test_weekday_mapping_matches_spark(spark):
    # stream_job converts pandas weekday to Spark's dayofweek (1 = Sunday)
    ts = pd.Series(pd.date_range("2025-06-01", periods=7, freq="D"))
    ours = ((ts.dt.dayofweek + 1) % 7 + 1).tolist()
    sp = [r[0] for r in spark.createDataFrame(pd.DataFrame({"t": ts})).select(F.dayofweek("t")).collect()]
    assert ours == sp
