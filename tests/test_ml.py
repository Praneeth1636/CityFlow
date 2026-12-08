"""Forecast features, metrics and the anomaly baseline."""
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import pytest

from cityflow import config
from cityflow.ml import anomaly_baseline, forecast


def test_metrics_on_known_numbers(spark):
    df = spark.createDataFrame(pd.DataFrame({"target": [10.0, 20.0, 0.0, 5.0],
                                             "p": [12.0, 18.0, 1.0, 5.0]}))
    m = forecast.metrics(df, "p")
    assert m["mae"] == pytest.approx(1.25)
    assert m["rmse"] == pytest.approx(np.sqrt((4 + 4 + 1) / 4), abs=1e-4)
    assert m["wape"] == pytest.approx(5 / 35, abs=1e-4)
    assert m["mape_ge10"] == pytest.approx((0.2 + 0.1) / 2)  # only rows with >= 10 trips
    assert m["n"] == 4


@pytest.fixture
def tiny_gold(spark, lake):
    """Two zones, hourly, Jan 2024 + Jan 2025, with a weekly pattern."""
    hours = list(pd.date_range("2024-01-01", "2024-01-31 23:00", freq="h")) + \
        list(pd.date_range("2025-01-01", "2025-01-31 23:00", freq="h"))
    rows = [{"zone_id": z, "hour_ts": h, "service": "yellow",
             "trips": int(5 + (20 if z == 161 else 3) * (1 + np.sin(h.hour / 24 * 6.28)) + h.dayofweek)}
            for z in (161, 236) for h in hours]
    zh = pd.DataFrame(rows)
    zh.loc[(zh.zone_id == 236) & (zh.hour_ts.dt.hour == 4), "trips"] = 0  # sparse hours are dropped
    zh = zh[zh.trips > 0]
    spark.createDataFrame(zh).write.parquet(config.GOLD / "zone_hour")
    spark.createDataFrame(pd.DataFrame({"zone_id": [161, 236], "in_crz": [True, False]})) \
        .write.parquet(config.GOLD / "crz_zones")
    spark.createDataFrame(pd.DataFrame({"time": [h.strftime("%Y-%m-%dT%H:%M") for h in hours],
                                        "temperature_2m": 5.0, "precipitation": 0.0, "snowfall": 0.0})) \
        .write.parquet(config.BRONZE / "weather_hourly")
    spark.createDataFrame(pd.DataFrame({"hour_ts": hours, "subway_entries": 1000.0})) \
        .write.parquet(config.GOLD / "citywide_hour")
    return zh


@pytest.mark.parametrize("h", [1, 3])
def test_feature_frame_lags_are_exact_and_never_cross_the_data_gap(spark, tiny_gold, h, monkeypatch):
    monkeypatch.setattr(forecast, "FEATURES", forecast.FEATURES)
    df = forecast.build_frame(spark, h).toPandas()
    assert len(df) > 0
    # target is exactly h real hours after the origin (compare in UTC: across the
    # March daylight-saving switch, local clock time jumps 2 hours in 1)
    utc = lambda s: s.dt.tz_localize("America/New_York", nonexistent="shift_forward",  # noqa: E731
                                     ambiguous=False).dt.tz_convert("UTC")
    assert ((utc(df.target_ts) - utc(df.hour_ts)) == pd.Timedelta(hours=h)).all()
    # the 2-week lag reaches back within the same year (Jan 2024 vs Jan 2025 gap)
    assert (df.hour_ts.dt.year == df.target_ts.dt.year).all()
    assert df.hour_ts.min() >= pd.Timestamp("2024-01-15") - pd.Timedelta(hours=h)


def test_feature_frame_fills_missing_hours_with_zero(spark, tiny_gold):
    df = forecast.build_frame(spark, 1).toPandas()
    z = df[(df.zone_id == 236) & (df.target_ts.dt.hour == 4)]
    assert len(z) > 0 and (z.target == 0).all()


def test_seasonal_naive_feature_is_last_week(spark, tiny_gold):
    df = forecast.build_frame(spark, 1).toPandas()
    zh = tiny_gold.set_index(["zone_id", "hour_ts"]).trips
    row = df[df.zone_id == 161].iloc[100]
    assert row.y_week == zh.loc[(161, row.target_ts - pd.Timedelta(days=7))]


def test_feature_list_has_no_target_leakage():
    assert "target" not in forecast.FEATURES and "resid" not in forecast.FEATURES
    assert "y_week" in forecast.FEATURES  # the baseline value is known at forecast time


def test_anomaly_baseline_counts_empty_windows(spark, lake, monkeypatch):
    """A zone with 4 trips in one 15-min slot of ONE week must average 4/weeks, not 4."""
    monkeypatch.setattr(anomaly_baseline, "START", "2025-01-06")
    monkeypatch.setattr(anomaly_baseline, "END", "2025-02-03")  # 4 weeks
    t = pd.DataFrame({"service": "yellow", "pu_zone": 161,
                      "pickup_ts": [datetime(2025, 1, 6, 8, 1) + timedelta(minutes=i) for i in range(4)]})
    spark.createDataFrame(t).write.parquet(config.SILVER / "trips")
    anomaly_baseline.build(spark)
    b = pd.read_csv(config.EXPORT_DIR / "anomaly_baseline.csv")
    row = b[(b.zone_id == 161) & (b.hour == 8)].iloc[0]
    assert row.mean_15m == pytest.approx(4 / 16)  # 4 weeks x 4 slots
    assert row.std_15m >= 1.0                     # Poisson / minimum floor
    assert row.dow == 2                           # Monday in Spark's 1=Sunday convention


def test_forecast_split_dates_are_ordered():
    assert config.TRAIN_END < config.VALID_END < config.TEST_END


def test_weather_is_taken_at_t_and_subway_a_day_before(spark, tiny_gold):
    # encode each hour's position in the value, so the join offset can be read back
    hours = sorted(pd.to_datetime(tiny_gold.hour_ts.unique()))
    code = {h: float(i) for i, h in enumerate(hours)}
    spark.createDataFrame(pd.DataFrame({"time": [h.strftime("%Y-%m-%dT%H:%M") for h in hours],
                                        "temperature_2m": [code[h] for h in hours],
                                        "precipitation": 0.0, "snowfall": 0.0})) \
        .write.mode("overwrite").parquet(config.BRONZE / "weather_hourly")
    spark.createDataFrame(pd.DataFrame({"hour_ts": hours, "subway_entries": [code[h] for h in hours]})) \
        .write.mode("overwrite").parquet(config.GOLD / "citywide_hour")
    df = forecast.build_frame(spark, 3).toPandas()
    df = df[df.hour_ts.isin(code) & df.target_ts.isin(code)]          # hours this fixture covers
    assert len(df) > 0
    assert (df.temperature_2m == df.hour_ts.map(code)).all()          # observed at t, not the target
    prev = (df.hour_ts - pd.Timedelta(hours=24)).map(code)
    ok = prev.notna()
    assert ok.any() and (df.subway_t[ok] == prev[ok]).all()           # what MTA had published a day earlier
    assert not (df.temperature_2m == df.target_ts.map(code)).any()
