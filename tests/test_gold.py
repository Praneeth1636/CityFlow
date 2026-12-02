"""Gold tables: toll-zone inference and business aggregates on the built lake."""
from datetime import datetime

import pandas as pd
import pytest

from cityflow.batch import gold


@pytest.fixture
def zones_bronze(spark, lake, monkeypatch):
    spark.createDataFrame(pd.DataFrame({
        "LocationID": [161, 236, 12, 232, 132], "Borough": ["Manhattan"] * 4 + ["Queens"],
        "Zone": ["Midtown Center", "Upper East Side North", "Battery Park",
                 "Two Bridges/Seward Park", "JFK Airport"],
        "service_zone": ["Yellow Zone"] * 4 + ["Airports"],
    })).write.parquet(str(gold.config.BRONZE / "taxi_zones"))


def _intra(zone, n, fee, when=datetime(2025, 2, 1, 9)):
    return [{"pickup_ts": when, "pu_zone": zone, "do_zone": zone, "cbd_fee": fee}] * n


def _crz(spark, rows):
    out = gold.derive_crz_zones(spark, spark.createDataFrame(pd.DataFrame(rows))).toPandas()
    return out.set_index("zone_id")


def test_zone_is_inside_when_most_intra_zone_trips_paid_the_fee(spark, zones_bronze):
    z = _crz(spark, _intra(161, 60, 0.75) + _intra(236, 60, 0.0))
    assert z.loc[161, "in_crz_by_fee"] and not z.loc[236, "in_crz_by_fee"]
    assert z.loc[161, "fee_share"] == pytest.approx(1.0)


def test_low_volume_zone_is_not_classified_by_fee(spark, zones_bronze):
    z = _crz(spark, _intra(161, 20, 0.75))  # under the 50-trip minimum
    assert not z.loc[161, "in_crz_by_fee"]


def test_pre_toll_trips_are_ignored(spark, zones_bronze):
    z = _crz(spark, _intra(161, 80, 0.75, when=datetime(2024, 12, 20, 9)))
    assert not z.loc[161, "in_crz_by_fee"]


def test_zones_outside_manhattan_never_count(spark, zones_bronze):
    z = _crz(spark, _intra(132, 80, 1.50))  # JFK trips may pay when they cross the zone
    assert not z.loc[132, "in_crz"]


def test_documented_manual_overrides_are_inside(spark, zones_bronze):
    z = _crz(spark, _intra(161, 60, 0.75))
    assert gold.CRZ_MANUAL_INSIDE == {12, 232}
    assert z.loc[12, "in_crz"] and z.loc[232, "in_crz"]
    assert not z.loc[12, "in_crz_by_fee"]


# ---------------------------------------------------------------- built lake
@pytest.fixture
def g(built_lake):
    e = built_lake["export"]
    return {n: pd.read_csv(e / f"{n}.csv") for n in gold.EXPORT_TABLES}


def test_every_export_table_is_written(g):
    for name, df in g.items():
        assert len(df) > 0, name


def test_synthetic_toll_zone_is_recovered(g):
    crz = g["crz_zones"].set_index("zone_id")
    assert crz.loc[161, "in_crz"] and crz.loc[162, "in_crz"]
    assert not crz.loc[236, "in_crz"] and not crz.loc[7, "in_crz"]


def test_zone_day_pickups_add_up_to_silver(g, built_lake, spark):
    t = spark.read.parquet(str(built_lake["root"] / "silver" / "trips"))
    assert g["zone_day"].pickups.sum() == t.count()


def test_segments_cover_every_trip_once(g):
    sh = g["segment_hour"]
    assert set(sh.segment) <= {"within_crz", "crosses_crz_boundary", "manhattan_outside_crz",
                               "outside_manhattan"}
    assert sh.trips.sum() == g["zone_day"].pickups.sum()


def test_flows_partition_trips(g):
    assert set(g["flow_day"].flow) <= {"into_crz", "out_of_crz", "within_crz", "not_touching_crz"}
    assert g["flow_day"].trips.sum() == g["zone_day"].pickups.sum()


def test_citywide_hour_joins_weather_and_subway(g):
    cw = g["citywide_hour"]
    assert cw.temperature_2m.notna().mean() > 0.95
    assert cw.subway_entries.notna().mean() > 0.95


def test_station_day_flags_toll_zone_stations(g):
    sd = g["station_day"]
    flagged = dict(zip(sd.station_complex_id.astype(str), sd.in_crz))
    assert flagged["611"] and flagged["610"] and not flagged["461"] and not flagged["1"]


def test_hour_profile_uses_monday_zero_and_full_week(g):
    hp = g["hour_profile"]
    assert set(hp.dow) <= set(range(7)) and set(hp.hour) <= set(range(24))
    assert hp.trips.min() > 0


def test_top_zones_are_sorted_and_named(g):
    tz = g["top_zones"]
    assert list(tz.total) == sorted(tz.total, reverse=True)
    assert tz.zone.notna().all()
    assert (tz.total == tz.yellow + tz.green).all()


def test_export_writes_run_log_and_quality(built_lake):
    e = built_lake["export"]
    runs = (e / "_pipeline_runs.jsonl").read_text().strip().splitlines()
    stages = {__import__("json").loads(r)["stage"] for r in runs}
    assert {"bronze.yellow", "silver.trips", "gold.zone_day"} <= stages
    assert (e / "pipeline_quality.json").exists()
