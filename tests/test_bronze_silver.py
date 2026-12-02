"""Bronze landing (schema drift, lineage) and Silver conformance + quality rules."""
import json
from datetime import datetime

import pandas as pd
import pytest
import synth
from pyspark.sql import functions as F

from cityflow import config, fs
from cityflow.batch import bronze, silver


# ---------------------------------------------------------------- bronze
def test_group_trip_files_by_service_and_month():
    files = ["gs://b/raw/yellow_tripdata_2025-01.parquet", "gs://b/raw/yellow_tripdata_2024-01.parquet",
             "/r/fhvhv_tripdata_2025-01.parquet", "/r/green_tripdata_2024-06.parquet",
             "/r/fhv_tripdata_2024-01.parquet", "/r/notes.txt"]
    g = bronze.group_trip_files(files)
    assert list(g) == ["fhvhv", "green", "yellow"]
    assert [ym for ym, _ in g["yellow"]] == ["2024-01", "2025-01"]
    assert "fhv" not in g  # plain FHV (non high-volume) is out of scope


def test_parse_open_meteo_skips_header_block_and_strips_units():
    df = bronze.parse_open_meteo(synth.weather_csv(years=(2024,)))
    assert list(df.columns[:4]) == ["time", "temperature_2m", "precipitation", "rain"]
    assert len(df) == 31 * 24
    assert df.time.iloc[0] == "2024-01-01T00:00"


def test_parse_open_meteo_without_time_header_fails_loudly():
    with pytest.raises(StopIteration):
        bronze.parse_open_meteo("a,b\n1,2\n")


def test_normalise_lowercases_and_casts(spark):
    pdf = synth.yellow(2024, n=20)
    df = bronze._normalise(spark.createDataFrame(pdf))
    types = dict(df.dtypes)
    assert "pulocationid" in types and "PULocationID" not in types
    assert types["passenger_count"] == "double"      # int64 in 2024 files
    assert types["pulocationid"] == "int"
    assert types["airport_fee"] == "double"           # Airport_fee -> airport_fee
    assert types["tpep_pickup_datetime"] == "timestamp"


def test_land_trip_files_unions_schema_drift_and_adds_lineage(spark, lake):
    raw = synth.write_raw(lake / "raw")
    files = fs.glob(spark, str(raw / "*_tripdata_*.parquet"))
    bronze.land_trip_files(spark, files)
    y = spark.read.parquet(config.BRONZE / "trips_yellow")
    assert y.count() == 2 * 1200
    assert {r.year_month for r in y.select("year_month").distinct().collect()} == {"2024-01", "2025-01"}
    # 2024 files have no cbd_congestion_fee: the union keeps it as null there
    fee24 = y.where("year_month = '2024-01'").agg(F.count("cbd_congestion_fee")).first()[0]
    assert fee24 == 0
    assert y.where("year_month = '2025-01'").where("cbd_congestion_fee > 0").count() > 0
    assert set(r._source_file for r in y.select("_source_file").distinct().collect()) == {
        "yellow_tripdata_2024-01.parquet", "yellow_tripdata_2025-01.parquet"}


def test_reland_one_month_overwrites_only_that_partition(spark, lake):
    raw = synth.write_raw(lake / "raw")
    files = fs.glob(spark, str(raw / "yellow_tripdata_*.parquet"))
    bronze.land_trip_files(spark, files)
    bronze.land_trip_files(spark, [f for f in files if "2025-01" in f])
    y = spark.read.parquet(config.BRONZE / "trips_yellow")
    assert y.groupBy("year_month").count().count() == 2 and y.count() == 2400


def test_land_reference_files(spark, lake):
    synth.write_raw(lake / "raw")
    bronze.land_reference_files(spark)
    w = spark.read.parquet(config.BRONZE / "weather_hourly")
    assert w.count() == 2 * 31 * 24 and "temperature_2m" in w.columns
    assert spark.read.parquet(config.BRONZE / "taxi_zones").count() == len(synth.ZONES)
    assert spark.read.parquet(config.BRONZE / "subway_daily_station").count() == 2 * 31 * 4
    assert spark.read.parquet(config.BRONZE / "subway_hourly_borough").count() == 2 * 31 * 24 * 2


# ---------------------------------------------------------------- silver
def _trip(**kw):
    base = dict(pickup_ts=datetime(2025, 3, 3, 8, 0), dropoff_ts=datetime(2025, 3, 3, 8, 20),
                pu_zone=161, do_zone=230, trip_miles=2.0, fare=15.0, year_month="2025-03")
    base.update(kw)
    base["trip_minutes"] = (base["dropoff_ts"] - base["pickup_ts"]).total_seconds() / 60
    base["speed_mph"] = base["trip_miles"] / (base["trip_minutes"] / 60) if base["trip_minutes"] else None
    return base


BAD_CASES = {
    "pickup_outside_file_month": _trip(pickup_ts=datetime(2025, 2, 28, 23, 50), dropoff_ts=datetime(2025, 3, 1, 0, 10)),
    "null_or_unknown_zone": _trip(pu_zone=264),
    "bad_duration": _trip(dropoff_ts=datetime(2025, 3, 3, 8, 0, 30)),
    "bad_distance": _trip(trip_miles=0.0),
    "impossible_speed": _trip(trip_miles=40.0, dropoff_ts=datetime(2025, 3, 3, 8, 10)),
    "bad_fare": _trip(fare=-5.0),
}


def _flags(spark, rows):
    df = spark.createDataFrame(pd.DataFrame(rows))
    rules = silver.quality_rules(df)
    return [{k: bool(r[k]) if r[k] is not None else True for k in rules}
            for r in df.select(*[c.alias(k) for k, c in rules.items()]).collect()]


def test_a_clean_trip_breaks_no_rule(spark):
    assert not any(_flags(spark, [_trip()])[0].values())


@pytest.mark.parametrize("rule", sorted(BAD_CASES))
def test_each_rule_catches_its_own_bad_row(spark, rule):
    flags = _flags(spark, [BAD_CASES[rule]])[0]
    assert flags[rule], f"{rule} should flag this row"


@pytest.mark.parametrize("extra,rule", [
    ({"trip_miles": 150.0, "dropoff_ts": datetime(2025, 3, 3, 10, 30)}, "bad_distance"),
    ({"dropoff_ts": datetime(2025, 3, 3, 11, 30)}, "bad_duration"),  # 210 minutes
    ({"fare": 2000.0}, "bad_fare"),
    ({"do_zone": 0}, "null_or_unknown_zone"),
])
def test_upper_bounds(spark, extra, rule):
    assert _flags(spark, [_trip(**extra)])[0][rule]


def test_conform_taxi_maps_yellow_and_green_columns(spark):
    for service, maker in (("yellow", synth.yellow), ("green", synth.green)):
        b = bronze._normalise(spark.createDataFrame(maker(2025, n=10))).withColumn(
            "year_month", F.lit("2025-01"))
        out = silver.conform_taxi(b, service)
        assert out.columns[:6] == ["service", "company", "pickup_ts", "dropoff_ts", "pu_zone", "do_zone"]
        row = out.first()
        assert row.service == service and row.company == f"{service.capitalize()} taxi"
        assert row.cbd_fee == pytest.approx(0.75) or row.cbd_fee == 0.0


def test_conform_taxi_fills_missing_cbd_fee_with_zero(spark):
    b = bronze._normalise(spark.createDataFrame(synth.yellow(2024, n=5))).withColumn(
        "year_month", F.lit("2024-01"))
    assert {r.cbd_fee for r in silver.conform_taxi(b, "yellow").collect()} == {0.0}


def test_conform_fhvhv_names_companies_and_totals_fees(spark):
    pdf = synth.fhvhv(2025, n=10)
    b = bronze._normalise(spark.createDataFrame(pdf)).withColumn("year_month", F.lit("2025-01"))
    out = silver.conform_fhvhv(b).toPandas()
    assert set(out.company) <= {"Uber", "Lyft"}
    expected = (pdf.base_passenger_fare + pdf.tolls + pdf.bcf + pdf.sales_tax
                + pdf.congestion_surcharge + pdf.airport_fee + pdf.cbd_congestion_fee + pdf.tips)
    assert out.total_paid.round(6).tolist() == expected.round(6).tolist()
    assert out.passenger_count.isna().all()


def test_merge_quality_replaces_only_reprocessed_months():
    old = [{"service": "yellow", "year_month": "2024-01", "rows_in": 1},
           {"service": "yellow", "year_month": "2024-02", "rows_in": 2}]
    new = [{"service": "yellow", "year_month": "2024-02", "rows_in": 20}]
    merged = silver.merge_quality(old, new)
    assert [(r["year_month"], r["rows_in"]) for r in merged] == [("2024-01", 1), ("2024-02", 20)]


def test_built_lake_silver_drops_exactly_the_planted_bad_rows(built_lake, spark):
    q = json.loads((built_lake["export"] / "pipeline_quality.json").read_text())
    yellow = {r["year_month"]: r for r in q if r["service"] == "yellow"}
    # four planted bad rows per yellow file (+ any synthetic speed outliers)
    for ym in ("2024-01", "2025-01"):
        assert yellow[ym]["rows_rejected"] >= 4
        assert yellow[ym]["bad_fare"] >= 1 and yellow[ym]["null_or_unknown_zone"] >= 1
    t = spark.read.parquet(config.Uri(str(built_lake["root"] / "silver" / "trips")))
    assert t.where("fare < 0 or pu_zone > 263 or trip_miles <= 0").count() == 0
    assert {r.service for r in t.select("service").distinct().collect()} == {"yellow", "green", "fhvhv"}
