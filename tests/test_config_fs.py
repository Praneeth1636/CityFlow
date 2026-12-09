"""Locations, URI handling and the Hadoop-backed filesystem helpers."""
import importlib
import json

import pytest

from cityflow import config, fs
from cityflow.spark_utils import run_record_name, track_stage, write_run


@pytest.mark.parametrize("base,part,expected", [
    ("lake", "bronze", "lake/bronze"),
    ("lake/", "/bronze", "lake/bronze"),
    ("gs://bucket/lake", "silver", "gs://bucket/lake/silver"),
    ("hdfs:///cityflow", "gold", "hdfs:///cityflow/gold"),
])
def test_uri_joins_like_pathlib_for_every_scheme(base, part, expected):
    assert config.Uri(base) / part == expected
    assert isinstance(config.Uri(base) / part, config.Uri)


@pytest.mark.parametrize("uri,local", [
    ("/tmp/lake", True), ("lake", True), ("file:///tmp/lake", True),
    ("gs://b/lake", False), ("hdfs:///lake", False), ("s3a://b/lake", False),
])
def test_uri_knows_whether_it_is_local(uri, local):
    assert config.Uri(uri).is_local is local


@pytest.mark.parametrize("uri", ["file:///tmp/x", "file:/tmp/x", "/tmp/x"])
def test_file_uri_maps_back_to_a_local_path(uri):
    assert str(config.Uri(uri).local_path) == "/tmp/x"


def test_qualify_leaves_hadoop_style_file_uris_alone():
    assert fs.qualify("file:/tmp/a.csv") == "file:/tmp/a.csv"


def test_environment_variables_redirect_the_lake(monkeypatch):
    monkeypatch.setenv("CITYFLOW_LAKE_URI", "gs://nyu-bucket/lake")
    monkeypatch.setenv("CITYFLOW_RAW_URI", "gs://nyu-bucket/raw")
    try:
        c = importlib.reload(config)
        assert c.BRONZE == "gs://nyu-bucket/lake/bronze"
        assert c.META == "gs://nyu-bucket/lake/_meta"
        assert c.RAW == "gs://nyu-bucket/raw"
        assert not c.GOLD.is_local
    finally:
        monkeypatch.delenv("CITYFLOW_LAKE_URI")
        monkeypatch.delenv("CITYFLOW_RAW_URI")
        importlib.reload(config)


def test_study_windows_are_consistent():
    assert config.PRE_START < config.PRE_END <= config.POST_START < config.POST_END
    assert config.POST_START < config.CRZ_START_DATE < config.TRAIN_END < config.VALID_END
    assert config.FORECAST_HORIZONS == (1, 2, 3)


def test_to_local_converts_utc_instants_to_new_york_wall_time():
    import pandas as pd
    s = pd.Series(pd.to_datetime(["2025-01-10 23:00", "2025-06-10 22:00"]))  # naive UTC
    out = config.to_local(s)
    assert list(out.dt.hour) == [18, 18]  # EST (-5) in January, EDT (-4) in June


def test_qualify_makes_local_paths_absolute_uris(tmp_path):
    assert fs.qualify(str(tmp_path)).startswith("file:/")
    assert fs.qualify("gs://b/x") == "gs://b/x"


def test_basename_of_any_uri():
    assert fs.basename("gs://b/raw/yellow_tripdata_2025-01.parquet") == "yellow_tripdata_2025-01.parquet"
    assert fs.basename("/x/y/dir/") == "dir"


def test_text_round_trip_exists_and_glob(spark, tmp_path):
    target = str(tmp_path / "meta" / "a.json")
    assert not fs.exists(spark, target)
    fs.write_text(spark, target, '{"é": 1}')
    assert fs.exists(spark, target)
    assert json.loads(fs.read_text(spark, target)) == {"é": 1}
    fs.write_text(spark, str(tmp_path / "meta" / "b.json"), "{}")
    (tmp_path / "meta" / "c.txt").write_text("x")
    found = fs.glob(spark, str(tmp_path / "meta" / "*.json"))
    assert [fs.basename(f) for f in found] == ["a.json", "b.json"]


def test_glob_with_no_match_is_empty(spark, tmp_path):
    assert fs.glob(spark, str(tmp_path / "nothing*.parquet")) == []


def test_write_text_overwrites(spark, tmp_path):
    target = str(tmp_path / "x.txt")
    fs.write_text(spark, target, "first")
    fs.write_text(spark, target, "second")
    assert fs.read_text(spark, target) == "second"


def test_run_record_names_sort_by_time_and_are_safe():
    a = run_record_name({"stage": "silver.trips", "started_at": "2026-12-01T10:00:00.1+00:00"})
    b = run_record_name({"stage": "gold/zone hour", "started_at": "2026-12-01T10:00:01.0+00:00"})
    assert a < b and "/" not in b and " " not in b


def test_track_stage_records_success_and_failure(lake):
    with track_stage("unit.ok") as m:
        m["rows_out"] = 5
    with pytest.raises(ValueError), track_stage("unit.fail"):
        raise ValueError("boom")
    runs = sorted((config.META.local_path / "runs").glob("*.json"))
    recs = {json.loads(p.read_text())["stage"]: json.loads(p.read_text()) for p in runs}
    assert recs["unit.ok"]["status"] == "success" and recs["unit.ok"]["rows_out"] == 5
    assert recs["unit.fail"]["status"] == "failed" and "boom" in recs["unit.fail"]["error"]
    assert recs["unit.ok"]["seconds"] >= 0


def test_write_run_goes_to_lake_meta(lake):
    where = write_run({"stage": "x", "started_at": "2026-01-01T00:00:00+00:00"})
    assert where.startswith(str(config.META.local_path))


def test_monthly_weather_pulls_get_distinct_file_names():
    from cityflow.ingest.download import weather_name
    names = {weather_name(f"2025-{m:02d}-01", f"2025-{m + 1:02d}-01") for m in range(1, 7)}
    assert len(names) == 6


def test_windows_follow_the_latest_month(monkeypatch):
    import importlib

    from cityflow import config as c
    monkeypatch.setenv("CITYFLOW_LATEST_MONTH", "2025-12")
    c = importlib.reload(c)
    try:
        assert (c.PRE_END, c.POST_END) == ("2025-01-01", "2026-01-01")
        assert (c.TRAIN_END, c.VALID_END, c.TEST_END) == ("2025-11-01", "2025-12-01", "2026-01-01")
    finally:
        monkeypatch.delenv("CITYFLOW_LATEST_MONTH")
        importlib.reload(c)


def test_a_monthly_download_also_fetches_the_same_month_a_year_earlier(monkeypatch):
    from cityflow.ingest import download
    pulled = []
    monkeypatch.setattr(download, "month_pull", lambda m, t, r: pulled.append(m))
    monkeypatch.setattr(download, "reference", lambda: None)
    monkeypatch.setattr("sys.argv", ["download", "--month", "2025-08", "--trips"])
    download.main()
    assert pulled == ["2025-08", "2024-08"]
    pulled.clear()
    monkeypatch.setattr("sys.argv", ["download", "--month", "2025-08", "--trips", "--no-prior-year"])
    download.main()
    assert pulled == ["2025-08"]
    assert download.prior_year_month("2026-01") == "2025-01"
