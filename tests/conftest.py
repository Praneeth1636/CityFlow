"""Shared fixtures: one local Spark session and a throw-away lake per test."""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))
os.environ.setdefault("PYARROW_IGNORE_TIMEZONE", "1")

from cityflow import config  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").appName("cityflow-tests")
         .config("spark.sql.session.timeZone", "America/New_York")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.adaptive.enabled", "false")
         .config("spark.driver.memory", "2g")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture
def lake(tmp_path, monkeypatch):
    """Point every CityFlow location at a fresh temporary folder."""
    root = tmp_path / "lake"
    export = root / "gold"
    paths = {
        "RAW": config.Uri(str(tmp_path / "raw")),
        "LAKE": config.Uri(str(root)),
        "BRONZE": config.Uri(str(root / "bronze")),
        "SILVER": config.Uri(str(root / "silver")),
        "GOLD": config.Uri(str(root / "gold")),
        "META": config.Uri(str(root / "_meta")),
        "MODELS": config.Uri(str(root / "models")),
        "REFERENCE": config.Uri(str(root / "reference")),
        "EXPORT": config.Uri(str(export)),
    }
    for k, v in paths.items():
        monkeypatch.setattr(config, k, v)
    monkeypatch.setattr(config, "RAW_DIR", tmp_path / "raw")
    monkeypatch.setattr(config, "LAKE_DIR", root)
    monkeypatch.setattr(config, "EXPORT_DIR", export)
    monkeypatch.setattr(config, "REPORTS", tmp_path / "reports")
    monkeypatch.setattr(config, "FIGURES", tmp_path / "reports" / "figures")
    config.ensure_dirs()
    return tmp_path


@pytest.fixture(scope="session")
def built_lake(tmp_path_factory, spark):
    """Run Bronze -> Silver -> Gold -> export once on synthetic data and share it.

    Read-only for the tests that use it; tests that write use `lake` instead.
    """
    import synth

    from cityflow import fs
    from cityflow.batch import bronze, export, gold, silver

    base = tmp_path_factory.mktemp("built")
    mp = pytest.MonkeyPatch()
    root = base / "lake"
    for k, sub in {"LAKE": "", "BRONZE": "bronze", "SILVER": "silver", "GOLD": "gold",
                   "META": "_meta", "MODELS": "models", "REFERENCE": "reference",
                   "EXPORT": "gold"}.items():
        mp.setattr(config, k, config.Uri(str(root / sub) if sub else str(root)))
    mp.setattr(config, "RAW", config.Uri(str(base / "raw")))
    mp.setattr(config, "RAW_DIR", base / "raw")
    mp.setattr(config, "LAKE_DIR", root)
    mp.setattr(config, "EXPORT_DIR", root / "gold")
    mp.setattr(config, "REPORTS", base / "reports")
    config.ensure_dirs()
    synth.write_raw(base / "raw")
    ref = root / "reference"
    ref.mkdir(parents=True, exist_ok=True)
    synth.STATIONS[["station_complex_id", "station_complex", "lat", "lon", "zone_id"]].to_csv(
        ref / "station_zone.csv", index=False)

    files = fs.glob(spark, config.RAW / "*_tripdata_*.parquet")
    bronze.land_trip_files(spark, files)
    bronze.land_reference_files(spark)
    silver.build_silver(spark)
    gold.build_gold(spark)
    export.export_all(spark)
    yield {"base": base, "root": root, "export": root / "gold", "mp": mp}
    mp.undo()
