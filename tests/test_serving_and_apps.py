"""PostgreSQL serving, dashboard and downloader."""
import json
from pathlib import Path

import pandas as pd
import pytest

from cityflow import config
from cityflow.ingest import download

ROOT = Path(__file__).resolve().parents[1]


def _pg_available():
    try:
        import psycopg2
        psycopg2.connect(config.PG_DSN, connect_timeout=2).close()
        return True
    except Exception:
        return False


needs_pg = pytest.mark.skipif(not _pg_available(), reason="PostgreSQL not reachable")


# ---------------------------------------------------------------- PostgreSQL
@needs_pg
def test_schema_creates_every_serving_table():
    from cityflow.serving import pg
    pg.init_schema()
    with pg.connect() as c, c.cursor() as cur:
        cur.execute("select table_name from information_schema.tables where table_schema='public'")
        tables = {r[0] for r in cur.fetchall()}
    assert {"zones", "zone_day", "segment_day", "citywide_hour", "forecasts", "live_zone_window",
            "alerts", "stream_batches", "pipeline_runs", "data_quality"} <= tables


@needs_pg
def test_upsert_is_idempotent_and_updates():
    from cityflow.serving import pg
    pg.init_schema()
    df = pd.DataFrame({"zone_id": [999001], "window_start": [pd.Timestamp("2030-01-01 08:00")],
                       "window_end": [pd.Timestamp("2030-01-01 08:15")], "trips": [5],
                       "avg_fare": [10.0], "expected": [4.0], "z_score": [0.5]})
    pg.upsert("live_zone_window", df, ["zone_id", "window_start"])
    pg.upsert("live_zone_window", df.assign(trips=9), ["zone_id", "window_start"])
    with pg.connect() as c, c.cursor() as cur:
        cur.execute("select count(*), max(trips) from live_zone_window where zone_id = 999001")
        assert cur.fetchone() == (1, 9)
        cur.execute("delete from live_zone_window where zone_id = 999001")


@needs_pg
def test_upsert_handles_nulls_and_empty_frames():
    from cityflow.serving import pg
    pg.init_schema()
    assert pg.upsert("alerts", pd.DataFrame(), ["zone_id"]) == 0
    df = pd.DataFrame({"zone_id": [999002], "window_start": [pd.Timestamp("2030-01-01")],
                       "kind": ["surge"], "trips": [30], "expected": [None], "z_score": [float("nan")]})
    assert pg.upsert("alerts", df, ["zone_id", "window_start", "kind"]) == 1
    with pg.connect() as c, c.cursor() as cur:
        cur.execute("select expected, z_score from alerts where zone_id = 999002")
        assert cur.fetchone() == (None, None)
        cur.execute("delete from alerts where zone_id = 999002")


# ---------------------------------------------------------------- dashboard
def _write_minimal_exports(d: Path):
    d.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"zone_id": [161, 236], "zone": ["Midtown Center", "UES North"],
                  "borough": ["Manhattan"] * 2, "service_zone": ["Yellow Zone"] * 2,
                  "in_crz": [True, False], "fee_share": [0.9, 0.1]}).to_csv(d / "crz_zones.csv", index=False)
    pd.DataFrame({"zone_id": [161, 236], "zone": ["a", "b"], "borough": ["Manhattan"] * 2,
                  "lat": [40.75, 40.78], "lon": [-73.98, -73.95], "area_sq_mi": [1, 1]}).to_csv(
        d / "zone_centroids.csv", index=False)
    days = list(pd.date_range("2024-01-05", "2024-02-10")) + list(pd.date_range("2025-01-05", "2025-02-10"))
    pd.DataFrame([{"zone_id": z, "date": dd, "service": s, "pickups": 100, "dropoffs": 110,
                   "avg_minutes_from": 12.0, "avg_fare_from": 15.0}
                  for z in (161, 236) for dd in days for s in ("yellow", "fhvhv")]).to_csv(d / "zone_day.csv", index=False)
    pd.DataFrame([{"segment": seg, "service": "yellow", "date": dd, "hour": 9, "trips": 50, "miles": 40.0,
                   "minutes": 300.0, "median_speed_mph": 8.0, "avg_total_paid": 20.0, "avg_cbd_fee": 0.75}
                  for seg in ("within_crz", "manhattan_outside_crz") for dd in days]).to_csv(d / "segment_hour.csv", index=False)
    pd.DataFrame({"service": ["yellow"], "year_month": ["2025-01"], "rows_in": [100], "rows_rejected": [7],
                  "bad_fare": [3]}).to_csv(d / "q.csv", index=False)
    (d / "pipeline_quality.json").write_text(json.dumps(
        [{"service": "yellow", "year_month": "2025-01", "rows_in": 100, "rows_rejected": 7, "bad_fare": 3}]))
    (d / "_pipeline_runs.jsonl").write_text(json.dumps(
        {"stage": "silver.trips", "started_at": "2026-01-01T00:00:00", "seconds": 1, "status": "success"}) + "\n")
    (d / "taxi_zones.geojson").write_text(json.dumps({"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {"LocationID": 161, "zone": "a", "borough": "Manhattan"},
         "geometry": {"type": "Polygon", "coordinates": [[[-73.99, 40.75], [-73.98, 40.75], [-73.98, 40.76], [-73.99, 40.75]]]}}]}))
    pd.DataFrame({"month": ["2024-01"], "coef_pct": [0.0], "lo": [0.0], "hi": [0.0]}).to_csv(
        d / "event_study_taxi_dropoffs_zone_level.csv", index=False)


def test_dashboard_renders_every_tab_without_postgres(tmp_path, monkeypatch):
    from streamlit.testing.v1 import AppTest
    exports = tmp_path / "exports"
    _write_minimal_exports(exports)
    monkeypatch.setattr(config, "EXPORT_DIR", exports)
    monkeypatch.setattr(config, "PG_DSN", "postgresql://nobody:x@127.0.0.1:1/none")
    monkeypatch.setattr(config, "REPORTS", tmp_path / "no-reports")  # pages must degrade gracefully
    at = AppTest.from_file(str(ROOT / "dashboard" / "app.py"), default_timeout=120).run()
    assert not at.exception, [e.value for e in at.exception]
    assert len(at.tabs) == 6
    assert any("PostgreSQL not reachable" in i.value for i in at.info)


# ---------------------------------------------------------------- downloader
def test_fetch_skips_existing_files(tmp_path, monkeypatch):
    target = tmp_path / "x.parquet"
    target.write_bytes(b"already here")
    monkeypatch.setattr(download.urllib.request, "urlopen", lambda *a, **k: pytest.fail("no download"))
    download.fetch("https://example.com/x.parquet", target)
    assert target.read_bytes() == b"already here"


def test_fetch_writes_atomically(tmp_path, monkeypatch):
    import io

    class Resp(io.BytesIO):
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False
    monkeypatch.setattr(download.urllib.request, "urlopen", lambda *a, **k: Resp(b"data"))
    download.fetch("https://example.com/y.parquet", tmp_path / "y.parquet")
    assert (tmp_path / "y.parquet").read_bytes() == b"data"
    assert not list(tmp_path.glob("*.part"))


def test_subway_queries_aggregate_server_side(tmp_path, monkeypatch):
    calls = []
    monkeypatch.setattr(download, "fetch", lambda url, dest: calls.append((url, dest.name)))
    download.subway("2025-03-01", "2025-04-01", "2025-03")
    urls = dict((n, u) for u, n in calls)
    assert set(urls) == {"subway_hourly_borough_2025-03.csv", "subway_station_day_2025-03.csv"}
    assert all("5wq4-mkjj" in u and "%24group" in u for u in urls.values())  # 2025 dataset, grouped
    download.subway("2024-03-01", "2024-04-01", "2024-03")
    assert "wujg-7c2s" in calls[-1][0]  # 2020-2024 dataset


def test_study_month_list():
    assert len(download.STUDY_MONTHS) == 12 and download.STUDY_MONTHS[0] == "2024-01"
