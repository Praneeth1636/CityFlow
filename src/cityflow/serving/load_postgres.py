"""Publish Gold aggregates, forecasts and pipeline metadata to PostgreSQL."""
from __future__ import annotations

import json

import pandas as pd

from cityflow import config
from cityflow.serving import pg
from cityflow.spark_utils import track_stage


def load_all() -> None:
    pg.init_schema()
    g = config.EXPORT_DIR
    with track_stage("serving.postgres") as m:
        crz = pd.read_csv(g / "crz_zones.csv")
        cen = pd.read_csv(g / "zone_centroids.csv")[["zone_id", "lat", "lon"]]
        zones = crz.merge(cen, on="zone_id", how="left")[
            ["zone_id", "zone", "borough", "service_zone", "in_crz", "lat", "lon"]]
        m["zones"] = pg.replace("zones", zones)

        zd = pd.read_csv(g / "zone_day.csv")
        m["zone_day"] = pg.replace("zone_day", zd[[
            "zone_id", "date", "service", "pickups", "dropoffs", "avg_minutes_from", "avg_fare_from"]])

        sh = pd.read_csv(g / "segment_hour.csv")
        # fares are averaged per hour in Gold, so weight each hour by its trips
        sh["paid_total"] = sh.avg_total_paid * sh.trips
        sd = sh.groupby(["segment", "service", "date"], as_index=False).agg(
            trips=("trips", "sum"), miles=("miles", "sum"), minutes=("minutes", "sum"),
            paid_total=("paid_total", "sum"))
        sd["paid"] = sd.paid_total / sd.trips
        sd["speed_mph"] = sd.miles / (sd.minutes / 60)
        m["segment_day"] = pg.replace("segment_day", sd.rename(columns={"paid": "avg_total_paid"})[
            ["segment", "service", "date", "trips", "speed_mph", "avg_total_paid"]])

        cw = pd.read_csv(g / "citywide_hour.csv")
        # the spring-forward DST hour appears twice in local time: merge it
        cw = cw.groupby(["hour_ts", "service"], as_index=False).agg(
            trips=("trips", "sum"), median_speed_mph=("median_speed_mph", "mean"),
            temperature_2m=("temperature_2m", "first"), precipitation=("precipitation", "first"),
            snowfall=("snowfall", "first"), subway_entries=("subway_entries", "first"))
        m["citywide_hour"] = pg.replace("citywide_hour", cw[[
            "hour_ts", "service", "trips", "median_speed_mph", "temperature_2m", "precipitation",
            "snowfall", "subway_entries"]])

        frames = []
        for h in config.FORECAST_HORIZONS:
            p = g / f"forecast_test_h{h}.csv"
            if p.exists():
                f = pd.read_csv(p)
                f["horizon_h"] = h
                frames.append(f)
        if frames:
            f = pd.concat(frames).rename(columns={"target": "actual", "prediction": "predicted"})
            f = f.drop_duplicates(["zone_id", "target_ts", "horizon_h"])
            m["forecasts"] = pg.replace("forecasts", f[[
                "zone_id", "target_ts", "horizon_h", "actual", "predicted", "baseline"]])

        q = json.loads((g / "pipeline_quality.json").read_text())
        dq = pd.DataFrame([{
            "service": r["service"], "year_month": r["year_month"], "rows_in": r["rows_in"],
            "rows_rejected": r["rows_rejected"],
            "detail": json.dumps({k: v for k, v in r.items()
                                  if k not in ("service", "year_month", "rows_in", "rows_rejected")}),
        } for r in q])
        m["data_quality"] = pg.replace("data_quality", dq)

        runs = [json.loads(line) for line in open(config.EXPORT_DIR / "_pipeline_runs.jsonl")
                if line.strip()]
        pr = pd.DataFrame([{
            "stage": r["stage"], "started_at": r["started_at"], "seconds": r["seconds"],
            "status": r["status"], "rows_in": r.get("rows_in"), "rows_out": r.get("rows_out"),
            "detail": json.dumps(r, default=str)} for r in runs]).drop_duplicates(["stage", "started_at"])
        m["pipeline_runs"] = pg.upsert("pipeline_runs", pr, ["stage", "started_at"])


if __name__ == "__main__":
    load_all()
