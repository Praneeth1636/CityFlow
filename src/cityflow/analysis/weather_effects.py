"""How rain, snow, temperature and holidays move taxi demand and speed.

Model (hourly, yellow + green taxi, Jan-Jun 2024 and 2025):
    log(trips) ~ rain + heavy_rain + snow + temp_band + holiday
                 + hour-of-week FE + month FE + year FE
Hour-of-week fixed effects remove the normal daily/weekly rhythm, so the
weather coefficients are "compared with a dry hour at the same time of week".
"""
from __future__ import annotations

import json

import numpy as np
import pandas as pd
import statsmodels.formula.api as smf

from cityflow import config

HOLIDAYS = pd.to_datetime([
    "2024-01-01", "2024-01-15", "2024-02-19", "2024-05-27", "2024-06-19",
    "2025-01-01", "2025-01-20", "2025-02-17", "2025-05-26", "2025-06-19",
])


def run() -> dict:
    cw = pd.read_csv(config.GOLD / "citywide_hour.csv", parse_dates=["hour_ts"])
    taxi = cw[cw.service.isin(["yellow", "green"])].groupby("hour_ts").agg(
        trips=("trips", "sum"), speed=("median_speed_mph", "mean"),
        precipitation=("precipitation", "first"), snowfall=("snowfall", "first"),
        temperature=("temperature_2m", "first"), subway=("subway_entries", "first"),
    ).reset_index().dropna(subset=["precipitation", "temperature"])
    taxi = taxi[taxi.trips > 0]
    t = taxi.hour_ts
    taxi["how"] = t.dt.dayofweek * 24 + t.dt.hour
    taxi["month"], taxi["year"] = t.dt.month, t.dt.year
    taxi["rain"] = ((taxi.precipitation > 0.1) & (taxi.precipitation <= 2.5)).astype(int)
    taxi["heavy_rain"] = (taxi.precipitation > 2.5).astype(int)
    taxi["snow"] = (taxi.snowfall > 0).astype(int)
    taxi["holiday"] = t.dt.normalize().isin(HOLIDAYS).astype(int)
    taxi["temp_band"] = pd.cut(taxi.temperature, [-50, 0, 10, 25, 30, 60],
                               labels=["below_0C", "0_10C", "10_25C", "25_30C", "above_30C"])
    taxi["temp_band"] = taxi["temp_band"].astype(str)
    taxi["lt"], taxi["ls"] = np.log(taxi.trips), np.log(taxi.speed)
    taxi["lsub"] = np.log(taxi.subway.clip(lower=1))

    out = {"hours": int(len(taxi))}
    for y, name in [("lt", "taxi_trips"), ("ls", "taxi_speed"), ("lsub", "subway_entries")]:
        d = taxi.dropna(subset=[y])
        res = smf.ols(
            f"{y} ~ rain + heavy_rain + snow + holiday + C(temp_band, Treatment('10_25C'))"
            " + C(how) + C(month) + C(year)", data=d).fit(cov_type="HC1")
        eff = {}
        for k in ["rain", "heavy_rain", "snow", "holiday"]:
            b, se = res.params[k], res.bse[k]
            eff[k] = {"pct": float(np.expm1(b) * 100), "ci95": [float(np.expm1(b - 1.96 * se) * 100),
                                                                 float(np.expm1(b + 1.96 * se) * 100)],
                      "hours_with_condition": int(d[k].sum())}
        for k in res.params.index:
            if k.startswith("C(temp_band"):
                lab = k.split("[T.")[1].rstrip("]")
                eff[f"temp_{lab}"] = {"pct": float(np.expm1(res.params[k]) * 100)}
        eff["r2"] = float(res.rsquared)
        out[name] = eff

    # Busiest zones and hour profile (for the report's demand section)
    zh = pd.read_parquet(config.GOLD / "zone_hour")
    zones = pd.read_csv(config.GOLD / "zone_centroids.csv")
    tz = zh[zh.service.isin(["yellow", "green"])].groupby(["zone_id", "service"]).trips.sum().unstack(fill_value=0)
    tz["total"] = tz.sum(axis=1)
    top = tz.sort_values("total", ascending=False).head(15).reset_index().merge(
        zones[["zone_id", "zone", "borough"]], on="zone_id")
    top.to_csv(config.GOLD / "top_zones.csv", index=False)
    out["top_zones"] = top[["zone", "borough", "total"]].head(10).to_dict("records")
    zh["hour_ts"] = config.to_local(zh.hour_ts)
    zh["dow"], zh["hour"] = zh.hour_ts.dt.dayofweek, zh.hour_ts.dt.hour
    prof = zh[zh.service.isin(["yellow", "green"])].groupby(["dow", "hour"]).trips.sum() / \
        zh[zh.service.isin(["yellow", "green"])].hour_ts.dt.normalize().nunique() * 7
    prof.reset_index().to_csv(config.GOLD / "hour_profile.csv", index=False)

    (config.REPORTS / "results_weather.json").write_text(json.dumps(out, indent=1, default=str))
    return out


if __name__ == "__main__":
    print(json.dumps(run(), indent=1, default=str)[:4000])
