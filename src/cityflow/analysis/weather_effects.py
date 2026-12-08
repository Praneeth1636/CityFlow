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
from pandas.tseries.holiday import USFederalHolidayCalendar

from cityflow import config

HOLIDAYS = USFederalHolidayCalendar().holidays(config.PRE_START, config.POST_END)


def run() -> dict:
    cw = pd.read_csv(config.EXPORT_DIR / "citywide_hour.csv", parse_dates=["hour_ts"])
    taxi = cw[cw.service.isin(["yellow", "green"])].groupby("hour_ts").agg(
        trips=("trips", "sum"), speed=("median_speed_mph", "mean"),
        precipitation=("precipitation", "first"), snowfall=("snowfall", "first"),
        temperature=("temperature_2m", "first"), subway=("subway_entries", "first"),
    ).reset_index().dropna(subset=["precipitation", "temperature"])
    taxi = taxi[taxi.trips > 0]
    t = taxi.hour_ts
    taxi["how"] = t.dt.dayofweek * 24 + t.dt.hour
    taxi["month"], taxi["year"] = t.dt.month, t.dt.year
    # Open-Meteo's precipitation includes melted snow, so rain hours exclude snow hours
    snowing = taxi.snowfall.fillna(0) > 0
    taxi["rain"] = ((taxi.precipitation > 0.1) & (taxi.precipitation <= 2.5) & ~snowing).astype(int)
    taxi["heavy_rain"] = ((taxi.precipitation > 2.5) & ~snowing).astype(int)
    taxi["snow"] = snowing.astype(int)
    taxi["holiday"] = t.dt.normalize().isin(HOLIDAYS).astype(int)
    taxi["temp_band"] = pd.cut(taxi.temperature, [-50, 0, 10, 25, 30, 60],
                               labels=["below_0C", "0_10C", "10_25C", "25_30C", "above_30C"])
    taxi["temp_band"] = taxi["temp_band"].astype(str)
    taxi["lt"], taxi["ls"] = np.log(taxi.trips), np.log(taxi.speed)
    taxi["lsub"] = np.log(taxi.subway.clip(lower=1))

    out = {"hours": int(len(taxi))}
    for y, name in [("lt", "taxi_trips"), ("ls", "taxi_speed"), ("lsub", "subway_entries")]:
        d = taxi.dropna(subset=[y]).sort_values("hour_ts")
        # Hourly errors are strongly autocorrelated (a wet afternoon is several wet
        # hours), so use Newey-West standard errors over a 48-hour window, not HC1.
        res = smf.ols(
            f"{y} ~ rain + heavy_rain + snow + holiday + C(temp_band, Treatment('10_25C'))"
            " + C(how) + C(month) + C(year)", data=d).fit(cov_type="HAC", cov_kwds={"maxlags": 48})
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

    # Busiest zones (computed in Spark by gold.top_zones)
    top = pd.read_csv(config.EXPORT_DIR / "top_zones.csv")
    out["top_zones"] = top[["zone", "borough", "total"]].head(10).to_dict("records")

    (config.REPORTS / "results_weather.json").write_text(json.dumps(out, indent=1, default=str))
    return out


if __name__ == "__main__":
    print(json.dumps(run(), indent=1, default=str)[:4000])
