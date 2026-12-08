"""Congestion pricing impact study (difference-in-differences).

Question: what changed inside Manhattan's Congestion Relief Zone (CRZ) after
tolling began on 5 Jan 2025, over and above what changed elsewhere?

Design
  treated  = taxi zones inside the CRZ (derived from the data, see gold.py)
  control  = Manhattan zones outside the CRZ (same borough, same economy);
             robustness check with all other NYC zones
  pre/post = 5 Jan - 30 Jun 2024 vs 5 Jan - 30 Jun 2025 (same calendar
             window, so seasonality and holidays line up)
  model    = log(y + 1) ~ treated x post + zone FE + date FE,
             standard errors clustered by zone
  effect   = exp(beta) - 1  (percent change attributable to the toll)

An event-study version (treated x calendar month, Jan 2024 = reference)
checks that treated and control zones moved in parallel before the toll.

Inputs are Gold aggregates (tens of thousands of rows) so pandas and
statsmodels are the right tools here; the heavy lifting happened in Spark.
"""
from __future__ import annotations

import json

import numpy as np
import pandas as pd
import statsmodels.api as sm

from cityflow import config

# same calendar days on both sides of the toll start; moves with config.LATEST_MONTH
WINDOW = [("2024-01-05", config.PRE_END), (config.CRZ_START_DATE, config.POST_END)]
TAXI = ("yellow", "green")


def _in_window(d: pd.Series) -> pd.Series:
    return ((d >= WINDOW[0][0]) & (d < WINDOW[0][1])) | ((d >= WINDOW[1][0]) & (d < WINDOW[1][1]))


def balance(df: pd.DataFrame, unit: str, cols: list[str]) -> pd.DataFrame:
    """Complete unit x date grid (a missing day means zero trips)."""
    keys = df[[unit, "treated"]].drop_duplicates()
    dates = df[["date", "post"]].drop_duplicates()
    grid = keys.merge(dates, how="cross")
    out = grid.merge(df[[unit, "date"] + cols], on=[unit, "date"], how="left")
    return out.fillna({c: 0 for c in cols})


def _twoway_demean(d: pd.DataFrame, unit: str, time: str, cols: list[str]) -> pd.DataFrame:
    """Within transformation for a balanced panel: x - mean_unit - mean_time + mean_all.

    By the Frisch-Waugh-Lovell theorem, OLS on the demeaned data gives exactly the
    same coefficients as a regression with full unit and time dummy sets, without
    building a (rows x thousands-of-dummies) design matrix.
    """
    out = d[[unit, time]].copy()
    for c in cols:
        x = d[c].astype(float)
        out[c] = x - x.groupby(d[unit]).transform("mean") - x.groupby(d[time]).transform("mean") + x.mean()
    return out


def did(df: pd.DataFrame, y: str, unit: str, time_fe: str = "date") -> dict:
    """log(y+1) ~ treated x post + unit FE + time FE, SE clustered by unit."""
    d = df.copy()
    d["ly"] = np.log(d[y] + 1)
    d["tp"] = (d["treated"].astype(int) * d["post"].astype(int)).astype(float)
    w = _twoway_demean(d, unit, time_fe, ["ly", "tp"])
    res = sm.OLS(w["ly"], w[["tp"]]).fit(cov_type="cluster", cov_kwds={"groups": pd.factorize(w[unit])[0]})
    b, se = res.params["tp"], res.bse["tp"]
    return {
        "beta": float(b), "se": float(se), "p_value": float(res.pvalues["tp"]),
        "effect_pct": float(np.expm1(b) * 100),
        "ci95_pct": [float(np.expm1(b - 1.96 * se) * 100), float(np.expm1(b + 1.96 * se) * 100)],
        "n_obs": int(res.nobs), "n_units": int(d[unit].nunique()),
    }


def did_two_segments(s: pd.DataFrame) -> dict:
    """Speed DiD with exactly two units (inside vs. outside) and date-hour cells.

    With cell fixed effects and two units, the DiD coefficient equals the
    regression of the per-cell gap (log speed inside - log speed outside) on the
    post-period dummy, weighted by trips. SE clustered by date.
    """
    p = s.pivot_table(index=["cell", "date", "post"], columns="treated",
                      values=["speed_mph", "trips"]).dropna().reset_index()
    if len(p) < 10 or p["post"].nunique() < 2:
        return None  # not enough hours where both areas have trips
    gap = np.log(p[("speed_mph", True)]) - np.log(p[("speed_mph", False)])
    wts = np.minimum(p[("trips", True)], p[("trips", False)])
    X = sm.add_constant(p["post"].astype(float).to_numpy())
    res = sm.WLS(gap.to_numpy(), X, weights=wts.to_numpy()).fit(
        cov_type="cluster", cov_kwds={"groups": pd.factorize(p["date"])[0]})
    b, se = res.params[1], res.bse[1]
    return {"beta": float(b), "se": float(se), "p_value": float(res.pvalues[1]),
            "effect_pct": float(np.expm1(b) * 100),
            "ci95_pct": [float(np.expm1(b - 1.96 * se) * 100), float(np.expm1(b + 1.96 * se) * 100)],
            "n_cells": int(len(p))}


def did_aggregate(df: pd.DataFrame, y: str) -> dict:
    """Volume-weighted DiD on daily totals (the headline estimator).

    gap_d = log(total y in treated units on day d) - log(total y in control units)
    effect = mean gap in 2025 - mean gap on the same calendar days of 2024,
    estimated as gap ~ post + day-of-week + month, SE clustered by ISO week.
    Equivalent to a ratio of ratios: (CRZ_2025/CRZ_2024) / (control_2025/control_2024).
    """
    g = df.groupby(["date", "post", "treated"])[y].sum().unstack("treated")
    g = g[(g[True] > 0) & (g[False] > 0)].reset_index()
    g["gap"] = np.log(g[True]) - np.log(g[False])
    g["dow"] = pd.to_datetime(g.date).dt.dayofweek
    g["month"] = pd.to_datetime(g.date).dt.month
    g["week"] = pd.to_datetime(g.date).dt.strftime("%G-%V")
    X = pd.get_dummies(g[["dow", "month"]].astype(str), drop_first=True).astype(float)
    X.insert(0, "post", g["post"].astype(float))
    X = sm.add_constant(X)
    res = sm.OLS(g["gap"], X).fit(cov_type="cluster", cov_kwds={"groups": pd.factorize(g["week"])[0]})
    b, se = res.params["post"], res.bse["post"]
    # month-by-month version (each 2025 month vs the same 2024 month)
    by_month = []
    for m, gm in g.groupby("month"):
        d25, d24 = gm[gm.post].gap, gm[~gm.post].gap
        diff = d25.mean() - d24.mean()
        sem = np.sqrt(d25.var() / len(d25) + d24.var() / len(d24))
        by_month.append({"month": int(m), "effect_pct": float(np.expm1(diff) * 100),
                         "lo": float(np.expm1(diff - 1.96 * sem) * 100),
                         "hi": float(np.expm1(diff + 1.96 * sem) * 100)})
    return {
        "beta": float(b), "se": float(se), "p_value": float(res.pvalues["post"]),
        "effect_pct": float(np.expm1(b) * 100),
        "ci95_pct": [float(np.expm1(b - 1.96 * se) * 100), float(np.expm1(b + 1.96 * se) * 100)],
        "n_days": int(len(g)), "by_month": by_month,
        "_daily_gap": g[["date", "post", "gap"]],
    }


def seasonal_check(gap: pd.DataFrame) -> dict:
    """Is the pre-period drift in the CRZ-vs-control gap seasonal or a trend?

    The 2024 gap rises from January to June. If 2025 repeats the same within-year
    shape, the same-month comparison (month fixed effects) removes it; if 2025 does
    not, the drift is a trend that the design cannot separate from the toll. With no
    2023 data, a year-over-year trend unrelated to the toll cannot be ruled out.
    """
    d = gap.copy()
    d["date"] = pd.to_datetime(d["date"])
    d["year"], d["month"] = d.date.dt.year, d.date.dt.month
    m = d.groupby(["year", "month"]).gap.mean().unstack(0)
    jan24 = m.loc[1, 2024]
    out = {"gap_vs_jan2024_pct": {str(y): {int(k): float(np.expm1(v - jan24) * 100) for k, v in m[y].items()}
                                  for y in m.columns},
           "monthly_2025_minus_2024_pct": {int(k): float(np.expm1(m.loc[k, 2025] - m.loc[k, 2024]) * 100)
                                           for k in m.index},
           "within_year_shape_correlation": float(np.corrcoef(m[2024] - m[2024].mean(),
                                                              m[2025] - m[2025].mean())[0, 1])}
    slopes = {}
    for y, dy in d.groupby("year"):
        t = (dy.date - dy.date.min()).dt.days / 30.4
        fit = sm.OLS(dy.gap, sm.add_constant(t.rename("t"))).fit(cov_type="HAC", cov_kwds={"maxlags": 7})
        slopes[str(y)] = {"pct_per_month": float(np.expm1(fit.params["t"]) * 100), "p": float(fit.pvalues["t"])}
    out["within_year_slope"] = slopes
    return out


def _strip(d: dict) -> dict:
    return {k: v for k, v in d.items() if not k.startswith("_")}


def mean_speed(s: pd.DataFrame, segment: str, post: bool) -> float:
    """Trip-weighted speed (total miles / total hours) for one segment and period."""
    x = s[(s.segment == segment) & (s.post == post)]
    return float(x.miles.sum() / (x.minutes.sum() / 60)) if x.minutes.sum() > 0 else float("nan")


def raw_change(df: pd.DataFrame, y: str) -> dict:
    g = df.groupby(["treated", "post"])[y].sum().unstack()
    out = {}
    for tr, name in [(True, "crz"), (False, "control")]:
        pre, post = g.loc[tr, False], g.loc[tr, True]
        out[name] = {"pre": float(pre), "post": float(post), "pct": float((post / pre - 1) * 100)}
    return out


def event_study(df: pd.DataFrame, y: str) -> pd.DataFrame:
    d = df.copy()
    d["ly"] = np.log(d[y] + 1)
    d["ym"] = pd.to_datetime(d["date"]).dt.strftime("%Y-%m")
    months = sorted(d["ym"].unique())
    ref = months[0]
    terms = []
    for mth in months[1:]:
        c = "ev_" + mth.replace("-", "_")
        d[c] = ((d["ym"] == mth) & d["treated"]).astype(float)
        terms.append(c)
    w = _twoway_demean(d, "zone_id", "date", ["ly"] + terms)
    res = sm.OLS(w["ly"], w[terms]).fit(cov_type="cluster",
                                        cov_kwds={"groups": pd.factorize(w["zone_id"])[0]})
    rows = [{"month": ref, "coef_pct": 0.0, "lo": 0.0, "hi": 0.0}]
    for mth, c in zip(months[1:], terms):
        b, se = res.params[c], res.bse[c]
        rows.append({"month": mth, "coef_pct": np.expm1(b) * 100,
                     "lo": np.expm1(b - 1.96 * se) * 100, "hi": np.expm1(b + 1.96 * se) * 100})
    return pd.DataFrame(rows)


def run() -> dict:
    g = config.EXPORT_DIR
    crz = pd.read_csv(g / "crz_zones.csv")
    crz_ids = set(crz.loc[crz.in_crz, "zone_id"])
    manhattan = set(crz.loc[crz.borough == "Manhattan", "zone_id"])
    results: dict = {"crz_zone_ids": sorted(int(z) for z in crz_ids),
                     "crz_zone_names": sorted(crz.loc[crz.in_crz, "zone"].tolist())}

    zd = pd.read_csv(g / "zone_day.csv", parse_dates=["date"])
    zd = zd[_in_window(zd["date"].dt.strftime("%Y-%m-%d"))]
    zd["post"] = zd["date"].dt.year == 2025
    zd["treated"] = zd["zone_id"].isin(crz_ids)

    # --- yellow + green taxi, full Jan-Jun window --------------------------
    taxi = zd[zd.service.isin(TAXI)].groupby(["zone_id", "date", "post", "treated"],
                                              as_index=False)[["pickups", "dropoffs"]].sum()
    active = taxi[~taxi.post].groupby("zone_id")["pickups"].mean()
    taxi = taxi[taxi.zone_id.isin(active[active >= 5].index)]  # drop near-empty zones
    taxi = balance(taxi, "zone_id", ["pickups", "dropoffs"])
    taxi_m = taxi[taxi.zone_id.isin(manhattan)]

    agg_do = did_aggregate(taxi_m, "dropoffs")
    results["taxi"] = {
        "raw_pickups": raw_change(taxi_m, "pickups"),
        "raw_dropoffs": raw_change(taxi_m, "dropoffs"),
        "did_pickups_vs_manhattan": _strip(did_aggregate(taxi_m, "pickups")),
        "did_dropoffs_vs_manhattan": _strip(agg_do),
        "did_pickups_vs_outside_manhattan": _strip(did_aggregate(
            taxi[~taxi.zone_id.isin(manhattan - crz_ids)], "pickups")),
        "did_dropoffs_vs_outside_manhattan": _strip(did_aggregate(
            taxi[~taxi.zone_id.isin(manhattan - crz_ids)], "dropoffs")),
        # robustness: zone-level, unweighted log model (small zones count as much as Midtown)
        "zone_level_pickups_vs_manhattan": did(taxi_m, "pickups", "zone_id", "date"),
        "zone_level_dropoffs_vs_manhattan": did(taxi_m, "dropoffs", "zone_id", "date"),
    }
    gap = agg_do["_daily_gap"]
    gap.to_csv(g / "daily_gap_taxi_dropoffs.csv", index=False)
    pre = gap[~gap.post].copy()
    pre["t"] = (pd.to_datetime(pre.date) - pd.to_datetime(pre.date).min()).dt.days / 30.4
    tr = sm.OLS(pre.gap, sm.add_constant(pre[["t"]])).fit(cov_type="HAC", cov_kwds={"maxlags": 7})
    results["taxi"]["pre_period_gap_trend_pct_per_month"] = float(np.expm1(tr.params["t"]) * 100)
    results["taxi"]["pre_period_gap_trend_p"] = float(tr.pvalues["t"])
    results["taxi"]["parallel_trends"] = seasonal_check(gap)
    results["taxi"]["robustness_dropoffs"] = {
        "vs_rest_of_manhattan_daily_totals": results["taxi"]["did_dropoffs_vs_manhattan"]["effect_pct"],
        "vs_rest_of_manhattan_zone_level": results["taxi"]["zone_level_dropoffs_vs_manhattan"]["effect_pct"],
        "vs_zones_outside_manhattan": results["taxi"]["did_dropoffs_vs_outside_manhattan"]["effect_pct"],
        "verdict": "sign depends on the comparison group: no robust evidence of a change in "
                   "taxi drop-offs in the zone",
    }
    es = event_study(taxi_m, "dropoffs")
    es.to_csv(g / "event_study_taxi_dropoffs_zone_level.csv", index=False)

    # --- Uber/Lyft (high-volume FHV), January only --------------------------
    fh = zd[(zd.service == "fhvhv") & (zd.date.dt.month == 1)]
    if len(fh):
        fh = fh.groupby(["zone_id", "date", "post", "treated"], as_index=False)[
            ["pickups", "dropoffs"]].sum()
        fh = balance(fh, "zone_id", ["pickups", "dropoffs"])
        fh_m = fh[fh.zone_id.isin(manhattan)]
        results["fhvhv_january"] = {
            "raw_pickups": raw_change(fh_m, "pickups"),
            "raw_dropoffs": raw_change(fh_m, "dropoffs"),
            "did_pickups_vs_manhattan": _strip(did_aggregate(fh_m, "pickups")),
            "did_dropoffs_vs_manhattan": _strip(did_aggregate(fh_m, "dropoffs")),
            "zone_level_pickups_vs_manhattan": did(fh_m, "pickups", "zone_id", "date"),
            "zone_level_dropoffs_vs_manhattan": did(fh_m, "dropoffs", "zone_id", "date"),
        }

    # --- travel speed ------------------------------------------------------
    sh = pd.read_csv(g / "segment_hour.csv", parse_dates=["date"])
    sh = sh[_in_window(sh["date"].dt.strftime("%Y-%m-%d"))]
    sh["post"] = sh.date.dt.year == 2025
    speed = {}
    for label, services in [("taxi", TAXI), ("fhvhv_january", ("fhvhv",))]:
        s = sh[sh.service.isin(services)]
        if label == "fhvhv_january":
            s = s[s.date.dt.month == 1]
        s = s[s.segment.isin(["within_crz", "manhattan_outside_crz"])]
        s = s.groupby(["segment", "date", "hour", "post"], as_index=False)[
            ["trips", "miles", "minutes"]].sum()
        s["speed_mph"] = s.miles / (s.minutes / 60)
        s["treated"] = s.segment == "within_crz"
        s["cell"] = s.date.dt.strftime("%Y-%m-%d") + "_" + s.hour.astype(str)
        s = s[s.trips >= 5]
        if s.empty:
            continue
        speed[label] = {
            "within_crz_pre_mph": mean_speed(s, "within_crz", False),
            "within_crz_post_mph": mean_speed(s, "within_crz", True),
            "control_pre_mph": mean_speed(s, "manhattan_outside_crz", False),
            "control_post_mph": mean_speed(s, "manhattan_outside_crz", True),
            "did": did_two_segments(s),
        }
        # peak (weekday 7-10am, 4-7pm) vs off-peak
        s["peak"] = (s.date.dt.dayofweek < 5) & s.hour.isin([7, 8, 9, 16, 17, 18])
        for pk, nm in [(True, "peak"), (False, "offpeak")]:
            sub = s[s.peak == pk]
            speed[label][f"within_crz_{nm}_pre_mph"] = mean_speed(sub, "within_crz", False)
            speed[label][f"within_crz_{nm}_post_mph"] = mean_speed(sub, "within_crz", True)
    speed["caveat"] = ("The comparison area (rest of Manhattan) shares streets and traffic with the "
                       "zone; if lighter zone traffic also sped it up, the difference-in-differences "
                       "understates the toll's effect on speed. Read the estimate as a lower bound.")
    results["speed"] = speed

    # --- subway ------------------------------------------------------------
    sd = pd.read_csv(g / "station_day.csv", parse_dates=["date"])
    sd = sd[_in_window(sd["date"].dt.strftime("%Y-%m-%d"))].dropna(subset=["zone_id"])
    sd = sd.groupby(["station_complex_id", "date", "in_crz"], as_index=False)["ridership"].sum()
    sd["post"] = sd.date.dt.year == 2025
    sd["treated"] = sd.in_crz
    both = sd.groupby("station_complex_id").post.nunique()
    sd = sd[sd.station_complex_id.isin(both[both == 2].index)]
    sd = balance(sd, "station_complex_id", ["ridership"])
    results["subway"] = {
        "caveat": ("MTA counts turnstile entries only, so a commuter who switches to the subway "
                   "to reach the zone enters outside it and is counted in the comparison group. "
                   "The test cannot detect that shift; the two estimators also disagree in sign. "
                   "Treat as inconclusive."),
        "raw": raw_change(sd, "ridership"),
        "did_vs_rest_of_system": _strip(did_aggregate(sd, "ridership")),
        "station_level_vs_rest_of_system": did(sd, "ridership", "station_complex_id", "date"),
        "stations_in_crz": int(sd[sd.treated].station_complex_id.nunique()),
        "stations_total": int(sd.station_complex_id.nunique()),
    }

    # --- flows into / out of the zone -------------------------------------
    fd = pd.read_csv(g / "flow_day.csv", parse_dates=["date"])
    fd = fd[_in_window(fd["date"].dt.strftime("%Y-%m-%d"))]
    fd["post"] = fd.date.dt.year == 2025
    flows = {}
    for label, services, month_filter in [("taxi", TAXI, None), ("fhvhv_january", ("fhvhv",), 1)]:
        f = fd[fd.service.isin(services)]
        if month_filter:
            f = f[f.date.dt.month == month_filter]
        if f.empty:
            continue
        p = f.groupby(["flow", "post"]).trips.sum().unstack()
        flows[label] = {k: {"pre": float(v[False]), "post": float(v[True]),
                            "pct": float((v[True] / v[False] - 1) * 100)}
                        for k, v in p.iterrows()}
        fp = f[f.post].assign(paid=lambda x: x.avg_total_paid * x.trips)
        fee = fp.groupby("flow").paid.sum() / fp.groupby("flow").trips.sum()   # trip-weighted
        flows[label]["avg_paid_post"] = {k: float(v) for k, v in fee.items()}
    results["flows"] = flows

    (config.REPORTS / "results_congestion.json").write_text(json.dumps(results, indent=1))
    return results


if __name__ == "__main__":
    r = run()
    print(json.dumps({k: v for k, v in r.items() if k != "crz_zone_names"}, indent=1)[:6000])
