"""Report and slide figures (PNG, 200 dpi) from Gold tables and result JSON."""
from __future__ import annotations

import json

import geopandas as gpd
import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.colors import TwoSlopeNorm  # noqa: E402

from cityflow import config  # noqa: E402

BLUE, ORANGE, AQUA, YELLOW, RED = "#257de0", "#f47230", "#00b894", "#f2a600", "#ec4647"
INK, INK2, GRID, MUTED = "#191919", "#666666", "#e6e6e6", "#9c9c9c"

plt.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": GRID, "axes.labelcolor": INK2,
    "axes.titlesize": 12, "axes.titleweight": "bold", "axes.titlecolor": INK, "axes.titlelocation": "left",
    "axes.titlepad": 10,
    "xtick.color": INK2, "ytick.color": INK2, "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8,
    "axes.spines.top": False, "axes.spines.right": False, "axes.spines.left": False,
    "legend.frameon": False, "figure.dpi": 100, "savefig.dpi": 200, "savefig.bbox": "tight",
})
G, OUT = config.EXPORT_DIR, config.FIGURES
TAXI = ["yellow", "green"]


def _save(fig, name):
    OUT.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT / f"{name}.png", facecolor="white")
    plt.close(fig)


def _note(ax, text, y=-0.16):
    ax.annotate(text, xy=(0, y), xycoords="axes fraction", fontsize=8, color=INK2, va="top")


def toll_effects(cong):
    t, sp = cong["taxi"], cong["speed"]
    rows = [
        ("Taxi drop-offs · vs rest of Manhattan", t["did_dropoffs_vs_manhattan"]),
        ("Taxi drop-offs · zone by zone", t["zone_level_dropoffs_vs_manhattan"]),
        ("Taxi drop-offs · vs outside Manhattan", t["did_dropoffs_vs_outside_manhattan"]),
    ]
    if "fhvhv_january" in cong:
        rows += [("Uber/Lyft pickups (Jan only)", cong["fhvhv_january"]["did_pickups_vs_manhattan"])]
    rows += [("Taxi speed in zone", sp["taxi"]["did"])]
    if "fhvhv_january" in sp:
        rows += [("Uber/Lyft speed in zone (Jan only)", sp["fhvhv_january"]["did"])]
    rows += [("Subway entries · zone totals", cong["subway"]["did_vs_rest_of_system"]),
             ("Subway entries · station by station", cong["subway"]["station_level_vs_rest_of_system"])]
    fig, ax = plt.subplots(figsize=(7.5, 4.2))
    for i, (_lab, r) in enumerate(rows[::-1]):
        lo, hi = r["ci95_pct"]
        c = MUTED if lo < 0 < hi else (BLUE if r["effect_pct"] >= 0 else RED)
        ax.plot([lo, hi], [i, i], color=MUTED, lw=2, solid_capstyle="round")
        ax.scatter(r["effect_pct"], i, s=60, color=c, zorder=3, edgecolor="white", linewidth=1.5)
        ax.annotate(f"{r['effect_pct']:+.1f}%", (hi, i), xytext=(6, 0),
                    textcoords="offset points", va="center", fontsize=9, color=INK)
    ax.set_yticks(range(len(rows)), [r[0] for r in rows[::-1]])
    ax.axvline(0, color=INK2, lw=0.8)
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("Difference-in-differences estimate (%, 95% CI; grey dot = CI includes 0)")
    ax.set_title("Congestion pricing: estimated effects in the toll zone")
    _note(ax, "Jan 5–Jun 30, 2025 vs same days 2024; Uber/Lyft January only. Speed may be understated if the\n"
              "comparison area also sped up. Subway data counts entries only, so it cannot show riders switching\n"
              "to the subway to reach the zone.")
    _save(fig, "fig_toll_effects")


def event_study(cong):
    g = pd.read_csv(G / "daily_gap_taxi_dropoffs.csv", parse_dates=["date"])
    g["year"], g["week"] = g.date.dt.year, g.date.dt.isocalendar().week.astype(int)
    g["ratio"] = np.exp(g.gap)
    w = g[g.week.between(2, 26)].groupby(["year", "week"]).ratio.mean().unstack(0)
    bm = pd.DataFrame(cong["taxi"]["did_dropoffs_vs_manhattan"]["by_month"])
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(9, 3.2), gridspec_kw={"width_ratios": [1.5, 1]})
    for y, c in [(2024, MUTED), (2025, BLUE)]:
        a1.plot(w.index, w[y], color=c, lw=2)
        a1.annotate(str(y), (w.index[-1], w[y].iloc[-1]), xytext=(5, 0), textcoords="offset points",
                    va="center", fontsize=9, color=INK)
    a1.set_xlabel("Week of year")
    a1.set_ylabel("Toll-zone ÷ rest-of-Manhattan")
    a1.set_title("Taxi drop-offs: toll zone relative to rest of Manhattan", fontsize=10.5)
    x = np.arange(len(bm))
    a2.bar(x, bm.effect_pct, color=BLUE, width=0.6)
    a2.errorbar(x, bm.effect_pct, yerr=[bm.effect_pct - bm.lo, bm.hi - bm.effect_pct], fmt="none",
                ecolor=INK2, lw=1)
    a2.axhline(0, color=INK2, lw=0.8)
    a2.set_xticks(x, ["Jan", "Feb", "Mar", "Apr", "May", "Jun"])
    a2.set_ylabel("2025 vs 2024 (%)")
    a2.set_title("Estimated effect by month", fontsize=10.5)
    a2.grid(axis="x", visible=False)
    fig.tight_layout()
    _note(a1, "Same seasonal shape both years; 2025 sits higher in Jan–Apr, the gap closes by June. Bars: 95% CI.", y=-0.25)
    _save(fig, "fig_event_study")


def speed_by_hour():
    sh = pd.read_csv(G / "segment_hour.csv", parse_dates=["date"])
    sh = sh[sh.service.isin(TAXI) & (sh.segment == "within_crz") & (sh.date.dt.dayofweek < 5)]
    sh = sh[sh.date.dt.strftime("%m-%d").between("01-05", "06-30")]
    sh["year"] = sh.date.dt.year
    g = sh.groupby(["year", "hour"]).agg(m=("miles", "sum"), t=("minutes", "sum"))
    g["mph"] = g.m / (g.t / 60)
    fig, ax = plt.subplots(figsize=(7.5, 3.2))
    for y, c in [(2024, MUTED), (2025, BLUE)]:
        s = g.loc[y]
        ax.plot(s.index, s.mph, color=c, lw=2, label=str(y))
    ax.set_xticks(range(0, 24, 3), [f"{h}:00" for h in range(0, 24, 3)])
    ax.set_ylabel("Average speed (mph)")
    ax.legend(loc="upper center", ncol=2)
    ax.set_title("Weekday taxi speed for trips inside the toll zone, by hour")
    _note(ax, "Yellow + green taxi trips starting and ending in the zone; Jan 5 – Jun 30 of each year.")
    _save(fig, "fig_speed_by_hour")


def weekly_yoy():
    zd = pd.read_csv(G / "zone_day.csv", parse_dates=["date"])
    crz = pd.read_csv(G / "crz_zones.csv")
    ids = set(crz.loc[crz.in_crz, "zone_id"])
    man = set(crz.loc[crz.borough == "Manhattan", "zone_id"]) - ids
    zd = zd[zd.service.isin(TAXI)]
    zd["area"] = np.where(zd.zone_id.isin(ids), "Toll zone", np.where(zd.zone_id.isin(man), "Rest of Manhattan", "Outside Manhattan"))
    zd["year"], zd["week"] = zd.date.dt.year, zd.date.dt.isocalendar().week.astype(int)
    w = zd[zd.week.between(2, 26)].groupby(["area", "year", "week"]).dropoffs.sum().unstack("year")
    w["yoy"] = (w[2025] / w[2024] - 1) * 100
    fig, ax = plt.subplots(figsize=(7.5, 3.2))
    for a, c in [("Toll zone", BLUE), ("Rest of Manhattan", ORANGE), ("Outside Manhattan", AQUA)]:
        s = w.loc[a, "yoy"]
        ax.plot(s.index, s.values, color=c, lw=2, label=a)
    ax.axhline(0, color=INK2, lw=0.8)
    ax.set_xlabel("Week of year")
    ax.set_ylabel("% change vs same week 2024")
    ax.legend(loc="lower left", ncol=3)
    ax.set_title("Taxi drop-offs, 2025 vs 2024, by area")
    _save(fig, "fig_weekly_yoy")


def subway_yoy():
    sd = pd.read_csv(G / "station_day.csv", parse_dates=["date"]).dropna(subset=["zone_id"])
    sd["year"], sd["week"] = sd.date.dt.year, sd.date.dt.isocalendar().week.astype(int)
    w = sd[sd.week.between(2, 26)].groupby(["in_crz", "year", "week"]).ridership.sum().unstack("year")
    w["yoy"] = (w[2025] / w[2024] - 1) * 100
    fig, ax = plt.subplots(figsize=(7.5, 3.0))
    for f, lab, c in [(True, "Stations in toll zone", BLUE), (False, "All other stations", ORANGE)]:
        s = w.loc[f, "yoy"]
        ax.plot(s.index, s.values, color=c, lw=2, label=lab)
    ax.axhline(0, color=INK2, lw=0.8)
    ax.set_xlabel("Week of year")
    ax.set_ylabel("% change vs same week 2024")
    ax.legend(loc="upper left", ncol=2)
    ax.set_title("Subway entries, 2025 vs 2024")
    _save(fig, "fig_subway_yoy")


def weather_bars(wx):
    keys = [("rain", "Light/moderate rain"), ("heavy_rain", "Heavy rain (>2.5 mm/h)"),
            ("snow", "Snowfall"), ("holiday", "Federal holiday")]
    fig, axes = plt.subplots(1, 2, figsize=(8, 2.9), sharey=True)
    for ax, (k, title) in zip(axes, [("taxi_trips", "Taxi trips"), ("taxi_speed", "Taxi speed")]):
        vals = [wx[k][kk]["pct"] for kk, _ in keys]
        lo = [wx[k][kk]["ci95"][0] for kk, _ in keys]
        hi = [wx[k][kk]["ci95"][1] for kk, _ in keys]
        y = np.arange(len(keys))[::-1]
        ax.barh(y, vals, color=[BLUE if v >= 0 else RED for v in vals], height=0.55)
        ax.errorbar(vals, y, xerr=[np.array(vals) - lo, np.array(hi) - vals], fmt="none", ecolor=INK2, lw=1)
        for yy, v in zip(y, vals):
            ax.annotate(f"{v:+.1f}%", (max(v, 0), yy), xytext=(4, 0), textcoords="offset points",
                        va="center", fontsize=9)
        ax.axvline(0, color=INK2, lw=0.8)
        ax.set_title(title)
        ax.grid(axis="y", visible=False)
        ax.set_yticks(y, [lab for _, lab in keys])
    fig.suptitle("Effect of weather and holidays vs. a normal hour at the same time of week",
                 x=0.01, ha="left", fontweight="bold", fontsize=12)
    fig.tight_layout()
    _save(fig, "fig_weather")


def demand_heatmap():
    p = pd.read_csv(G / "hour_profile.csv")
    m = p.pivot(index="dow", columns="hour", values="trips")
    m.index = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]
    fig, ax = plt.subplots(figsize=(8, 2.8))
    im = ax.imshow(m.values, aspect="auto", cmap="Blues")
    ax.set_yticks(range(7), m.index)
    ax.set_xticks(range(0, 24, 2), [f"{h}" for h in range(0, 24, 2)])
    ax.set_xlabel("Hour of day")
    ax.grid(False)
    cb = fig.colorbar(im, ax=ax, pad=0.01)
    cb.set_label("avg taxi trips / hour", color=INK2)
    cb.outline.set_visible(False)
    ax.set_title("When New Yorkers take taxis (yellow + green, average trips per hour)")
    _save(fig, "fig_demand_heatmap")


def change_map():
    zd = pd.read_csv(G / "zone_day.csv", parse_dates=["date"])
    zd = zd[zd.service.isin(TAXI) & zd.date.dt.strftime("%m-%d").between("01-05", "06-30")]
    a = zd.groupby([zd.date.dt.year.rename("y"), "zone_id"]).dropoffs.sum().unstack(0).fillna(0)
    a = a[a[2024] >= 2000]
    a["chg"] = (a[2025] / a[2024] - 1) * 100
    zones = gpd.read_file(G / "taxi_zones.geojson").rename(columns={"LocationID": "zone_id"})
    zones["zone_id"] = zones.zone_id.astype(int)
    m = zones.merge(a[["chg"]], left_on="zone_id", right_index=True, how="left")
    crz = pd.read_csv(G / "crz_zones.csv")
    inside = zones[zones.zone_id.isin(crz.loc[crz.in_crz, "zone_id"])].to_crs(2263)
    outline = gpd.GeoSeries([inside.buffer(150).union_all().buffer(-150)], crs=2263).to_crs(4326)
    fig, axes = plt.subplots(1, 2, figsize=(9, 5.2), gridspec_kw={"width_ratios": [1.15, 1]})
    norm = TwoSlopeNorm(vmin=-40, vcenter=0, vmax=40)
    for ax, (bounds, title) in zip(axes, [(None, "All of NYC"), ((-74.03, 40.69, -73.92, 40.82), "Manhattan")]):
        zones.plot(ax=ax, color="#f3f3f3", edgecolor="white", linewidth=0.3)
        m.dropna(subset=["chg"]).plot(ax=ax, column="chg", cmap="RdBu", norm=norm, edgecolor="white", linewidth=0.3)
        outline.boundary.plot(ax=ax, color=INK, linewidth=1.2)
        if bounds:
            ax.set_xlim(bounds[0], bounds[2])
            ax.set_ylim(bounds[1], bounds[3])
        ax.set_axis_off()
        ax.set_title(title, fontsize=10)
    sm = plt.cm.ScalarMappable(norm=norm, cmap="RdBu")
    cb = fig.colorbar(sm, ax=axes, orientation="horizontal", fraction=0.04, pad=0.02, shrink=0.6)
    cb.set_label("% change in taxi drop-offs, Jan–Jun 2025 vs 2024 (black outline = toll zone)", color=INK2)
    cb.outline.set_visible(False)
    fig.suptitle("Where taxi demand moved", x=0.02, ha="left", fontweight="bold", fontsize=12)
    _save(fig, "fig_change_map")


def _ticks(per_group: int) -> list[float]:
    return [g * (per_group + 0.5) + i for g in range(2) for i in range(per_group)]


def forecast_figs(fc):
    rows = [("Same hour last week", "seasonal_naive", MUTED), ("Last hour", "persistence", MUTED),
            (f"Blend of the two (a={fc['h1'].get('blend_alpha', 0.5):.2f})", "blend", INK2),
            ("CityFlow GBT", "gbt", BLUE)]
    fig, ax = plt.subplots(figsize=(7.5, 3.6))
    labels, x = [], 0
    for h in ("h1", "h3"):
        t = fc[h]["test"]
        for name, key, c in rows:
            if key not in t:
                continue
            v = t[key]["wape"] * 100
            ax.barh(x, v, color=c, height=0.6)
            ax.annotate(f"{v:.1f}%", (v, x), xytext=(4, 0), textcoords="offset points", va="center", fontsize=9)
            labels.append(f"{h[1]}h ahead · {name}")
            x += 1
        x += 0.5
    ax.set_yticks(_ticks(len(labels) // 2), labels)
    ax.invert_yaxis()
    ax.grid(axis="y", visible=False)
    ax.set_xlabel("Weighted absolute % error (WAPE), test month — lower is better")
    ax.set_title("Forecast accuracy vs. simple baselines")
    _save(fig, "fig_forecast_accuracy")

    p = G / "forecast_test_h1.csv"
    f = pd.read_csv(p if p.exists() else G / "forecast_sample_h1.csv", parse_dates=["target_ts"])
    zones = pd.read_csv(G / "zone_centroids.csv").set_index("zone_id")
    zid = f.groupby("zone_id").target.sum().idxmax()
    s = f[(f.zone_id == zid)].sort_values("target_ts")
    start = s.target_ts.min().normalize()
    start += pd.Timedelta(days=(7 - start.dayofweek) % 7)          # first Monday
    s = s[(s.target_ts >= start) & (s.target_ts < start + pd.Timedelta(days=7))]
    fig, ax = plt.subplots(figsize=(7.5, 2.9))
    ax.plot(s.target_ts, s.target, color=INK, lw=1.6, label="Actual")
    ax.plot(s.target_ts, s.prediction, color=BLUE, lw=1.6, label="CityFlow (1h ahead)")
    ax.plot(s.target_ts, s.baseline, color=ORANGE, lw=1.2, ls=":", label="Same hour last week")
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.12), ncol=3)
    ax.set_ylabel("pickups / hour")
    ax.set_title(f"Forecast vs. actual: {zones.loc[zid, 'zone']}, week of {start:%d %B %Y}")
    import matplotlib.dates as mdates
    ax.xaxis.set_major_locator(mdates.DayLocator())
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%a %d"))
    _save(fig, "fig_forecast_example")


def quality():
    q = pd.DataFrame(json.loads((G / "pipeline_quality.json").read_text()))
    rules = [c for c in q.columns if c not in ("service", "year_month", "rows_in", "rows_rejected")]
    by = q.groupby("service")[rules + ["rows_in"]].sum()
    pct = by[rules].div(by.rows_in, axis=0) * 100
    fig, ax = plt.subplots(figsize=(7.5, 2.8))
    colors = {"yellow": YELLOW, "green": AQUA, "fhvhv": BLUE}
    w = 0.25
    for i, s in enumerate(pct.index):
        ax.bar(np.arange(len(rules)) + (i - 1) * w, pct.loc[s], width=w - 0.02, color=colors.get(s, MUTED),
               label={"fhvhv": "Uber/Lyft"}.get(s, s.capitalize() + " taxi"))
    ax.set_xticks(range(len(rules)), [r.replace("_", " ") for r in rules], fontsize=8)
    ax.set_ylabel("% of raw rows")
    ax.legend(ncol=3, loc="upper right")
    ax.set_title("Rows failing each data-quality rule (a row can fail several)")
    _save(fig, "fig_quality")


def main():
    cong = json.loads((config.REPORTS / "results_congestion.json").read_text())
    wx = json.loads((config.REPORTS / "results_weather.json").read_text())
    toll_effects(cong)
    event_study(cong)
    speed_by_hour()
    weekly_yoy()
    subway_yoy()
    weather_bars(wx)
    demand_heatmap()
    change_map()
    quality()
    p = config.REPORTS / "results_forecast.json"
    if p.exists():
        forecast_figs(json.loads(p.read_text()))
    print(sorted(x.name for x in OUT.glob("*.png")))


if __name__ == "__main__":
    main()
