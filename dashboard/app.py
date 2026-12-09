"""CityFlow executive dashboard (Streamlit).

Reads the PostgreSQL serving layer. If PostgreSQL is not reachable (e.g. a
reviewer opening the app without the Docker stack), it falls back to the
Gold files in the lakehouse so every page still renders.

    streamlit run dashboard/app.py
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from cityflow import config  # noqa: E402

BLUE, ORANGE, AQUA, YELLOW, RED, GRAY = "#257de0", "#f47230", "#00b894", "#f2a600", "#ec4647", "#9c9c9c"
LAYOUT = dict(template="plotly_white", font=dict(family="Inter, Helvetica, Arial", size=13, color="#191919"),
              margin=dict(l=10, r=10, t=40, b=10), hovermode="x unified",
              legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0))

st.set_page_config(page_title="CityFlow | NYC Mobility Intelligence", layout="wide")


# ---------------------------------------------------------------- data access
@st.cache_resource
def _pg():
    try:
        import psycopg2
        c = psycopg2.connect(config.PG_DSN, connect_timeout=2)
        c.autocommit = True
        return c
    except Exception:
        return None


def q(sql: str) -> pd.DataFrame | None:
    conn = _pg()
    if conn is None:
        return None
    try:
        return pd.read_sql(sql, conn)
    except Exception:
        return None


@st.cache_data(ttl=600)
def zones() -> pd.DataFrame:
    d = q("SELECT * FROM zones")
    if d is None:
        d = pd.read_csv(config.EXPORT_DIR / "crz_zones.csv").merge(
            pd.read_csv(config.EXPORT_DIR / "zone_centroids.csv")[["zone_id", "lat", "lon"]], on="zone_id")
    return d


@st.cache_data(ttl=600)
def zone_day() -> pd.DataFrame:
    d = q("SELECT * FROM zone_day")
    if d is None:
        d = pd.read_csv(config.EXPORT_DIR / "zone_day.csv")
    d["date"] = pd.to_datetime(d["date"])
    return d


@st.cache_data(ttl=600)
def segment_day() -> pd.DataFrame:
    d = q("SELECT * FROM segment_day")
    if d is None:
        sh = pd.read_csv(config.EXPORT_DIR / "segment_hour.csv")
        d = sh.groupby(["segment", "service", "date"], as_index=False).agg(
            trips=("trips", "sum"), miles=("miles", "sum"), minutes=("minutes", "sum"))
        d["speed_mph"] = d.miles / (d.minutes / 60)
    d["date"] = pd.to_datetime(d["date"])
    return d


@st.cache_data(ttl=600)
def forecasts() -> pd.DataFrame | None:
    d = q("SELECT * FROM forecasts")
    if d is None:
        frames = []
        for h in config.FORECAST_HORIZONS:
            p = config.EXPORT_DIR / f"forecast_test_h{h}.csv"
            if p.exists():
                f = pd.read_csv(p).rename(columns={"target": "actual", "prediction": "predicted"})
                f["horizon_h"] = h
                frames.append(f)
        d = pd.concat(frames) if frames else None
    if d is not None:
        d["target_ts"] = pd.to_datetime(d["target_ts"])
    return d


def results(name: str) -> dict:
    p = config.REPORTS / f"results_{name}.json"
    return json.loads(p.read_text()) if p.exists() else {}


@st.cache_data
def geojson() -> dict:
    return json.loads((config.EXPORT_DIR / "taxi_zones.geojson").read_text())


# ---------------------------------------------------------------- layout
st.title("CityFlow")
st.caption("NYC mobility intelligence: taxi, ride-hail and subway demand, the congestion toll, "
           "and short-term demand forecasts. Source: NYC TLC, MTA, Open-Meteo.")
if _pg() is None:
    st.info("PostgreSQL not reachable: showing results from the lakehouse Gold files.")

cong, fc, wx = results("congestion"), results("forecast"), results("weather")
tabs = st.tabs(["Executive summary", "Congestion pricing", "Demand map", "Forecast",
                "Live stream", "Pipeline health"])

# ---- 1. executive summary
with tabs[0]:
    c1, c2, c3, c4 = st.columns(4)
    if cong:
        # Lead with the result that holds up: the trip-count estimate changes sign
        # with the comparison group (see the Congestion pricing tab), speed does not.
        sp = cong["speed"]["taxi"]
        c1.metric("Taxi speed inside the zone (toll effect)", f"{sp['did']['effect_pct']:+.1f}%",
                  help="Difference-in-differences vs. Manhattan outside the toll zone, Jan-Jun 2025 vs 2024. "
                       "Trip counts are not shown here: that estimate flips sign with the comparison group.")
        c2.metric("Average taxi speed in the zone", f"{sp['within_crz_post_mph']:.1f} mph",
                  f"{(sp['within_crz_post_mph'] / sp['within_crz_pre_mph'] - 1) * 100:+.1f}% vs 2024")
        sw = cong["subway"]["did_vs_rest_of_system"]
        c3.metric("Subway entries at toll-zone stations", f"{sw['effect_pct']:+.1f}%",
                  help="Inconclusive: MTA counts entries only, so riders switching to the subway "
                       "to reach the zone are counted at stations outside it.")
    if fc:
        h1 = fc["h1"]["test"]
        c4.metric("1-hour forecast error (MAE, trips/zone-hour)", f"{h1['gbt']['mae']:.2f}",
                  f"{-fc['h1']['test_mae_improvement_vs_best_baseline_pct']:.1f}% vs. best simple rule", delta_color="inverse")

    zd = zone_day()
    z = zones()
    crz_ids = set(z.loc[z.in_crz, "zone_id"])
    daily = zd.assign(area=zd.zone_id.isin(crz_ids).map({True: "Toll zone (CRZ)", False: "Rest of NYC"}))
    daily = daily[daily.service.isin(["yellow", "green"])].groupby(["date", "area"], as_index=False).dropoffs.sum()
    daily["year"] = daily.date.dt.year.astype(str)
    daily["doy"] = daily.date.dt.dayofyear
    daily["week"] = daily.date.dt.isocalendar().week.astype(int)
    wk = daily.groupby(["year", "week", "area"], as_index=False).dropoffs.mean()
    fig = px.line(wk[wk.area == "Toll zone (CRZ)"], x="week", y="dropoffs", color="year",
                  color_discrete_map={"2024": GRAY, "2025": BLUE},
                  labels={"dropoffs": "Avg daily taxi drop-offs", "week": "Week of year"},
                  title="Taxi trips ending inside the toll zone: 2025 vs 2024 (weekly average)")
    fig.update_layout(**LAYOUT)
    st.plotly_chart(fig, use_container_width=True)

# ---- 2. congestion pricing
with tabs[1]:
    if cong:
        st.subheader("What changed after tolling started on 5 Jan 2025")
        rows = []
        for label, key in [("Taxi pickups in zone", ("taxi", "did_pickups_vs_manhattan")),
                           ("Taxi drop-offs in zone", ("taxi", "did_dropoffs_vs_manhattan")),
                           ("Uber/Lyft pickups (Jan)", ("fhvhv_january", "did_pickups_vs_manhattan")),
                           ("Uber/Lyft drop-offs (Jan)", ("fhvhv_january", "did_dropoffs_vs_manhattan")),
                           ("Subway entries", ("subway", "did_vs_rest_of_system"))]:
            r = cong.get(key[0], {}).get(key[1])
            if r:
                rows.append({"measure": label, "effect": r["effect_pct"], "lo": r["ci95_pct"][0],
                             "hi": r["ci95_pct"][1]})
        for lab, k in [("Taxi speed in zone", "taxi"), ("Uber/Lyft speed in zone (Jan)", "fhvhv_january")]:
            r = cong["speed"].get(k, {}).get("did")
            if r:
                rows.append({"measure": lab, "effect": r["effect_pct"], "lo": r["ci95_pct"][0],
                             "hi": r["ci95_pct"][1]})
        e = pd.DataFrame(rows)
        fig = go.Figure(go.Scatter(
            x=e.effect, y=e.measure, mode="markers",
            marker=dict(size=11, color=[BLUE if v >= 0 else RED for v in e.effect]),
            error_x=dict(type="data", symmetric=False, array=e.hi - e.effect, arrayminus=e.effect - e.lo,
                         color=GRAY, thickness=2),
            hovertemplate="%{y}: %{x:.1f}%<extra></extra>"))
        fig.add_vline(x=0, line_color="#bbb")
        fig.update_layout(**{**LAYOUT, "hovermode": "closest"},
                          title="Estimated toll effect (difference-in-differences, 95% CI)",
                          xaxis_title="% change attributable to the toll", height=380)
        st.plotly_chart(fig, use_container_width=True)
        st.dataframe(e.round(1), hide_index=True)

        es = pd.read_csv(config.EXPORT_DIR / "event_study_taxi_dropoffs_zone_level.csv")
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=es.month, y=es.hi, line=dict(width=0), showlegend=False, hoverinfo="skip"))
        fig.add_trace(go.Scatter(x=es.month, y=es.lo, fill="tonexty", fillcolor="rgba(37,125,224,.15)",
                                 line=dict(width=0), name="95% CI", hoverinfo="skip"))
        fig.add_trace(go.Scatter(x=es.month, y=es.coef_pct, mode="lines+markers", name="toll-zone gap",
                                 line=dict(color=BLUE, width=2), marker=dict(size=8)))
        fig.add_hline(y=0, line_color="#bbb")
        fig.update_layout(**LAYOUT, title="Event study: toll-zone drop-offs vs other Manhattan zones, zone level "
                          "(Jan 2024 = 0)", yaxis_title="% difference", xaxis_type="category")
        st.plotly_chart(fig, use_container_width=True)

    sd = segment_day()
    sd = sd[sd.service.isin(["yellow", "green"]) & sd.segment.isin(["within_crz", "manhattan_outside_crz"])]
    sd = sd.assign(week=sd.date.dt.to_period("W").dt.start_time).groupby(["week", "segment"]).apply(
        lambda x: (x.speed_mph * x.trips).sum() / x.trips.sum()).rename("mph").reset_index()
    fig = px.line(sd, x="week", y="mph", color="segment",
                  color_discrete_map={"within_crz": BLUE, "manhattan_outside_crz": ORANGE},
                  labels={"mph": "Average taxi speed (mph)", "week": ""},
                  title="Taxi speed: trips within the toll zone vs. other Manhattan trips")
    fig.update_layout(**LAYOUT)
    st.plotly_chart(fig, use_container_width=True)

# ---- 3. demand map
with tabs[2]:
    zd = zone_day()
    svc = st.selectbox("Service", ["yellow", "green", "fhvhv"], index=0)
    yr = st.radio("Period", ["2024 (Jan-Jun)", "2025 (Jan-Jun)", "Change 2025 vs 2024"], horizontal=True)
    s = zd[zd.service == svc]
    if svc == "fhvhv":
        s = s[s.date.dt.month == 1]
        st.caption("Uber/Lyft data loaded for January only.")
    a = s.groupby([s.date.dt.year.rename("yr"), "zone_id"]).pickups.mean().unstack(0).fillna(0)
    z = zones().set_index("zone_id")
    if yr.startswith("Change"):
        a = a[(a[2024] >= 10)]
        val = (a[2025] / a[2024] - 1) * 100
        m = pd.DataFrame({"zone_id": val.index, "value": val.values.clip(-60, 60)})
        scale, mid, title = "RdBu", 0, "% change in daily pickups"
    else:
        y = 2024 if yr.startswith("2024") else 2025
        m = pd.DataFrame({"zone_id": a.index, "value": a[y].values})
        scale, mid, title = "Blues", None, "Average daily pickups"
    m["zone"] = m.zone_id.map(z["zone"])
    map_kw = dict(geojson=geojson(), locations="zone_id", featureidkey="properties.LocationID",
                  color="value", color_continuous_scale=scale, color_continuous_midpoint=mid,
                  zoom=9.6, center={"lat": 40.72, "lon": -73.94}, opacity=0.8, hover_name="zone",
                  labels={"value": title}, height=620)
    if hasattr(px, "choropleth_map"):        # plotly >= 5.24 (MapLibre)
        fig = px.choropleth_map(m, map_style="carto-positron", **map_kw)
    else:
        fig = px.choropleth_mapbox(m, mapbox_style="carto-positron", **map_kw)
    fig.update_layout(margin=dict(l=0, r=0, t=0, b=0))
    st.plotly_chart(fig, use_container_width=True)

# ---- 4. forecast
with tabs[3]:
    f = forecasts()
    if f is None:
        st.warning("Run `make forecast` first.")
    else:
        if fc:
            hs = [k for k in ("h1", "h2", "h3") if k in fc]
            cols = st.columns(len(hs))
            for i, h in enumerate(hs):
                if h in fc:
                    t = fc[h]["test"]
                    cols[i].markdown(
                        f"**{h[1]}-hour ahead (June 2025 test set)**  \n"
                        f"MAE {t['gbt']['mae']:.2f} vs baseline {t['seasonal_naive']['mae']:.2f} trips  \n"
                        f"WAPE {t['gbt']['wape'] * 100:.1f}% vs {t['seasonal_naive']['wape'] * 100:.1f}%  \n"
                        f"MAPE (zone-hours with 10+ trips) {t['gbt']['mape_ge10'] * 100:.1f}% vs "
                        f"{t['seasonal_naive']['mape_ge10'] * 100:.1f}%")
        z = zones().set_index("zone_id")
        busiest = f.groupby("zone_id").actual.sum().sort_values(ascending=False).index[:40]
        zid = st.selectbox("Zone", busiest, format_func=lambda i: f"{z.loc[i, 'zone']} ({z.loc[i, 'borough']})")
        h = st.radio("Horizon", sorted(f.horizon_h.unique()), horizontal=True,
                     format_func=lambda x: f"{x} hour")
        s = f[(f.zone_id == zid) & (f.horizon_h == h)].sort_values("target_ts")
        s = s[s.target_ts < s.target_ts.min() + pd.Timedelta(days=7)]
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=s.target_ts, y=s.actual, name="Actual", line=dict(color="#191919", width=2)))
        fig.add_trace(go.Scatter(x=s.target_ts, y=s.predicted, name="CityFlow forecast", line=dict(color=BLUE, width=2)))
        fig.add_trace(go.Scatter(x=s.target_ts, y=s.baseline, name="Same hour last week",
                                 line=dict(color=ORANGE, width=2, dash="dot")))
        fig.update_layout(**LAYOUT, title="Hourly pickups, first week of the test period", yaxis_title="trips")
        st.plotly_chart(fig, use_container_width=True)
        if fc:
            fi = pd.Series(fc[f"h{h}"]["feature_importance"]).head(10)[::-1]
            fig = px.bar(x=fi.values, y=fi.index, orientation="h", title="What drives the forecast",
                         labels={"x": "relative importance", "y": ""}, color_discrete_sequence=[BLUE])
            fig.update_layout(**{**LAYOUT, "hovermode": "closest"}, height=380)
            st.plotly_chart(fig, use_container_width=True)

# ---- 5. live stream
with tabs[4]:
    st.caption("Updated by Spark Structured Streaming every few seconds while the replay runs. "
               "Use the Rerun button (R) to refresh.")
    lw = q("SELECT * FROM live_zone_window ORDER BY window_start DESC LIMIT 5000")
    al = q("SELECT a.*, z.zone, z.borough FROM alerts a LEFT JOIN zones z USING (zone_id) "
           "ORDER BY window_start DESC LIMIT 200")
    sb = q("SELECT * FROM stream_batches ORDER BY batch_id")
    if lw is None or lw.empty:
        st.info("No streaming data yet. Start it with `docker compose --profile stream up` "
                "(or `make stream-local`).")
    else:
        c1, c2, c3 = st.columns(3)
        c1.metric("Events processed", f"{int(sb.rows_in.sum()):,}" if sb is not None else "-")
        c2.metric("Late events (after watermark)", f"{int(sb.late_rows.sum()):,}" if sb is not None else "-")
        c3.metric("Alerts raised", f"{len(al):,}" if al is not None else "0")
        city = lw.groupby("window_start", as_index=False)[["trips", "expected"]].sum().sort_values("window_start")
        fig = go.Figure()
        fig.add_trace(go.Scatter(x=city.window_start, y=city.trips, name="Live trips / 15 min",
                                 line=dict(color=BLUE, width=2)))
        fig.add_trace(go.Scatter(x=city.window_start, y=city.expected, name="Expected (history)",
                                 line=dict(color=GRAY, width=2, dash="dot")))
        fig.update_layout(**LAYOUT, title="Citywide taxi pickups, live vs. expected")
        st.plotly_chart(fig, use_container_width=True)
        if al is not None and not al.empty:
            st.subheader("Anomaly alerts")
            st.dataframe(al[["window_start", "zone", "borough", "kind", "trips", "expected", "z_score"]].round(1),
                         hide_index=True)

# ---- 6. pipeline health
with tabs[5]:
    dq = q("SELECT * FROM data_quality ORDER BY service, year_month")
    if dq is None:
        dq = pd.DataFrame(json.loads((config.EXPORT_DIR / "pipeline_quality.json").read_text()))
    dq["rejected_pct"] = dq.rows_rejected / dq.rows_in * 100
    c1, c2, c3 = st.columns(3)
    c1.metric("Raw trip records processed", f"{int(dq.rows_in.sum()):,}")
    c2.metric("Rejected by quality rules", f"{dq.rows_rejected.sum() / dq.rows_in.sum() * 100:.2f}%")
    runs = q("SELECT stage, seconds, rows_out, status, started_at FROM pipeline_runs ORDER BY started_at")
    if runs is None:
        runs = pd.DataFrame([json.loads(line) for line in open(config.EXPORT_DIR / "_pipeline_runs.jsonl") if line.strip()])
    c3.metric("Pipeline stages logged", f"{len(runs):,}")
    fig = px.bar(dq, x="year_month", y="rejected_pct", color="service", barmode="group",
                 color_discrete_map={"yellow": YELLOW, "green": AQUA, "fhvhv": BLUE},
                 labels={"rejected_pct": "% of raw rows rejected", "year_month": ""},
                 title="Data quality: share of raw records failing validation")
    fig.update_layout(**{**LAYOUT, "hovermode": "closest"})
    st.plotly_chart(fig, use_container_width=True)
    st.dataframe(runs.tail(40), hide_index=True)
