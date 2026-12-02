"""Statistical estimators recover effects planted in synthetic data."""
import json

import numpy as np
import pandas as pd
import pytest
import statsmodels.formula.api as smf

from cityflow.analysis import congestion_did as did
from cityflow.analysis import weather_effects


def panel(effect=0.10, n_units=12, seed=0, trend=0.0):
    """Zone-day panel: half the units treated, a post-period lift of `effect`."""
    rng = np.random.default_rng(seed)
    dates = list(pd.date_range("2024-01-05", "2024-03-30")) + list(pd.date_range("2025-01-05", "2025-03-30"))
    rows = []
    for u in range(n_units):
        level = rng.uniform(200, 2000)
        treated = u < n_units // 2
        for d in dates:
            post = d.year == 2025
            season = 1 + 0.2 * np.sin(d.dayofyear / 58)
            mult = (1 + effect) if (treated and post) else 1.0
            mult *= (1 + trend) if post else 1.0
            y = level * season * mult * rng.lognormal(0, 0.03)
            rows.append({"zone_id": u, "date": d, "post": post, "treated": treated, "trips": y})
    return pd.DataFrame(rows)


@pytest.mark.parametrize("effect", [-0.05, 0.0, 0.10])
def test_zone_level_did_recovers_planted_effect(effect):
    r = did.did(panel(effect), "trips", "zone_id", "date")
    assert r["effect_pct"] == pytest.approx(effect * 100, abs=1.0)
    lo, hi = r["ci95_pct"]
    assert lo < effect * 100 < hi


@pytest.mark.parametrize("effect", [-0.04, 0.08])
def test_aggregate_did_recovers_planted_effect(effect):
    r = did.did_aggregate(panel(effect), "trips")
    assert r["effect_pct"] == pytest.approx(effect * 100, abs=1.0)
    assert len(r["by_month"]) == 3


def test_common_shocks_cancel_out():
    r = did.did_aggregate(panel(0.0, trend=0.25), "trips")  # everyone +25% in 2025
    assert abs(r["effect_pct"]) < 1.0


def test_twoway_demeaning_matches_full_dummy_regression():
    p = panel(0.07, n_units=6).query("date < '2024-02-15' or (date >= '2025-01-05' and date < '2025-02-15')")
    p = p.assign(ly=np.log(p.trips + 1), tp=(p.treated & p.post).astype(float))
    full = smf.ols("ly ~ tp + C(zone_id) + C(date)", data=p).fit().params["tp"]
    fast = did.did(p, "trips", "zone_id", "date")["beta"]
    assert fast == pytest.approx(full, rel=1e-8)


def test_balance_fills_missing_days_with_zero():
    p = panel(0.0, n_units=2).iloc[:-5]  # drop the last unit's last days
    b = did.balance(p, "zone_id", ["trips"])
    assert len(b) == 2 * p.date.nunique()
    assert (b.trips == 0).sum() == 5


def test_raw_change_reports_both_groups():
    r = did.raw_change(panel(0.10), "trips")
    assert r["crz"]["pct"] > r["control"]["pct"]


def test_two_segment_speed_did():
    rng = np.random.default_rng(3)
    rows = []
    for d in list(pd.date_range("2024-01-05", "2024-02-28")) + list(pd.date_range("2025-01-05", "2025-02-28")):
        for h in range(7, 20):
            for treated in (True, False):
                base = 8.0 if treated else 10.0
                mph = base * (1.05 if treated and d.year == 2025 else 1.0) * rng.lognormal(0, .02)
                rows.append({"cell": f"{d:%Y-%m-%d}_{h}", "date": d, "post": d.year == 2025,
                             "treated": treated, "speed_mph": mph, "trips": 50})
    r = did.did_two_segments(pd.DataFrame(rows))
    assert r["effect_pct"] == pytest.approx(5.0, abs=0.5)


def test_event_study_is_flat_before_and_shows_effect_after():
    es = did.event_study(panel(0.10, n_units=10), "trips")
    pre = es[es.month < "2025-01"]
    post = es[es.month >= "2025-01"]
    assert pre.coef_pct.abs().max() < 2.0
    assert post.coef_pct.mean() == pytest.approx(10.0, abs=2.0)


def test_congestion_study_runs_on_the_built_lake(built_lake, monkeypatch):
    monkeypatch.setattr(did.config, "EXPORT_DIR", built_lake["export"])
    monkeypatch.setattr(did.config, "REPORTS", built_lake["base"] / "reports")
    (built_lake["base"] / "reports").mkdir(exist_ok=True)
    r = did.run()
    assert set(r) >= {"taxi", "fhvhv_january", "speed", "subway", "flows", "crz_zone_ids"}
    assert set(r["crz_zone_ids"]) >= {161, 162}
    # synthetic subway: every station +8% -> no toll-specific effect
    assert abs(r["subway"]["did_vs_rest_of_system"]["effect_pct"]) < 0.5
    saved = json.loads((built_lake["base"] / "reports" / "results_congestion.json").read_text())
    assert saved["taxi"]["raw_pickups"]["crz"]["pre"] > 0


# ---------------------------------------------------------------- weather
def test_weather_model_recovers_rain_and_holiday_effects(tmp_path, monkeypatch):
    rng = np.random.default_rng(5)
    hours = list(pd.date_range("2024-01-01", "2024-06-30 23:00", freq="h")) + \
        list(pd.date_range("2025-01-01", "2025-06-30 23:00", freq="h"))
    rows = []
    for h in hours:
        rain = rng.random() < 0.08
        heavy = rain and rng.random() < 0.2
        holiday = h.normalize() in set(weather_effects.HOLIDAYS)
        base = 2000 + 3000 * np.exp(-((h.hour - 18) ** 2) / 20) + (300 if h.dayofweek < 5 else 0)
        trips = base * (1.06 if rain else 1) * (0.9 if holiday else 1) * rng.lognormal(0, 0.02)
        for svc, share in (("yellow", 0.95), ("green", 0.05)):
            rows.append({"hour_ts": h, "service": svc, "trips": trips * share,
                         "median_speed_mph": 10 * (0.96 if rain else 1), "precipitation": 3.0 if heavy else (1.0 if rain else 0.0),
                         "snowfall": 0.0, "temperature_2m": 12.0, "subway_entries": 50_000.0})
    pd.DataFrame(rows).to_csv(tmp_path / "citywide_hour.csv", index=False)
    pd.DataFrame({"zone": ["A"], "borough": ["Manhattan"], "total": [1]}).to_csv(
        tmp_path / "top_zones.csv", index=False)
    monkeypatch.setattr(weather_effects.config, "EXPORT_DIR", tmp_path)
    monkeypatch.setattr(weather_effects.config, "REPORTS", tmp_path)
    out = weather_effects.run()
    assert out["taxi_trips"]["rain"]["pct"] == pytest.approx(6.0, abs=1.0)
    assert out["taxi_trips"]["holiday"]["pct"] == pytest.approx(-10.0, abs=2.0)
    assert out["taxi_speed"]["rain"]["pct"] == pytest.approx(-4.0, abs=1.0)
    assert out["top_zones"][0]["zone"] == "A"


def test_mean_speed_is_trip_weighted_and_handles_missing():
    s = pd.DataFrame({"segment": ["within_crz"] * 2, "post": [True, True],
                      "miles": [10.0, 30.0], "minutes": [60.0, 120.0]})
    assert did.mean_speed(s, "within_crz", True) == pytest.approx(40 / 3)  # 40 mi in 3 h
    assert np.isnan(did.mean_speed(s, "within_crz", False))


def test_two_segment_did_returns_none_when_too_sparse():
    tiny = pd.DataFrame({"cell": ["a"], "date": [pd.Timestamp("2025-01-06")], "post": [True],
                         "treated": [True], "speed_mph": [8.0], "trips": [5]})
    assert did.did_two_segments(tiny) is None
