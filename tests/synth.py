"""Small synthetic copies of the real source files, with their real quirks.

* TLC yellow / green / Uber-Lyft Parquet with each service's own column names,
  the 2025-only `cbd_congestion_fee` column, an int-vs-double type change, and
  a sprinkling of bad rows (negative fares, unknown zone 264, zero distance).
* Open-Meteo CSV with its location header block and units in column names.
* MTA hourly-by-borough and daily-by-station CSVs.

Zones used: 161, 162 (Midtown, inside the toll zone), 236, 237 (Upper East
Side, Manhattan outside), 132 (JFK) and 7 (Astoria, Queens).
"""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

ZONES = pd.DataFrame({
    "LocationID": [7, 132, 161, 162, 236, 237, 264],
    "Borough": ["Queens", "Queens", "Manhattan", "Manhattan", "Manhattan", "Manhattan", "Unknown"],
    "Zone": ["Astoria", "JFK Airport", "Midtown Center", "Midtown East",
             "Upper East Side North", "Upper East Side South", "N/A"],
    "service_zone": ["Boro Zone", "Airports", "Yellow Zone", "Yellow Zone",
                     "Yellow Zone", "Yellow Zone", "N/A"],
})
CRZ = (161, 162)
OTHER = (236, 237, 132, 7)
DAYS = 8  # 5..12 January of each year


def _trips(year: int, n: int, rng: np.random.Generator, post: bool) -> pd.DataFrame:
    start = pd.Timestamp(f"{year}-01-05")
    pickup = start + pd.to_timedelta(rng.integers(0, DAYS * 24 * 3600, n), unit="s")
    zones = np.array(CRZ + OTHER)
    pu = rng.choice(zones, n, p=[.25, .2, .2, .15, .1, .1])
    intra = rng.random(n) < 0.5
    do = np.where(intra, pu, rng.choice(zones, n))
    minutes = rng.uniform(4, 40, n)
    miles = minutes / 60 * rng.uniform(6, 14, n)
    # the toll: in 2025, trips touching the zone pay a CBD fee
    touches = np.isin(pu, CRZ) | np.isin(do, CRZ)
    fee = np.where(post & touches, 0.75, 0.0)
    return pd.DataFrame({"pickup": pickup, "dropoff": pickup + pd.to_timedelta(minutes, unit="m"),
                         "pu": pu.astype("int32"), "do": do.astype("int32"),
                         "miles": miles, "fare": 3 + 2.5 * miles, "fee": fee})


def _add_bad_rows(t: pd.DataFrame) -> pd.DataFrame:
    t = t.copy()
    t.loc[0, "fare"] = -12.0          # refund
    t.loc[1, "pu"] = 264              # unknown zone
    t.loc[2, "miles"] = 0.0           # cancelled meter
    t.loc[3, "dropoff"] = t.loc[3, "pickup"] + pd.Timedelta(seconds=20)  # 20-second trip
    return t


def yellow(year: int, n: int = 1200, seed: int = 1) -> pd.DataFrame:
    rng = np.random.default_rng(seed + year)
    t = _add_bad_rows(_trips(year, n, rng, post=year >= 2025))
    df = pd.DataFrame({
        "VendorID": np.int32(2),
        "tpep_pickup_datetime": t.pickup, "tpep_dropoff_datetime": t.dropoff,
        # TLC changed passenger_count from int64 to double between years
        "passenger_count": (np.ones(len(t), dtype="int64") if year < 2025 else np.ones(len(t))),
        "trip_distance": t.miles, "RatecodeID": 1.0, "store_and_fwd_flag": "N",
        "PULocationID": t.pu, "DOLocationID": t.do, "payment_type": np.int64(1),
        "fare_amount": t.fare, "extra": 1.0, "mta_tax": 0.5, "tip_amount": 2.0,
        "tolls_amount": 0.0, "improvement_surcharge": 1.0,
        "total_amount": t.fare + 4.5 + t.fee, "congestion_surcharge": 2.5, "Airport_fee": 0.0,
    })
    if year >= 2025:
        df["cbd_congestion_fee"] = t.fee
    return df


def green(year: int, n: int = 300, seed: int = 2) -> pd.DataFrame:
    rng = np.random.default_rng(seed + year)
    t = _trips(year, n, rng, post=year >= 2025)
    df = pd.DataFrame({
        "VendorID": np.int32(2), "lpep_pickup_datetime": t.pickup, "lpep_dropoff_datetime": t.dropoff,
        "store_and_fwd_flag": "N", "RatecodeID": 1.0, "PULocationID": t.pu, "DOLocationID": t.do,
        "passenger_count": 1.0, "trip_distance": t.miles, "fare_amount": t.fare, "extra": 0.0,
        "mta_tax": 0.5, "tip_amount": 1.0, "tolls_amount": 0.0, "ehail_fee": np.nan,
        "improvement_surcharge": 1.0, "total_amount": t.fare + 2.5 + t.fee,
        "payment_type": 1.0, "trip_type": 1.0, "congestion_surcharge": 0.0,
    })
    if year >= 2025:
        df["cbd_congestion_fee"] = t.fee
    return df


def fhvhv(year: int, n: int = 900, seed: int = 3) -> pd.DataFrame:
    rng = np.random.default_rng(seed + year)
    t = _trips(year, n, rng, post=year >= 2025)
    fee = t.fee * 2  # ride-hail pays $1.50
    df = pd.DataFrame({
        "hvfhs_license_num": rng.choice(["HV0003", "HV0005"], len(t)),
        "dispatching_base_num": "B03404", "pickup_datetime": t.pickup, "dropoff_datetime": t.dropoff,
        "PULocationID": t.pu, "DOLocationID": t.do, "trip_miles": t.miles,
        "trip_time": ((t.dropoff - t.pickup).dt.total_seconds()).astype("int64"),
        "base_passenger_fare": t.fare, "tolls": 0.0, "bcf": 0.5, "sales_tax": 1.0,
        "congestion_surcharge": 2.75, "airport_fee": 0.0, "tips": 1.0, "driver_pay": t.fare * .7,
    })
    if year >= 2025:
        df["cbd_congestion_fee"] = fee
    return df


def weather_csv(years=(2024, 2025)) -> str:
    rows = []
    for y in years:
        for ts in pd.date_range(f"{y}-01-01", f"{y}-01-31 23:00", freq="h"):
            rain = 1.2 if ts.hour in (8, 9) and ts.day % 3 == 0 else 0.0
            rows.append(f"{ts:%Y-%m-%dT%H:%M},{2 + ts.hour / 6:.1f},{rain},{rain},0.0,0.0,12.0,{61 if rain else 0}")
    header = ("latitude,longitude,elevation,utc_offset_seconds,timezone,timezone_abbreviation\n"
              "40.7789,-73.9692,36.0,-18000,America/New_York,GMT-5\n\n"
              "time,temperature_2m (°C),precipitation (mm),rain (mm),snowfall (cm),"
              "snow_depth (m),wind_speed_10m (km/h),weather_code (wmo code)\n")
    return header + "\n".join(rows) + "\n"


STATIONS = pd.DataFrame({
    "station_complex_id": ["611", "610", "461", "1"],
    "station_complex": ["Times Sq-42 St", "Grand Central-42 St", "86 St (4,5,6)", "Astoria-Ditmars Blvd"],
    "borough": ["Manhattan", "Manhattan", "Manhattan", "Queens"],
    "lat": [40.7558, 40.7519, 40.7795, 40.7750], "lon": [-73.9874, -73.9767, -73.9558, -73.9120],
    "zone_id": [161, 162, 236, 7],
})


def subway_station_day(year: int) -> pd.DataFrame:
    days = pd.date_range(f"{year}-01-01", f"{year}-01-31")
    rows = []
    for d in days:
        for s in STATIONS.itertuples():
            base = 50_000 if s.borough == "Manhattan" else 8_000
            rows.append({"day": f"{d:%Y-%m-%d}T00:00:00.000", "station_complex_id": s.station_complex_id,
                         "station_complex": s.station_complex, "borough": s.borough,
                         "lat": s.lat, "lon": s.lon, "ridership": float(base * (1.08 if year > 2024 else 1))})
    return pd.DataFrame(rows)


def subway_hourly_borough(year: int) -> pd.DataFrame:
    hours = pd.date_range(f"{year}-01-01", f"{year}-01-31 23:00", freq="h")
    return pd.DataFrame([{"transit_timestamp": f"{h:%Y-%m-%dT%H:%M:%S.000}", "borough": b,
                          "ridership": float(1000 + 50 * h.hour)}
                         for h in hours for b in ("Manhattan", "Queens")])


def write_raw(raw: Path) -> Path:
    """Write a complete raw folder (two months per service, plus reference)."""
    raw.mkdir(parents=True, exist_ok=True)
    for y in (2024, 2025):
        for name, maker in (("yellow", yellow), ("green", green), ("fhvhv", fhvhv)):
            # TLC files store microsecond timestamps (Spark cannot read nanoseconds)
            maker(y).to_parquet(raw / f"{name}_tripdata_{y}-01.parquet", index=False,
                                coerce_timestamps="us", allow_truncated_timestamps=True)
        subway_station_day(y).to_csv(raw / f"subway_station_day_{y}-01.csv", index=False)
        subway_hourly_borough(y).to_csv(raw / f"subway_hourly_borough_{y}-01.csv", index=False)
    ZONES.to_csv(raw / "taxi_zone_lookup.csv", index=False)
    (raw / "weather_central_park_hourly_2024_2025.csv").write_text(weather_csv())
    (raw / "notes.txt").write_text("not a data file")
    return raw
