"""Download source data into data/raw (idempotent: existing files are skipped).

    python -m cityflow.ingest.download --all                 # study window used in the report
    python -m cityflow.ingest.download --month 2025-06 --trips --reference

Sources
  TLC trip records   https://d37ci6vzurychx.cloudfront.net/trip-data/
  MTA ridership      data.ny.gov  wujg-7c2s (2020-2024), 5wq4-mkjj (2025+)
                     aggregated server-side with SoQL so we pull MBs, not GBs
  Weather            Open-Meteo historical archive (ERA5-based), Central Park
"""
from __future__ import annotations

import argparse
import urllib.parse
import urllib.request
from pathlib import Path

from cityflow import config

TLC = "https://d37ci6vzurychx.cloudfront.net"
STUDY_MONTHS = [f"{y}-{m:02d}" for y in (2024, 2025) for m in range(1, 7)]
FHVHV_MONTHS = ["2024-01", "2025-01"]


def fetch(url: str, dest: Path) -> None:
    if dest.exists() and dest.stat().st_size > 0:
        print(f"skip {dest.name}")
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    print(f"get  {url}")
    with urllib.request.urlopen(url, timeout=600) as r, open(tmp, "wb") as fh:
        while chunk := r.read(1 << 20):
            fh.write(chunk)
    tmp.rename(dest)


def trips(month: str, services=("yellow", "green", "fhvhv")) -> None:
    for s in services:
        name = f"{s}_tripdata_{month}.parquet"
        fetch(f"{TLC}/trip-data/{name}", config.RAW_DIR / name)


def subway(start: str, end: str, tag: str) -> None:
    dataset = "wujg-7c2s" if start < "2025-01-01" else "5wq4-mkjj"
    where = (f"transit_mode='subway' AND transit_timestamp >= '{start}T00:00:00' "
             f"AND transit_timestamp < '{end}T00:00:00'")
    queries = {
        f"subway_hourly_borough_{tag}.csv": {
            "$select": "transit_timestamp, borough, sum(ridership) AS ridership",
            "$group": "transit_timestamp, borough"},
        f"subway_station_day_{tag}.csv": {
            "$select": "date_trunc_ymd(transit_timestamp) AS day, station_complex_id, station_complex,"
                       " borough, avg(latitude) AS lat, avg(longitude) AS lon, sum(ridership) AS ridership",
            "$group": "day, station_complex_id, station_complex, borough"},
    }
    for name, q in queries.items():
        q = {**q, "$where": where, "$limit": "2000000"}
        fetch(f"https://data.ny.gov/resource/{dataset}.csv?" + urllib.parse.urlencode(q),
              config.RAW_DIR / name)


def weather(start: str, end: str) -> None:
    q = {"latitude": 40.7789, "longitude": -73.9692, "start_date": start, "end_date": end,
         "hourly": "temperature_2m,precipitation,rain,snowfall,snow_depth,wind_speed_10m,weather_code",
         "timezone": "America/New_York", "format": "csv"}
    fetch("https://archive-api.open-meteo.com/v1/archive?" + urllib.parse.urlencode(q),
          config.RAW_DIR / weather_name(start, end))


def weather_name(start: str, end: str) -> str:
    """File name for a weather pull. Uses year-month so each monthly pull gets its
    own file (a year-only name made every 2025 month look like `2025_2025` and be
    skipped as already downloaded)."""
    return f"weather_central_park_hourly_{start[:7]}_{end[:7]}.csv"


def reference() -> None:
    fetch(f"{TLC}/misc/taxi_zone_lookup.csv", config.RAW_DIR / "taxi_zone_lookup.csv")
    fetch(f"{TLC}/misc/taxi_zones.zip", config.RAW_DIR / "taxi_zones.zip")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--month")
    ap.add_argument("--trips", action="store_true")
    ap.add_argument("--reference", action="store_true")
    a = ap.parse_args()
    if a.all:
        reference()
        for mth in STUDY_MONTHS:
            trips(mth, ("yellow", "green") + (("fhvhv",) if mth in FHVHV_MONTHS else ()))
        # one request per month: six-month station-level aggregations time out
        for mth in STUDY_MONTHS:
            y, m = map(int, mth.split("-"))
            subway(f"{mth}-01", f"{y}-{m + 1:02d}-01", mth)
        weather("2024-01-01", "2025-06-30")
        return
    if a.month:
        y, m = map(int, a.month.split("-"))
        nxt = f"{y + (m == 12)}-{(m % 12) + 1:02d}-01"
        if a.trips:
            trips(a.month)
        if a.reference:
            reference()
            subway(f"{a.month}-01", nxt, a.month)
            weather(f"{a.month}-01", nxt)


if __name__ == "__main__":
    main()
