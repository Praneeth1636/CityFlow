"""Geospatial reference data (small, so plain GeoPandas instead of Spark).

* zone centroids + GeoJSON for dashboard maps (taxi_zones.zip from TLC)
* maps every subway station complex to the taxi zone it sits in, so road and
  rail demand can be compared on the same 263-zone grid.
"""
from __future__ import annotations

import json
import zipfile

import geopandas as gpd
import pandas as pd

from cityflow import config
from cityflow.spark_utils import track_stage


def build_geo() -> None:
    with track_stage("gold.geo") as m:
        zdir = config.RAW_DIR / "taxi_zones"
        zp = config.RAW_DIR / "taxi_zones.zip"
        if zp.exists() and not zdir.exists():
            zipfile.ZipFile(zp).extractall(zdir)
        shp = next(zdir.rglob("*.shp"))
        zones = gpd.read_file(shp).to_crs(2263)  # NY State Plane, feet
        zones = zones.dissolve(by="LocationID", as_index=False)
        zones["area_sq_mi"] = zones.geometry.area / 27_878_400
        cent = zones.geometry.centroid.to_crs(4326)
        zones["lon"], zones["lat"] = cent.x, cent.y

        config.EXPORT_DIR.mkdir(parents=True, exist_ok=True)
        zones[["LocationID", "zone", "borough", "lat", "lon", "area_sq_mi"]].rename(
            columns={"LocationID": "zone_id"}
        ).to_csv(config.EXPORT_DIR / "zone_centroids.csv", index=False)

        wgs = zones.to_crs(4326)
        wgs["geometry"] = wgs.geometry.simplify(0.0003)
        geo = json.loads(wgs[["LocationID", "zone", "borough", "geometry"]].to_json())
        (config.EXPORT_DIR / "taxi_zones.geojson").write_text(json.dumps(geo))

        st_files = sorted(config.RAW_DIR.glob("subway_station_day_*.csv"))
        if st_files:
            st = pd.concat(pd.read_csv(f) for f in st_files)
            # a complex can be renamed between years; keep one row per id
            st = st.groupby("station_complex_id", as_index=False).agg(
                station_complex=("station_complex", "last"), lat=("lat", "mean"), lon=("lon", "mean"))
            pts = gpd.GeoDataFrame(st, geometry=gpd.points_from_xy(st.lon, st.lat), crs=4326)
            joined = gpd.sjoin(pts.to_crs(2263), zones[["LocationID", "geometry"]],
                               how="left", predicate="within")
            out = joined[["station_complex_id", "station_complex", "lat", "lon", "LocationID"]]
            out = out.rename(columns={"LocationID": "zone_id"})
            out.to_csv(config.EXPORT_DIR / "station_zone.csv", index=False)
            # Gold (Spark) reads the map from the lake. On a cluster run,
            # scripts/dataproc/stage.sh uploads this file to <lake>/reference/.
            if config.REFERENCE.is_local:
                ref = config.REFERENCE.local_path
                ref.mkdir(parents=True, exist_ok=True)
                out.to_csv(ref / "station_zone.csv", index=False)
            m["stations"] = len(out)
            m["stations_unmatched"] = int(out.zone_id.isna().sum())
        m["zones"] = len(zones)


if __name__ == "__main__":
    build_geo()
