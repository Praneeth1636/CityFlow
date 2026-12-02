#!/usr/bin/env bash
# Put raw data, the station->zone reference and the packaged code on the cluster.
#   NYU_NETID=pk3206 scripts/dataproc/stage.sh            # upload data/raw from this laptop
#   NYU_NETID=pk3206 scripts/dataproc/stage.sh --fetch    # master downloads TLC files itself
#   NYU_NETID=pk3206 scripts/dataproc/stage.sh --code-only  # only refresh the code zip
set -euo pipefail
source "$(dirname "$0")/env.sh"
cd "$REPO_ROOT"

# 1. code: the cityflow package (zip for --py-files) and the entry point
rm -rf build/dataproc && mkdir -p build/dataproc
(cd src && zip -qr ../build/dataproc/cityflow.zip cityflow -x '*/__pycache__/*')
scp_to_master code build/dataproc/cityflow.zip scripts/dataproc/run.py
if [[ "${1:-}" == "--code-only" ]]; then echo "code updated on ${DATAPROC_MASTER}"; exit 0; fi

# 2. station -> taxi zone map for Gold to read from HDFS (built by GeoPandas on this
#    machine; the repo already ships it, so this only reruns geo when it is missing)
[ -f lake/reference/station_zone.csv ] || PYTHONPATH=src python3 -m cityflow.batch.geo
scp_to_master stage/reference lake/reference/station_zone.csv
ssh_master "hdfs dfs -mkdir -p ${LAKE_URI}/reference ${RAW_URI} && \
  hdfs dfs -put -f ${REMOTE_DIR}/stage/reference/station_zone.csv ${LAKE_URI}/reference/"

# 3. raw files
if [[ "${1:-}" == "--fetch" ]]; then
  # the master has internet access: pull TLC trip files straight from the source
  ssh_master "mkdir -p ${REMOTE_DIR}/stage/raw && cd ${REMOTE_DIR}/stage/raw && \
    for m in 2024-0{1..6} 2025-0{1..6}; do for s in yellow green; do \
      f=\${s}_tripdata_\${m}.parquet; [ -f \$f ] || curl -fsSLO https://d37ci6vzurychx.cloudfront.net/trip-data/\$f; done; done; \
    for m in 2024-01 2025-01; do f=fhvhv_tripdata_\${m}.parquet; [ -f \$f ] || curl -fsSLO https://d37ci6vzurychx.cloudfront.net/trip-data/\$f; done; \
    curl -fsSLO https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
  # subway and weather summaries are small: send them from here
  scp_to_master stage/raw data/raw/subway_*.csv data/raw/weather_*.csv
else
  scp_to_master stage/raw data/raw/*_tripdata_*.parquet data/raw/*.csv
fi
ssh_master "hdfs dfs -put -f ${REMOTE_DIR}/stage/raw/* ${RAW_URI}/ && rm -rf ${REMOTE_DIR}/stage/raw && \
  echo \"files in HDFS raw: \$(hdfs dfs -ls ${RAW_URI} | tail -n +2 | wc -l)\""
echo "staged: raw data in ${RAW_URI}, code in ~/${REMOTE_DIR}/code on ${DATAPROC_MASTER}"
