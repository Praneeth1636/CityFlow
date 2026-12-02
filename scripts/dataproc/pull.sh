#!/usr/bin/env bash
# Copy the small exports (CSV/JSON) from HDFS down to lake/gold for the analysis,
# dashboard and PostgreSQL steps. The big Bronze/Silver/Gold tables stay on HDFS.
set -euo pipefail
source "$(dirname "$0")/env.sh"
cd "$REPO_ROOT"
ssh_master "rm -rf ${REMOTE_DIR}/exports && hdfs dfs -get ${EXPORT_URI} ${REMOTE_DIR}/exports"
mkdir -p lake/gold reports /tmp/cityflow-pull
scp_from_master "${REMOTE_DIR}/exports" /tmp/cityflow-pull/
cp /tmp/cityflow-pull/exports/* lake/gold/
[ -f lake/gold/results_forecast.json ] && cp lake/gold/results_forecast.json reports/
echo "pulled exports into lake/gold. Next: make analysis publish figures"
