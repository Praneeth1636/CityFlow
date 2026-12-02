#!/usr/bin/env bash
# Copy the small exports (CSV/JSON) from HDFS down to lake/gold for the analysis,
# dashboard and PostgreSQL steps. The big Bronze/Silver/Gold tables stay on HDFS.
set -euo pipefail
source "$(dirname "$0")/env.sh"
cd "$REPO_ROOT"
ssh_master "rm -rf ${REMOTE_DIR}/exports && hdfs dfs -get ${EXPORT_URI} ${REMOTE_DIR}/exports"
# PULL_DIR=reports/dataproc keeps a cluster run apart from the local lake/gold tables
PULL_DIR="${PULL_DIR:-lake/gold}"
rm -rf /tmp/cityflow-pull && mkdir -p "$PULL_DIR" /tmp/cityflow-pull
scp_from_master "${REMOTE_DIR}/exports" /tmp/cityflow-pull/
cp /tmp/cityflow-pull/exports/* "$PULL_DIR"/
if [ "$PULL_DIR" = "lake/gold" ] && [ -f lake/gold/results_forecast.json ]; then
  mkdir -p reports && cp lake/gold/results_forecast.json reports/
fi
echo "pulled exports into $PULL_DIR. Next (for lake/gold): make analysis publish figures"
