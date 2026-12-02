#!/usr/bin/env bash
# Run the batch pipeline on the cluster with spark-submit on YARN, one stage at a time.
#   NYU_NETID=pk3206 scripts/dataproc/submit.sh               # all stages
#   NYU_NETID=pk3206 scripts/dataproc/submit.sh gold export   # just these
set -euo pipefail
source "$(dirname "$0")/env.sh"

module_for() {   # plain case, not an associative array: macOS ships bash 3.2
  case "$1" in
    bronze) echo cityflow.batch.bronze ;;     silver) echo cityflow.batch.silver ;;
    gold) echo cityflow.batch.gold ;;         forecast) echo cityflow.ml.forecast ;;
    baseline) echo cityflow.ml.anomaly_baseline ;; export) echo cityflow.batch.export ;;
    *) echo "unknown stage $1" >&2; return 1 ;;
  esac
}
STAGES=("$@")
[ $# -eq 0 ] && STAGES=(bronze silver gold forecast baseline export)

for stage in "${STAGES[@]}"; do
  module="$(module_for "$stage")"
  echo ">>> ${stage} (${module}) on YARN, ${SPARK_EXECUTORS} executors"
  ssh_master "set -o pipefail; cd ${REMOTE_DIR}/code && PYTHONUNBUFFERED=1 PYSPARK_PYTHON=/opt/conda/default/bin/python spark-submit --master yarn --deploy-mode client \
    --num-executors ${SPARK_EXECUTORS} --executor-cores 2 --executor-memory 4g --driver-memory 4g \
    --conf spark.sql.session.timeZone=America/New_York \
    --conf spark.driver.extraJavaOptions=-Duser.timezone=America/New_York \
    --conf spark.executor.extraJavaOptions=-Duser.timezone=America/New_York \
    --conf spark.executorEnv.TZ=America/New_York --conf spark.sql.adaptive.enabled=true \
    --py-files cityflow.zip run.py \
    --lake ${LAKE_URI} --raw ${RAW_URI} --export ${EXPORT_URI} ${module} 2>&1 | grep -v -E ' (WARN|INFO) '"
done
