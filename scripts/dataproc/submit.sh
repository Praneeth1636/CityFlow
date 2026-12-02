#!/usr/bin/env bash
# Run the batch pipeline on the cluster with spark-submit on YARN, one stage at a time.
#   NYU_NETID=pk3206 scripts/dataproc/submit.sh               # all stages
#   NYU_NETID=pk3206 scripts/dataproc/submit.sh gold export   # just these
set -euo pipefail
source "$(dirname "$0")/env.sh"

declare -A MODULE=(
  [bronze]=cityflow.batch.bronze [silver]=cityflow.batch.silver [gold]=cityflow.batch.gold
  [forecast]=cityflow.ml.forecast [baseline]=cityflow.ml.anomaly_baseline [export]=cityflow.batch.export
)
STAGES=("$@")
[ ${#STAGES[@]} -eq 0 ] && STAGES=(bronze silver gold forecast baseline export)

for stage in "${STAGES[@]}"; do
  module="${MODULE[$stage]:?unknown stage $stage}"
  echo ">>> ${stage} (${module}) on YARN, ${SPARK_EXECUTORS} executors"
  ssh_master "cd ${REMOTE_DIR}/code && spark-submit --master yarn --deploy-mode client \
    --num-executors ${SPARK_EXECUTORS} --executor-cores 2 --executor-memory 4g --driver-memory 4g \
    --conf spark.sql.session.timeZone=America/New_York \
    --conf spark.driver.extraJavaOptions=-Duser.timezone=America/New_York \
    --conf spark.executor.extraJavaOptions=-Duser.timezone=America/New_York \
    --conf spark.executorEnv.TZ=America/New_York --conf spark.sql.adaptive.enabled=true \
    --py-files cityflow.zip run.py \
    --lake ${LAKE_URI} --raw ${RAW_URI} --export ${EXPORT_URI} ${module} 2>&1 | grep -v ' WARN '"
done
