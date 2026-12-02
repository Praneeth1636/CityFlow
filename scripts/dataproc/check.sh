#!/usr/bin/env bash
# Step 0: can we reach the cluster and HDFS? Run this first.
set -euo pipefail
source "$(dirname "$0")/env.sh"
ssh_master "echo connected to \$(hostname); spark-submit --version 2>&1 | grep -m1 version; \
  /opt/conda/default/bin/python -c 'import pandas, sys; print(\"python\", sys.version.split()[0], \"pandas\", pandas.__version__)'; \
  hdfs dfs -mkdir -p /user/${NYU_NETID}_nyu_edu/cityflow && hdfs dfs -ls /user/${NYU_NETID}_nyu_edu/cityflow && \
  yarn node -list 2>/dev/null | head -5"
