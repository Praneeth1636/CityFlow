# Settings for running CityFlow on the NYU Dataproc cluster.
#
# NYU students cannot submit Dataproc jobs or use GCS buckets; the access path
# is SSH (through IAP) to the cluster's master node, HDFS for storage and
# spark-submit on YARN. Override any value in your shell first, e.g.
#   export NYU_NETID=pk3206
: "${NYU_NETID:?set NYU_NETID to your NYU NetID, e.g. export NYU_NETID=pk3206}"
: "${DATAPROC_MASTER:=nyu-dataproc-m}"
: "${DATAPROC_ZONE:=us-central1-f}"
: "${SPARK_EXECUTORS:=8}"          # shared cluster: keep it at 8 or fewer

HDFS_HOME="/user/${NYU_NETID}_nyu_edu"
LAKE_URI="hdfs://${HDFS_HOME}/cityflow/lake"
RAW_URI="hdfs://${HDFS_HOME}/cityflow/raw"
EXPORT_URI="hdfs://${HDFS_HOME}/cityflow/exports"
REMOTE_DIR="cityflow"              # working folder in your home on the master node
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

ssh_master() {
  gcloud compute ssh "${DATAPROC_MASTER}" --zone="${DATAPROC_ZONE}" --tunnel-through-iap --quiet \
    --command="$1"
}

scp_to_master() {   # scp_to_master <remote-subdir> <local files...>
  local dest="$1"; shift
  ssh_master "mkdir -p ${REMOTE_DIR}/${dest}"
  gcloud compute scp "$@" "${DATAPROC_MASTER}:${REMOTE_DIR}/${dest}/" \
    --zone="${DATAPROC_ZONE}" --tunnel-through-iap --quiet
}

scp_from_master() { # scp_from_master <remote path> <local dir>
  gcloud compute scp --recurse "${DATAPROC_MASTER}:$1" "$2" \
    --zone="${DATAPROC_ZONE}" --tunnel-through-iap --quiet
}
