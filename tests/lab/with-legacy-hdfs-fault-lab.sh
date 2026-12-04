#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

run_id="${1:?run id required}"
validate_run_id "$run_id"
shift
[[ $# -gt 0 ]]

# The existing service-stop and HA drills target a separate lab. Keep their
# administration settings out of jobs using the shared hdfscluster tunnel.
export LAB_HDFS_LOCATION='hdfs://hdfs%2Fterrasync-runner%40HDFS.LOCAL@10.131.9.30:9000/'
export LAB_HDFS_ADMIN_USER='hdfs/terrasync-runner@HDFS.LOCAL'
export LAB_HDFS_CONFIG_DIR=/var/lib/data-mover-lab/hadoop
export LAB_HDFS_KEYTAB=/var/lib/data-mover-lab/terrasync-runner.keytab
export LAB_HDFS_HA_LOCATION="hdfs://hdfs%2Fterrasync-runner%40HDFS.LOCAL@hdfs-ha/tmp/data-mover-${run_id%%-*}/$run_id/hdfs/ha"
export LAB_HDFS_HA_CONFIG_DIR="$LAB_HDFS_CONFIG_DIR"
export LAB_HDFS_HA_NAMENODE1_ID=nn1 LAB_HDFS_HA_NAMENODE2_ID=nn2
export LAB_HDFS_HA_NAMENODE1_HOST=10.131.9.30 LAB_HDFS_HA_NAMENODE2_HOST=10.131.9.33
export LAB_HDFS_HA_NAMENODE1_VMID=301 LAB_HDFS_HA_NAMENODE2_VMID=304
export LAB_HDFS_HA_NAMENODE1_NAME=hdfs-namenode LAB_HDFS_HA_NAMENODE2_NAME=hdfs-namenode2
export LAB_HDFS_HA_NAMENODE1_SERVICE=hadoop-namenode.service LAB_HDFS_HA_NAMENODE2_SERVICE=hadoop-namenode.service

if [[ -n "${LAB_HDFS_BASE_PATH:-}" ]]; then
  echo 'Legacy HDFS fault drills must run outside the shared HDFS tunnel' >&2
  exit 2
fi

exec "$@"
