#!/usr/bin/env bash
# Only the shared mode may start a tunnel. Never infer permission to stop a service.
set -euo pipefail
case "${LAB_HDFS_MODE:-shared}" in
  shared)
    unset LAB_HDFS_MEMORY_LOCATION LAB_HDFS_MEMORY_CONFIG_DIR LAB_HDFS_HA_LOCATION LAB_HDFS_MEMORY_JMX_URLS
    exec .lab/terrasync-hdfs/tests/lab/with-hdfs-tunnel.sh "$@"
    ;;
  dedicated) ;;
  *) echo 'LAB_HDFS_MODE must be shared or dedicated' >&2; exit 2 ;;
esac

[[ -z "${LAB_HDFS_BASE_PATH:-}${LAB_HDFS_TUNNEL_GATEWAY:-}${LAB_HDFS_CLIENT_FAULT_SOCKET:-}" &&
   "${1:-}" != --client-faults ]] || { echo 'Unexpected shared tunnel in dedicated mode' >&2; exit 2; }
export LAB_HDFS_LOCATION="${LAB_HDFS_LOCATION:-hdfs://hdfs%2Fterrasync-runner%40HDFS.LOCAL@10.131.9.30:9000/}"
export LAB_HDFS_ADMIN_USER="${LAB_HDFS_ADMIN_USER:-hdfs/terrasync-runner@HDFS.LOCAL}"
export LAB_HDFS_CONFIG_DIR="${LAB_HDFS_CONFIG_DIR:-/var/lib/data-mover-lab/hadoop}"
export LAB_HDFS_KEYTAB="${LAB_HDFS_KEYTAB:-/var/lib/data-mover-lab/terrasync-runner.keytab}"
export LAB_HDFS_HA_CONFIG_DIR="${LAB_HDFS_HA_CONFIG_DIR:-$LAB_HDFS_CONFIG_DIR}"
source "$(dirname "$0")/common.sh"
validate_run_id "${RUN_ID:?RUN_ID required}"
require_hdfs_kerberos_credentials
export LAB_HDFS_PVE_HOST="${LAB_HDFS_PVE_HOST:-10.131.9.20}"
export LAB_HDFS_SSH_USER="${LAB_HDFS_SSH_USER:-ubuntu}"
export LAB_HDFS_HA_NAMENODE1_ID="${LAB_HDFS_HA_NAMENODE1_ID:-nn1}"
export LAB_HDFS_HA_NAMENODE1_HOST="${LAB_HDFS_HA_NAMENODE1_HOST:-10.131.9.30}"
export LAB_HDFS_HA_NAMENODE1_VMID="${LAB_HDFS_HA_NAMENODE1_VMID:-301}"
export LAB_HDFS_HA_NAMENODE1_NAME="${LAB_HDFS_HA_NAMENODE1_NAME:-hdfs-namenode}"
export LAB_HDFS_HA_NAMENODE1_SERVICE="${LAB_HDFS_HA_NAMENODE1_SERVICE:-hadoop-namenode.service}"
export LAB_HDFS_HA_NAMENODE2_ID="${LAB_HDFS_HA_NAMENODE2_ID:-nn2}"
export LAB_HDFS_HA_NAMENODE2_HOST="${LAB_HDFS_HA_NAMENODE2_HOST:-10.131.9.33}"
export LAB_HDFS_HA_NAMENODE2_VMID="${LAB_HDFS_HA_NAMENODE2_VMID:-304}"
export LAB_HDFS_HA_NAMENODE2_NAME="${LAB_HDFS_HA_NAMENODE2_NAME:-hdfs-namenode2}"
export LAB_HDFS_HA_NAMENODE2_SERVICE="${LAB_HDFS_HA_NAMENODE2_SERVICE:-hadoop-namenode.service}"
ha_root="$(LAB_HDFS_LOCATION=hdfs://hdfs-ha/ LAB_HDFS_CONFIG_DIR="$LAB_HDFS_HA_CONFIG_DIR" hdfs_run_root "$RUN_ID")"
export LAB_HDFS_HA_LOCATION="${LAB_HDFS_HA_LOCATION:-$ha_root/ha}"
export LAB_HDFS_MEMORY_LOCATION="${LAB_HDFS_MEMORY_LOCATION:-$ha_root}"
# The memory run addresses the HA nameservice validated below, so its client and cleanup must
# load exactly that configuration: it is derived, never overridden with a second cluster's.
export LAB_HDFS_MEMORY_CONFIG_DIR="$LAB_HDFS_HA_CONFIG_DIR"
[[ "$LAB_HDFS_HA_LOCATION" == "$ha_root/ha" && "$LAB_HDFS_MEMORY_LOCATION" == "$ha_root" ]] ||
  { echo 'Dedicated HA and memory locations must use the confined run root' >&2; exit 2; }
python3 tests/hdfs_dedicated_gate.py "$RUN_ID"
exec "$@"
