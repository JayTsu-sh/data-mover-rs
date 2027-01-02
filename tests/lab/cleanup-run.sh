#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

run_id="${1:?run id required}"
validate_run_id "$run_id"
scope="${2:-}"
case "$scope" in
  ''|--hdfs-only|--non-hdfs) ;;
  *) echo 'Unexpected cleanup option' >&2; exit 2 ;;
esac
# Keep the shell alive while Cargo handles TERM so the supervisor can give
# the foreground cleanup its grace period before killing remaining workers.
if [[ "$scope" == --hdfs-only ]]; then
  trap 'exit 143' TERM
fi
if [[ "$scope" != --non-hdfs ]]; then
  prepare_hdfs_kerberos "$run_id"
  export LAB_HDFS_RUN_ROOT
  LAB_HDFS_RUN_ROOT="$(hdfs_run_root "$run_id")"
fi

if [[ "$scope" == --hdfs-only ]]; then
  cleanup_hdfs_run_root "$run_id"
  exit 0
fi

receipt="/tmp/data-mover-lab/$run_id/nfs40.mount"
cleanup_status=0
if [[ -f "$receipt" ]]; then
  mount_url="$(nfs40_mount_url)"
  if [[ "$(<"$receipt")" == "$mount_url" ]] &&
     "$(dirname "$0")/cleanup-timeout.py" --grace 5 120 cargo run --quiet --locked --example nfs3_contract -- \
       --delete-nfs40-run "$mount_url" "$run_id"; then
    if unlink "$receipt"; then
      echo "NFSv4.0 contract run removed and absence verified"
    else
      cleanup_status=1
    fi
  else
    echo "NFSv4.0 target changed or cleanup failed for $run_id" >&2
    cleanup_status=1
  fi
fi

for host in "$LAB_SOURCE_MGMT" "$LAB_DEST_MGMT" "$LAB_WORKER_MGMT"; do
  ssh_lab "$host" "rm -rf -- '/var/lib/terrasync-ci/$run_id'" || cleanup_status=1
done

# This step runs in a fresh process, so credentials discovered by prepare-run are gone.
cleanup_s3_endpoint() (
  require_s3_credentials "$1" || return 1
  if [[ -n "${3:-}" ]]; then
    cleanup_s3_with_contract_uploads "$2" "$LAB_S3_BUCKET" "ci/$run_id" "$3"
  else
    cleanup_s3_prefix "$2" "$LAB_S3_BUCKET" "ci/$run_id"
  fi
)
cleanup_s3_endpoint "$LAB_SOURCE_MGMT" "$LAB_SOURCE_DATA" "$standard_s3_contract_dir" || cleanup_status=1
cleanup_s3_endpoint "$LAB_DEST_MGMT" "$LAB_DEST_DATA" || cleanup_status=1

# A pending reconciliation owns the run directory: removing it would destroy the
# receipt the operator still needs.
if [[ ! -e "$receipt" ]] && ! hdfs_restore_pending "$run_id"; then
  rm -rf -- "/tmp/data-mover-lab/$run_id" || cleanup_status=1
fi

if [[ "$scope" != --non-hdfs ]]; then
  cleanup_hdfs_run_root "$run_id" || cleanup_status=1
fi

for host in "$LAB_SOURCE_MGMT" "$LAB_DEST_MGMT"; do
  ssh_lab_root "$host" \
    "rm -rf -- '$LAB_NFS3_EXPORT/ci/$run_id' '$LAB_NFS41_EXPORT/ci/$run_id'" || cleanup_status=1
done

exit "$cleanup_status"
