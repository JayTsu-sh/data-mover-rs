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
restore_pending=''
if [[ -f "/tmp/data-mover-lab/$run_id/hdfs-fault/restore-required" ||
      -f "$HOME/.local/state/data-mover-hdfs-ha/$run_id" ]]; then
  restore_pending=1
fi
if [[ -n "$restore_pending" && "$scope" != --non-hdfs ]]; then
  echo 'An earlier service fault run needs operator reconciliation before HDFS cleanup' >&2
  exit 1
fi
if [[ "$scope" != --non-hdfs ]]; then
  prepare_hdfs_kerberos "$run_id"
  export LAB_HDFS_RUN_ROOT
  LAB_HDFS_RUN_ROOT="$(hdfs_run_root "$run_id")"
fi

if [[ "$scope" == --hdfs-only ]]; then
  cargo test --test hdfs_native_contract nightly_lab_cleanup_confined_run_root -- \
    --ignored --exact --test-threads=1
  exit 0
fi

receipt="/tmp/data-mover-lab/$run_id/nfs40.mount"
cleanup_status=0
if [[ -f "$receipt" ]]; then
  mount_url="$(nfs40_mount_url)"
  if [[ "$(<"$receipt")" == "$mount_url" ]] &&
     timeout --kill-after=5s 120s cargo run --quiet --locked --example nfs3_contract -- \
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
if require_s3_credentials; then
  for endpoint in "$LAB_SOURCE_DATA" "$LAB_DEST_DATA"; do
    cleanup_s3_prefix "$endpoint" "$LAB_S3_BUCKET" "ci/$run_id" || cleanup_status=1
  done
else
  cleanup_status=1
fi

# A pending reconciliation owns the run directory: removing it would destroy the
# receipt the operator still needs.
if [[ ! -e "$receipt" && -z "$restore_pending" ]]; then
  rm -rf -- "/tmp/data-mover-lab/$run_id" || cleanup_status=1
fi

if [[ "$scope" != --non-hdfs ]]; then
  cargo test --test hdfs_native_contract nightly_lab_cleanup_confined_run_root -- \
    --ignored --exact --test-threads=1 || cleanup_status=1
fi

for host in "$LAB_SOURCE_MGMT" "$LAB_DEST_MGMT"; do
  ssh_lab_root "$host" \
    "rm -rf -- '$LAB_NFS3_EXPORT/ci/$run_id' '$LAB_NFS41_EXPORT/ci/$run_id'" || cleanup_status=1
done

exit "$cleanup_status"
