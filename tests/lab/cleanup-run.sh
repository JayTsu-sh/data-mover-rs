#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

run_id="${1:?run id required}"
validate_run_id "$run_id"
scope="${2:-}"
case "$scope" in
  ''|--restore-hdfs-fault-only|--hdfs-only|--non-hdfs) ;;
  *) echo 'Unexpected cleanup option' >&2; exit 2 ;;
esac
restore_marker="/tmp/data-mover-lab/$run_id/hdfs-fault/restore-required"
if [[ "$scope" == --restore-hdfs-fault-only && ! -f "$restore_marker" ]]; then
  exit 0
fi
if [[ "$scope" != --non-hdfs ]]; then
  prepare_hdfs_kerberos "$run_id"
  export LAB_HDFS_RUN_ROOT
  LAB_HDFS_RUN_ROOT="$(hdfs_run_root "$run_id")"
fi

# EXIT traps cannot survive the runner killing the whole fault process tree.
# Ordinary runs must not gain authority to restart or fail over HDFS services.
if [[ -f "$restore_marker" ]]; then
  if [[ -n "${LAB_HDFS_BASE_PATH:-}" || "$scope" == --non-hdfs || "$scope" == --hdfs-only ]]; then
    echo 'Reconcile the legacy HDFS fault marker before regular cleanup' >&2
    exit 1
  fi
  source "$(dirname "$0")/hdfs-fault-common.sh"
  RUN_ID="$run_id" restore_hdfs_services
fi

if [[ "$scope" == --restore-hdfs-fault-only || "$scope" == --hdfs-only ]]; then
  cargo test --test hdfs_native_contract nightly_lab_cleanup_confined_run_root -- \
    --ignored --exact --test-threads=1
  if [[ "$scope" == --restore-hdfs-fault-only ]]; then
    rm -- "$restore_marker"
  fi
  exit 0
fi

for host in "$LAB_SOURCE_MGMT" "$LAB_DEST_MGMT" "$LAB_WORKER_MGMT"; do
  ssh_lab "$host" "rm -rf -- '/var/lib/terrasync-ci/$run_id'"
done

if [[ -n "${LAB_S3_ACCESS_KEY:-}" && -n "${LAB_S3_SECRET_KEY:-}" ]]; then
  python3 "$(dirname "$0")/s3_helper.py" abort-multipart-prefix \
    --endpoint "$LAB_SOURCE_DATA" --bucket "$LAB_S3_BUCKET" --prefix "ci/$run_id/"
  python3 "$(dirname "$0")/s3_helper.py" abort-multipart-prefix \
    --endpoint "$LAB_DEST_DATA" --bucket "$LAB_S3_BUCKET" --prefix "ci/$run_id/"
  python3 "$(dirname "$0")/s3_helper.py" delete-prefix \
    --endpoint "$LAB_SOURCE_DATA" --bucket "$LAB_S3_BUCKET" --prefix "ci/$run_id/"
  python3 "$(dirname "$0")/s3_helper.py" delete-prefix \
    --endpoint "$LAB_DEST_DATA" --bucket "$LAB_S3_BUCKET" --prefix "ci/$run_id/"
fi

rm -rf -- "/tmp/data-mover-lab/$run_id"

if [[ "$scope" != --non-hdfs ]]; then
  cargo test --test hdfs_native_contract nightly_lab_cleanup_confined_run_root -- \
    --ignored --exact --test-threads=1
fi

for host in "$LAB_SOURCE_MGMT" "$LAB_DEST_MGMT"; do
  ssh_lab_root "$host" \
    "rm -rf -- '$LAB_NFS3_EXPORT/ci/$run_id' '$LAB_NFS41_EXPORT/ci/$run_id'"
done
