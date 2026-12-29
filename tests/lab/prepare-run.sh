#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

run_id="${1:?run id required}"
validate_run_id "$run_id"
status=0

# Publish partial results even when the full matrix cannot run. Each contract
# consumes only its own result, while the step still fails on any setup error.
prepare_fixture() {
  local name="$1" result=success
  shift
  if ! "$@"; then
    echo "Failed to prepare $name for $run_id" >&2
    result=failure
    status=1
  fi
  if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
    printf '%s=%s\n' "$name" "$result" >> "$GITHUB_OUTPUT"
  fi
}

prepare_nfs() {
  local root="$1/ci/$run_id" host
  for host in "$LAB_SOURCE_MGMT" "$LAB_DEST_MGMT"; do
    ssh_lab "$host" "mkdir -p '$root' && chmod 0777 '$root'" || return 1
  done
}

for host in "$LAB_SOURCE_MGMT" "$LAB_DEST_MGMT" "$LAB_WORKER_MGMT"; do
  ssh_lab "$host" "mkdir -p /var/lib/terrasync-ci/$run_id" || status=1
done

prepare_fixture nfs3 prepare_nfs "$LAB_NFS3_EXPORT"
prepare_fixture nfs41 prepare_nfs "$LAB_NFS41_EXPORT"
if require_s3_credentials; then
  helper="$(dirname "$0")/s3_helper.py"
  prepare_fixture s3_source python3 "$helper" ensure-bucket --endpoint "$LAB_SOURCE_DATA" --bucket "$LAB_S3_BUCKET"
  prepare_fixture s3_destination python3 "$helper" ensure-bucket --endpoint "$LAB_DEST_DATA" --bucket "$LAB_S3_BUCKET"
else
  status=1
fi

if (( status == 0 )); then echo "$run_id"; fi
exit "$status"
