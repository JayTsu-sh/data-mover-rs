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

prepare_s3() {
  read_s3_credentials "$1" "$3" || return 1
  # Keep the first endpoint's exports out of the second credential lookup.
  (
    export_s3_credentials "$3"
    python3 "$(dirname "$0")/s3_helper.py" ensure-bucket --endpoint "$2" --bucket "$LAB_S3_BUCKET"
  )
}

for host in "$LAB_SOURCE_MGMT" "$LAB_DEST_MGMT" "$LAB_WORKER_MGMT"; do
  ssh_lab "$host" "mkdir -p /var/lib/terrasync-ci/$run_id" || status=1
done

prepare_fixture nfs3 prepare_nfs "$LAB_NFS3_EXPORT"
prepare_fixture nfs41 prepare_nfs "$LAB_NFS41_EXPORT"
declare -a source_credentials destination_credentials
prepare_fixture s3_source prepare_s3 "$LAB_SOURCE_MGMT" "$LAB_SOURCE_DATA" source_credentials
prepare_fixture s3_destination prepare_s3 "$LAB_DEST_MGMT" "$LAB_DEST_DATA" destination_credentials
if (( status == 0 )); then
  s3_credentials_match source_credentials destination_credentials || status=1
fi

if (( status == 0 )); then echo "$run_id"; fi
exit "$status"
