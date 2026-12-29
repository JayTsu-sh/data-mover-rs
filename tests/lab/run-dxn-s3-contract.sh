#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

run_id="${1:-missing-run-id}"
endpoint="${LAB_DXN_S3_ENDPOINT:-http://10.131.7.201:8184}"
# The DXN RGW zonegroup rejects CreateBucket on the shared fixture. Keep the
# contract inside the pre-provisioned account-owned test bucket and isolate
# every run by its unique prefix.
bucket="${LAB_DXN_S3_BUCKET:-data-mover-test}"
prefix=""
evidence_path="${DXN_EVIDENCE_PATH:-dxn-s3-evidence.json}"
started_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

cleanup_dxn_prefix() {
  export LAB_S3_ACCESS_KEY="$LAB_DXN_S3_ACCESS_KEY" LAB_S3_SECRET_KEY="$LAB_DXN_S3_SECRET_KEY"
  cleanup_s3_with_contract_uploads "$endpoint" "$bucket" "$prefix" "" --single-delete \
    --upload-key "$s3_contract_key.rename limit destination %?# 中文.bin"
}

cleanup() {
  local status="$1"
  if [[ -n "$prefix" ]]; then
    cleanup_dxn_prefix || status=1
  fi
  RUN_ID="$run_id" STARTED_AT="$started_at" EVIDENCE_PATH="$evidence_path" \
    ENDPOINT="$endpoint" python3 - "$status" <<'PY'
import datetime
import json
import os
import subprocess
import sys

status = int(sys.argv[1])
report = {
    "schema_version": 1,
    "gate_id": "DM-DXN-CONTRACT",
    "candidate_sha": subprocess.check_output(
        ["git", "rev-parse", "HEAD"], text=True
    ).strip(),
    "run_id": os.environ["RUN_ID"],
    "environment_fingerprint": f"shared-real-dxn/{os.environ['ENDPOINT']}",
    "started_at": os.environ["STARTED_AT"],
    "completed_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    "outcome": "passed" if status == 0 else "failed",
}
with open(os.environ["EVIDENCE_PATH"], "w", encoding="utf-8") as handle:
    json.dump(report, handle, indent=2)
    handle.write("\n")
PY
  exit "$status"
}
if (( $# > 1 )); then
  [[ $# == 2 && "$2" == --cleanup-only ]] || { echo 'Unexpected DXN option' >&2; exit 2; }
else
  trap 'cleanup $?' EXIT
fi

[[ "$run_id" != "missing-run-id" ]] || {
  echo "run id required (nightly-* or release-*)" >&2
  exit 2
}
validate_run_id "$run_id"
: "${LAB_DXN_S3_ACCESS_KEY:?LAB_DXN_S3_ACCESS_KEY is required}"
: "${LAB_DXN_S3_SECRET_KEY:?LAB_DXN_S3_SECRET_KEY is required}"
prefix="ci/$run_id/dxn-s3-architecture"
if (( $# == 2 )); then
  # A workflow retry must preserve the original contract evidence.
  cleanup_dxn_prefix
  exit 0
fi
# Native copy appends /copy-target to the storage root. Keep both roots inside the run.
export LAB_DXN_S3_ARCHITECTURE_URL="s3://${LAB_DXN_S3_ACCESS_KEY}:${LAB_DXN_S3_SECRET_KEY}@${bucket}.${endpoint#http://}/$prefix?compat=dxn"
export LAB_DXN_S3_ARCHITECTURE_KEY="$s3_contract_key"

python3 tests/run_cargo_test.py dxn_s3_architecture_roles_and_known_limits \
  --test s3_architecture_contract --ignored --exact
python3 tests/run_cargo_test.py storage::backends::s3::client::dxn::tests::multipart_rename_limit_preserves_source_when_lab_is_configured \
  --exact
python3 tests/run_cargo_test.py storage::backends::s3::client::storagegrid::tests::standard_s3_delete_objects_adds_signed_content_md5_without_stripping_x_id --exact
python3 tests/run_cargo_test.py storage::backends::s3::client::storagegrid::tests::dxn_delete_objects_adds_signed_content_md5_without_stripping_x_id --exact
