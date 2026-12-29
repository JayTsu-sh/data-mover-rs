#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

run_id="${1:?run id required}"
output="${2:-hdfs-memory.csv}"
trace_output="$output.samples.csv"
scale_gib="${HDFS_MEMORY_SCALE_GIB:-24}"
case "$scale_gib" in
  24|100) ;;
  *) echo 'HDFS_MEMORY_SCALE_GIB must be 24 or 100' >&2; exit 2 ;;
esac
scale_label="scale-${scale_gib}g"
validate_run_id "$run_id"
if [[ "${LAB_HDFS_MODE:-shared}" == dedicated ]]; then
  python3 tests/hdfs_dedicated_gate.py "$run_id"
  export LAB_HDFS_LOCATION=hdfs://hdfs-ha/ LAB_HDFS_CONFIG_DIR="$LAB_HDFS_HA_CONFIG_DIR"
fi
prepare_hdfs_kerberos "$run_id"
export LAB_HDFS_RUN_ROOT
LAB_HDFS_RUN_ROOT="$(hdfs_run_root "$run_id")"
# The launcher derives its expected root from RUN_ID. Never use it as a substitute
# for the root derived from this invocation's positional run ID.
[[ "${LAB_HDFS_MEMORY_LOCATION:-$LAB_HDFS_RUN_ROOT}" == "$LAB_HDFS_RUN_ROOT" ]] || {
  echo 'HDFS memory target does not match this run' >&2
  exit 2
}

if [[ -n "${LAB_HDFS_BASE_PATH:-}" ]]; then
  capacity_args=(--ssh-dir "${LAB_HDFS_MEMORY_CAPACITY_SSH_DIR:-$HOME/.local/share/terrasync-hdfs-ci}")
else
  if [[ -n "${LAB_HDFS_MEMORY_JMX_URLS:-}" ]]; then
    IFS=, read -r -a capacity_args <<< "$LAB_HDFS_MEMORY_JMX_URLS"
  else
    capacity_args=("https://${LAB_HDFS_HA_NAMENODE1_HOST:-$LAB_HDFS_NAMENODE_HOST}:$LAB_HDFS_NAMENODE_HTTPS_PORT")
    if [[ -n "${LAB_HDFS_HA_NAMENODE2_HOST:-}" ]]; then
      capacity_args+=("https://$LAB_HDFS_HA_NAMENODE2_HOST:$LAB_HDFS_NAMENODE_HTTPS_PORT")
    fi
  fi
  if [[ -n "${LAB_HDFS_MEMORY_JMX_CA_FILE:-}" ]]; then
    capacity_args=(--ca-file "$LAB_HDFS_MEMORY_JMX_CA_FILE" "${capacity_args[@]}")
  fi
fi
python3 tests/hdfs_memory_capacity.py --scale-gib "$scale_gib" --hdfs-root "$LAB_HDFS_RUN_ROOT" \
  "${capacity_args[@]}"

cleanup_memory_run() {
  local original_status="$1" cleanup_status=0
  cleanup_hdfs_run_root "$run_id" || cleanup_status=1
  if (( original_status != 0 )); then exit "$original_status"; fi
  exit "$cleanup_status"
}
trap 'cleanup_memory_run $?' EXIT

local_root="${RUNNER_TEMP:-/tmp}/data-mover-lab/$run_id/hdfs-memory"
source_root="$local_root/source"
destination_root="$local_root/destination"
target_directory="$(cargo metadata --locked --no-deps --format-version 1 | \
  python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
commit="$(git rev-parse HEAD)"
# RUN_ID and commit may be reused on retries or for a separate scale run.
measurement_id="$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
runtime_workers="$(python3 -c \
  'import sys; sys.path.insert(0, "tests"); from hdfs_memory_budget import RUNTIME_WORKERS; print(RUNTIME_WORKERS)')"
binary="$target_directory/release/examples/storage_copy"
inspector="$target_directory/release/examples/storage_inspect"
mkdir -p "$source_root" "$destination_root"
cargo build --release --locked --example storage_copy --example storage_inspect

small_size=$((256 * 1024 * 1024 + 137))
large_size=$((2 * 1024 * 1024 * 1024 + 137))
scale_small_size=$((1024 * 1024 * 1024 + 137))
scale_large_size=$((scale_gib * 1024 * 1024 * 1024 + 137))

generate_fixture() {
  local path="$1"
  local size="$2"
  python3 - "$path" "$size" <<'PY'
import hashlib
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
size = int(sys.argv[2])
block_size = 1024 * 1024
with path.open("wb") as output:
    block_index = 0
    remaining = size
    while remaining:
        digest = hashlib.blake2b(block_index.to_bytes(8, "little")).digest()
        block = (digest * (block_size // len(digest) + 1))[:block_size]
        length = min(block_size, remaining)
        output.write(block[:length])
        remaining -= length
        block_index += 1
PY
}

preload_fixture() {
  local label="$1" attempt
  for attempt in 1 2 3 4 5 6 7 8; do
    if "$binary" --source "$source_root" \
      --destination "$LAB_HDFS_RUN_ROOT/memory/source" --path "$label.bin"; then
      return 0
    fi
    echo "HDFS fixture preload $label failed on attempt $attempt; resuming durable partial" >&2
    sleep "$attempt"
  done
  return 1
}

for specification in "small:$small_size" "large:$large_size"; do
  label="${specification%%:*}"
  size="${specification#*:}"
  generate_fixture "$source_root/$label.bin" "$size"
  preload_fixture "$label"
done

for specification in "scale-1g:$scale_small_size" "$scale_label:$scale_large_size"; do
  label="${specification%%:*}"
  size="${specification#*:}"
  truncate -s "$size" "$source_root/$label.bin"
  preload_fixture "$label"
done

printf '%s\n' \
  'run_id,commit,sample_set,profile,direction,payload,bytes,read_inflight,write_inflight,chunk_mib,channel_chunks,file_concurrency,budget_mib,elapsed_s,max_rss_kib,throughput_mib_s,runtime_workers,measurement_id' \
  > "$output"

run_case() {
  local sample_set="$1" profile="$2" direction="$3" payload="$4" size="$5" read="$6" write="$7"
  local destination_label="${8:-$payload}"
  local source destination destination_probe expected_probe metrics log elapsed rss throughput budget
  case "$direction" in
    local-hdfs)
      source="$source_root"
      destination="$LAB_HDFS_RUN_ROOT/memory/$profile/local-hdfs-$destination_label"
      ;;
    hdfs-hdfs)
      source="$LAB_HDFS_RUN_ROOT/memory/source"
      destination="$LAB_HDFS_RUN_ROOT/memory/$profile/hdfs-hdfs-$destination_label"
      ;;
    hdfs-local)
      source="$LAB_HDFS_RUN_ROOT/memory/source"
      destination="$destination_root/$profile/hdfs-local-$destination_label"
      ;;
  esac
  if [[ "$direction" == "hdfs-local" ]]; then
    mkdir -p "$destination"
  fi
  metrics="$(mktemp -d)/metrics"
  log="$(mktemp)"
  local -a copy_command=(
    env TOKIO_WORKER_THREADS="$runtime_workers"
      DATA_MOVER_READ_INFLIGHT="$read" DATA_MOVER_WRITE_INFLIGHT="$write"
      DATA_MOVER_HDFS_READ_INFLIGHT="$read" DATA_MOVER_HDFS_WRITE_INFLIGHT="$write"
      "$binary" --source "$source" --destination "$destination"
        --path "$payload.bin" --report-phases
  )
  local measured_status=0
  if [[ "$sample_set" == scale && "$payload" == "$scale_label" ]]; then
    python3 tests/hdfs_memory_sampler.py --trace "$trace_output" \
      --metrics "$metrics" --log "$log" --run-id "$run_id" --commit "$commit" \
      --measurement-id "$measurement_id" --payload-bytes "$size" \
      -- "${copy_command[@]}" || measured_status=$?
  else
    /usr/bin/time -o "$metrics" -f '%e,%M' \
      "${copy_command[@]}" > "$log" 2>&1 || measured_status=$?
  fi
  if (( measured_status != 0 )); then
    sed -E 's#hdfs://[^@]+@#hdfs://<redacted>@#g' "$log" >&2
    return 1
  fi
  IFS=, read -r elapsed rss < "$metrics"
  expected_probe="$("$inspector" --storage "$source_root" --path "$payload.bin")"
  destination_probe="$("$inspector" --storage "$destination" --path "$payload.bin")"
  [[ "$expected_probe" == "$size"$'\t'* && "$destination_probe" == "$expected_probe" ]] || {
    echo 'Payload size or content does not match the measured fixture' >&2
    return 1
  }
  throughput="$(awk -v bytes="$size" -v elapsed="$elapsed" \
    'BEGIN { printf "%.3f", bytes / 1048576 / elapsed }')"
  budget="$(python3 -c \
    'import sys; sys.path.insert(0, "tests"); from hdfs_memory_budget import budget_mib; print(budget_mib(1, 2, int(sys.argv[1]), int(sys.argv[2])))' \
    "$read" "$write")"
  printf '%s,%s,%s,%s,%s,%s,%s,%s,%s,2,4,1,%s,%s,%s,%s,%s,%s\n' \
    "$run_id" "$commit" "$sample_set" "$profile" "$direction" "$payload" "$size" "$read" "$write" \
    "$budget" "$elapsed" "$rss" "$throughput" "$runtime_workers" "$measurement_id" | tee -a "$output"
}

for profile_spec in serial:1:1 default:4:1 high:8:16; do
  IFS=: read -r profile read_inflight write_inflight <<< "$profile_spec"
  for direction in local-hdfs hdfs-hdfs hdfs-local; do
    run_case baseline "$profile" "$direction" small "$small_size" "$read_inflight" "$write_inflight"
    run_case baseline "$profile" "$direction" large "$large_size" "$read_inflight" "$write_inflight"
  done
done

run_case scale high hdfs-hdfs scale-1g "$scale_small_size" 8 16
run_case scale high hdfs-hdfs "$scale_label" "$scale_large_size" 8 16

python3 tests/hdfs_memory_budget.py --scale-gib "$scale_gib" --trace "$trace_output" "$output"
