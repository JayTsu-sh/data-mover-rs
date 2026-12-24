#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

run_id="${1:?run id required}"
validate_run_id "$run_id"
[[ -n "${LAB_HDFS_BASE_PATH:-}" && -z "${LAB_HDFS_CLIENT_FAULT_SOCKET:-}" ]] || {
  echo 'HDFS HA observation requires the shared tunnel with regular forwarding' >&2
  exit 2
}
prepare_hdfs_kerberos "$run_id"
export LAB_HDFS_RUN_ROOT
LAB_HDFS_RUN_ROOT="$(hdfs_run_root "$run_id")"
local_root="$(mktemp -d "${RUNNER_TEMP:-/tmp}/hdfs-ha-observer.XXXXXXXX")"
ready="$local_root/ready"
stop="$local_root/stop"
observer_pid=

cleanup() {
  local status=$? cleanup_status=0
  if [[ -n "$observer_pid" ]]; then
    kill "$observer_pid" 2>/dev/null || true
    wait "$observer_pid" 2>/dev/null || true
  fi
  cargo test --test hdfs_native_contract nightly_lab_cleanup_confined_run_root -- \
    --ignored --exact --test-threads=1 || cleanup_status=$?
  rm -r -- "$local_root"
  if (( status != 0 )); then exit "$status"; fi
  exit "$cleanup_status"
}
trap cleanup EXIT

target_directory="$(cargo metadata --locked --no-deps --format-version 1 | \
  python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
cargo build --locked --example hdfs_ha_probe
probe="$target_directory/debug/examples/hdfs_ha_probe"
args=(--storage "$LAB_HDFS_RUN_ROOT/ha" --config-dir "$LAB_HDFS_CONFIG_DIR")
active_namenode() {
  timeout --kill-after=1s 20s python3 tests/hdfs_ha_gate.py --ssh-dir \
    "${LAB_HDFS_MEMORY_CAPACITY_SSH_DIR:-$HOME/.local/share/terrasync-hdfs-ci}"
}

timeout --kill-after=1s 60s "$probe" "${args[@]}" --action seed
expected="$(timeout --kill-after=1s 60s "$probe" "${args[@]}" --action inspect)"
# Allow for startup, role queries, readback and the final stat outside the switch window.
switch_window=360
observer_budget=$((switch_window + 240))
timeout --kill-after=1s "${observer_budget}s" "$probe" "${args[@]}" --action metadata-loop \
  --ready-file "$ready" --stop-file "$stop" &
observer_pid=$!
for _ in {1..100}; do
  [[ -f "$ready" ]] && break
  kill -0 "$observer_pid" 2>/dev/null || break
  sleep 0.1
done
[[ -f "$ready" ]] || { echo 'HDFS HA metadata observer did not start' >&2; exit 1; }

before="$(active_namenode)"
echo "HDFS HA observer ready. Active NameNode is $before. Operator may now perform the planned switch."
deadline=$((SECONDS + switch_window))
after=
while (( SECONDS < deadline )); do
  kill -0 "$observer_pid" 2>/dev/null || { echo 'HDFS HA metadata observer exited early' >&2; exit 1; }
  if node="$(active_namenode)" && [[ "$node" != "$before" ]]; then
    after="$node"
    break
  fi
  sleep 2
done
[[ -n "$after" ]] || { echo 'No NameNode role change observed within the maintenance window' >&2; exit 1; }
actual="$(timeout --kill-after=1s 60s "$probe" "${args[@]}" --action inspect)"
[[ "$actual" == "$expected" ]]
[[ "$(active_namenode)" == "$after" ]]
: >"$stop"
wait "$observer_pid"
[[ "$(active_namenode)" == "$after" ]]
observer_pid=
echo "HDFS HA switch $before to $after verified with continuous metadata and unchanged content"
