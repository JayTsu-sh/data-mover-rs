#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

run_id="${1:?run id required}"
validate_run_id "$run_id"
mode="${LAB_HDFS_MODE:-shared}"
if [[ $# != 1 && ! ( $# == 2 && "$mode" == dedicated && "$2" == --restore-only ) ]]; then
  echo 'Expected a run ID alone or a dedicated run ID followed by --restore-only' >&2
  exit 2
fi
case "$mode" in
  shared)
    [[ -n "${LAB_HDFS_BASE_PATH:-}" && -z "${LAB_HDFS_CLIENT_FAULT_SOCKET:-}" ]] || exit 2
    ;;
  dedicated)
    gate_mode=--switch
    if (( $# == 2 )); then gate_mode=--restore-only; fi
    python3 tests/hdfs_dedicated_gate.py "$run_id" "$gate_mode"
    export LAB_HDFS_LOCATION=hdfs://hdfs-ha/ LAB_HDFS_CONFIG_DIR="$LAB_HDFS_HA_CONFIG_DIR"
    source "$(dirname "$0")/hdfs-dedicated-ha.sh"
    state_dir="$HOME/.local/state/data-mover-hdfs-ha"
    mkdir -p -m 700 "$state_dir"
    [[ ! -L "$state_dir" && -O "$state_dir" && "$(stat -c %a "$state_dir")" == 700 ]] || exit 2
    restore_file="$state_dir/$run_id"
    if (( $# == 2 )); then
      ha_restore
      exit 0
    fi
    if compgen -G "$state_dir/*" >/dev/null; then
      echo 'Previous run needs HA restoration' >&2
      exit 1
    fi
    ;;
  *) exit 2 ;;
esac
prepare_hdfs_kerberos "$run_id"
export LAB_HDFS_RUN_ROOT
LAB_HDFS_RUN_ROOT="$(hdfs_run_root "$run_id")"
local_root="$(mktemp -d "${RUNNER_TEMP:-/tmp}/hdfs-ha-observer.XXXXXXXX")"
ready="$local_root/ready"
stop="$local_root/stop"
observer_pid=
interrupted=false
before=
after=

run_shared_cleanup() {
  local gate ack supervisor result=0
  # A newly forked shell can still ignore the tunnel signal. Wait until the
  # child handles cancellation before deciding whether to start cleanup.
  mkfifo "$local_root/start" "$local_root/ack" || return 1
  exec {gate}<>"$local_root/start" {ack}<>"$local_root/ack" || return 1
  (
    trap 'exit 143' TERM INT HUP
    printf 'ready\n' >&"$ack" || exit 1
    read -r -t 5 -u "$gate" decision && [[ "$decision" == start ]] || exit 1
    # Only the receiver knows whether it accepted the grant. It may already
    # be running while the controller is still returning from the write.
    : > "$local_root/authorized" || exit 1
    exec {gate}>&- {ack}>&-
    exec "$@"
  ) &
  supervisor=$!
  if [[ "$interrupted" == false ]] && read -r -t 5 -u "$ack" reply &&
      [[ "$reply" == ready && "$interrupted" == false ]]; then
    printf 'start\n' >&"$gate"
  else
    printf 'cancel\n' >&"$gate"
  fi
  exec {gate}>&- {ack}>&-
  # A signal can arrive before wait or interrupt it. Reap the supervisor
  # before the tunnel drops its lock in either case.
  if [[ "$interrupted" == false ]]; then
    wait "$supervisor" || result=$?
  fi
  if [[ "$interrupted" == true ]]; then
    trap '' TERM INT HUP
    kill -TERM "$supervisor" 2>/dev/null || true
    # The final wait owns the cleanup result, including a successful exit
    # that raced with the controller's cancellation.
    wait "$supervisor"
  else
    return "$result"
  fi
}

cleanup() {
  local status=$? cleanup_status=0
  # Once finalization starts, a second exit would bypass the observation
  # report and local teardown. The supervisor receives group signals itself.
  trap 'interrupted=true' TERM INT HUP
  local restoration=skipped observation=success outcome=success fingerprint="${LAB_HDFS_FINGERPRINT:-}"
  if [[ -n "$observer_pid" ]]; then
    kill "$observer_pid" 2>/dev/null || true
    wait "$observer_pid" 2>/dev/null || true
  fi
  if [[ "$mode" == dedicated ]]; then
    fingerprint="hdfs-ha-kerberos/$LAB_HDFS_HA_NAMENODE1_HOST+$LAB_HDFS_HA_NAMENODE2_HOST"
    if [[ -f "$restore_file" ]]; then
      if ha_restore; then
        restoration=success
      else
        restoration=failure
        cleanup_status=1
      fi
    fi
  fi
  # The tunnel watchdog can kill the controller before the 300 s cleanup
  # deadline. A cancelled shared run must reconcile under a fresh tunnel.
  local lab_dir
  lab_dir="$(dirname "$0")" || cleanup_status=$?
  local -a command=("$lab_dir/cleanup-timeout.py" --grace 5 300 "$lab_dir/cleanup-run.sh" "$run_id" --hdfs-only)
  if [[ "$mode" == shared ]]; then
    if (( cleanup_status == 0 )) && [[ "$interrupted" == false ]]; then
      run_shared_cleanup "${command[@]}" || cleanup_status=$?
    fi
    # Cancellation may also interrupt setup itself. A setup error without
    # cancellation remains a failure, even if no deletion could start.
    if [[ "$interrupted" == true && ! -e "$local_root/authorized" ]]; then outcome=skipped; fi
  elif (( cleanup_status == 0 )); then
    "${command[@]}" || cleanup_status=$?
  else
    outcome=skipped
  fi
  rm -r -- "$local_root" || cleanup_status=$?
  if [[ -n "${HDFS_HA_OUTPUT:-}" ]]; then
    if (( status != 0 )); then observation=failure; fi
    if (( cleanup_status != 0 )) && [[ "$outcome" != skipped ]]; then outcome=failure; fi
    printf 'fingerprint=%s\nactive_before=%s\nactive_after=%s\nobservation=%s\ncleanup=%s\n' \
      "$fingerprint" "$before" "$after" "$observation" "$outcome" >> "$HDFS_HA_OUTPUT"
    if [[ "$mode" == dedicated ]]; then
      printf 'restoration=%s\n' "$restoration" >> "$HDFS_HA_OUTPUT"
    fi
  fi
  if (( status != 0 )); then exit "$status"; fi
  if [[ "$interrupted" == true ]]; then exit 143; fi
  exit "$cleanup_status"
}
trap cleanup EXIT
trap 'interrupted=true; exit 143' TERM INT HUP

source .claude/skills/_shared/cargo_examples.sh
cargo_build_examples --locked hdfs_ha_probe
probe="$(cargo_example_binary hdfs_ha_probe)"
args=(--storage "$LAB_HDFS_RUN_ROOT/ha" --config-dir "$LAB_HDFS_CONFIG_DIR")
active_namenode() {
  local remaining="${1:-30}"
  if [[ "$mode" == dedicated ]]; then
    if [[ -f "$restore_file" ]]; then
      local peer=$((3 - ${before#nn}))
      local budget=$((remaining < 30 ? remaining : 30))
      local state
      state="$(ha_admin "$budget" "$peer" -getServiceState "nn$peer")" || return 1
      [[ "$state" == active ]] || return 1
      echo "nn$peer"
    else
      ha_pair
    fi
    return
  fi
  local budget=$((remaining < 20 ? remaining : 20))
  timeout --kill-after=1s "${budget}s" python3 tests/hdfs_ha_gate.py --timeout "$budget" --ssh-dir \
    "${LAB_HDFS_MEMORY_CAPACITY_SSH_DIR:-$HOME/.local/share/terrasync-hdfs-ci}"
}

confirm_active() {
  local node
  node="$(active_namenode)" || return 1
  [[ "$node" == "$1" ]]
}

timeout --kill-after=1s 60s "$probe" "${args[@]}" --action seed
expected="$(timeout --kill-after=1s 60s "$probe" "${args[@]}" --action inspect)"
# Allow for startup, role queries, readback and the final stat outside the switch window.
switch_window=360
observer_budget=$((switch_window + 240))
if [[ "$mode" == dedicated ]]; then
  # Verify both VMs outside the observer lifetime. The service action still
  # rechecks the active VM before the final role and observer checks.
  ha_check_node 1
  ha_check_node 2
  # Two role samples (120s), RPC validation (30s), VM recheck (60s) and stop (30s).
  observer_budget=$((observer_budget + 240))
fi
timeout --kill-after=1s "${observer_budget}s" "$probe" "${args[@]}" --action metadata-loop \
  --ready-file "$ready" --stop-file "$stop" &
observer_pid=$!
for _ in {1..100}; do
  [[ -f "$ready" ]] && break
  kill -0 "$observer_pid" 2>/dev/null || break
  sleep 0.1
done
[[ -f "$ready" ]] || { echo 'HDFS HA metadata observer did not start' >&2; exit 1; }

require_observer() {
  kill -0 "$observer_pid" 2>/dev/null || {
    echo 'HDFS HA metadata observer exited early' >&2
    return 1
  }
}

before="$(active_namenode)"
if [[ "$mode" == dedicated ]]; then
  ha_stop_active "$before"
else
  require_observer
  echo "HDFS HA observer ready. Active NameNode is $before. Operator may now perform the planned switch."
fi
deadline=$((SECONDS + switch_window))
while (( (remaining = deadline - SECONDS) > 0 )); do
  require_observer
  if node="$(active_namenode "$remaining")" && (( SECONDS < deadline )) && [[ "$node" != "$before" ]]; then
    after="$node"
    break
  fi
  remaining=$((deadline - SECONDS))
  (( remaining > 0 )) || break
  sleep "$((remaining < 2 ? remaining : 2))"
done
[[ -n "$after" ]] || { echo 'No NameNode role change observed within the maintenance window' >&2; exit 1; }
actual="$(timeout --kill-after=1s 60s "$probe" "${args[@]}" --action inspect)"
[[ "$actual" == "$expected" ]]
confirm_active "$after"
: >"$stop"
wait "$observer_pid"
observer_pid=
confirm_active "$after"
echo "$mode HDFS HA switch $before to $after verified with continuous metadata and unchanged content"
