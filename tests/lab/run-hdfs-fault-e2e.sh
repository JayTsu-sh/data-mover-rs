#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

run_id="${1:?run id required}"
artifact="${2:-hdfs-fault.log}"
validate_run_id "$run_id"
[[ -n "${LAB_HDFS_BASE_PATH:-}" && -r "${LAB_HDFS_CLIENT_FAULT_PROXY:-}" &&
   -S "${LAB_HDFS_CLIENT_FAULT_SOCKET:-}" ]] || {
  echo 'HDFS fault gate requires the shared tunnel in --client-faults mode' >&2
  exit 2
}
prepare_hdfs_kerberos "$run_id"
export LAB_HDFS_RUN_ROOT
LAB_HDFS_RUN_ROOT="$(hdfs_run_root "$run_id")"
: >"$artifact"

child_pid=
fault_phase=
fault() {
  python3 "$LAB_HDFS_CLIENT_FAULT_PROXY" "$LAB_HDFS_CLIENT_FAULT_SOCKET" "$@"
}

monotonic_ms() {
  python3 -c 'import time; print(time.monotonic_ns() // 1000000)'
}

start_fault() {
  fault_started="$(monotonic_ms)"
  fault_phase="$1"
  fault_target="$3"
  echo "phase=$fault_phase injection=$2 target=$fault_target" >>"$artifact"
  fault_baseline='{"rejected":{}}'
  fault "$2" "$fault_target" >/dev/null
  # The proxy counts connections already open at injection. Only replica-read
  # deliberately interrupts an existing client. All other probes start later.
  if [[ "$fault_phase" != replica-read ]]; then
    fault_baseline="$(fault state)"
  fi
}

# Report the per-node increment for this probe, excluding unrelated roles.
fault_hits() {
  fault state | python3 -c '
import json, sys
target = sys.argv[1]
nodes = {"namenodes": ["nn1", "nn2"], "datanodes": ["dn1", "dn2", "dn3"]}.get(target, [target])
baseline = json.loads(sys.argv[2])["rejected"]
counts = json.load(sys.stdin)["rejected"]
hits = {}
for node in nodes:
    before, current = baseline.get(node, 0), counts.get(node, 0)
    if type(before) is not int or type(current) is not int or not 0 <= before <= current:
        sys.exit("Invalid proxy hit counters")
    hits[node] = current - before
print("hits=" + str(sum(hits.values())), *(f"{node}={count}" for node, count in hits.items()))
sys.exit(0 if any(hits.values()) else 1)
' "$fault_target" "$fault_baseline"
}

require_fault_hit() {
  fault_hits >/dev/null || {
    echo "No confirmed proxy hit for $fault_phase" >&2
    return 1
  }
}

finish_fault() {
  local ended hits recovery_start recovered readback
  ended="$(monotonic_ms)"
  if ! hits="$(fault_hits)"; then
    echo "phase=$fault_phase ${hits:-hits=unknown} outcome=unconfirmed" >>"$artifact"
    return 1
  fi
  echo "phase=$fault_phase $hits exit_elapsed_ms=$((ended - fault_started))" >>"$artifact"
  fault clear >/dev/null
  recovery_start="$(monotonic_ms)"
  if [[ "${1:-}" == check-write ]]; then
    wait_for_hdfs_write
  fi
  # A full 256 MiB read can take longer than a lease-recovery probe.
  if ! readback="$(wait_for_inspect replicated.bin 90)" || [[ "$readback" != "$expected" ]]; then
    echo "phase=$fault_phase readback=failed" >>"$artifact"
    return 1
  fi
  recovered="$(monotonic_ms)"
  echo "phase=$fault_phase recovery_elapsed_ms=$((recovered - recovery_start)) readback=verified" >>"$artifact"
  fault_phase=
}

cleanup_fault_run() {
  local original_status="$1" cleanup_status=0
  # A further signal must not turn a partial cleanup into a success.
  trap 'cleanup_status=1' TERM INT HUP
  if [[ -n "$child_pid" ]]; then
    kill -KILL "$child_pid" 2>/dev/null || true
    wait "$child_pid" 2>/dev/null || true
  fi
  if [[ -n "$fault_phase" ]]; then
    local final_hits failed_at
    final_hits="$(fault_hits)" || final_hits="${final_hits:-hits=unknown}"
    local elapsed=unknown
    if failed_at="$(monotonic_ms)"; then elapsed=$((failed_at - fault_started)); fi
    echo "phase=$fault_phase outcome=failed $final_hits elapsed_ms=$elapsed" \
      >>"$artifact" || cleanup_status=1
  fi
  fault clear >/dev/null || cleanup_status=1
  cleanup_hdfs_run_root "$run_id" || cleanup_status=1
  echo "run_status=$original_status cleanup_status=$cleanup_status" >>"$artifact" || cleanup_status=1
  if (( original_status != 0 )); then exit "$original_status"; fi
  exit "$cleanup_status"
}
# EXIT alone can see the last successful command on process-group cancellation.
trap 'cleanup_fault_run $?' EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
trap 'exit 129' HUP

local_root="/tmp/data-mover-lab/$run_id/hdfs-fault"
mkdir -p "$local_root/source"

fixture="$local_root/source/replicated.bin"
python3 - "$fixture" <<'PY'
import pathlib
import sys

path = pathlib.Path(sys.argv[1])
chunk = bytes(range(251)) * 4096
remaining = 256 * 1024 * 1024 + 137
with path.open("wb") as output:
    while remaining:
        piece = chunk[:min(remaining, len(chunk))]
        output.write(piece)
        remaining -= len(piece)
PY

target_directory="$(cargo metadata --locked --no-deps --format-version 1 | \
  python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"
cargo build --locked --example storage_copy --example storage_inspect \
  --example hdfs_fault_mutation
copy_binary="$target_directory/debug/examples/storage_copy"
inspect_binary="$target_directory/debug/examples/storage_inspect"
mutation_binary="$target_directory/debug/examples/hdfs_fault_mutation"
hdfs_storage="$LAB_HDFS_RUN_ROOT/fault"

redact_log() {
  sed -E 's#(hdfs://)[^@[:space:]]+@#\1<redacted>@#g' "$1"
}

run_expect_failure() {
  local label="$1" timeout_seconds="$2" log_file="$3" status
  local expected="$4"
  shift 4
  set +e
  timeout --kill-after=1s "${timeout_seconds}s" "$@" >"$log_file" 2>&1
  status=$?
  set -e
  verify_failure "$label" "$timeout_seconds" "$log_file" "$expected" "$status"
}

verify_failure() {
  local label="$1" timeout_seconds="$2" log_file="$3" expected="$4" status="$5"
  if (( status == 0 )); then
    echo "$label unexpectedly succeeded" >&2
    return 1
  fi
  if (( status == 124 || status == 137 )); then
    echo "$label did not return within ${timeout_seconds}s" >&2
    redact_log "$log_file" >&2
    return 1
  fi
  if (( status != 1 )) || ! grep -Exq "FAULT ($expected)" "$log_file"; then
    echo "$label unexpected termination or failure classification (status $status)" >&2
    redact_log "$log_file" >&2
    return 1
  fi
  redact_log "$log_file" >>"$artifact"
  if grep -Fq "$LAB_HDFS_RUN_ROOT" "$log_file"; then
    echo "$label exposed the absolute HDFS run root" >&2
    return 1
  fi
}

wait_for_hdfs_write() {
  local attempt=0 readiness_path remaining budget deadline=$((SECONDS + 45))
  local log_file="$local_root/write-recovery.log"
  while (( (remaining = deadline - SECONDS) > 0 )); do
    budget=$((remaining < 5 ? remaining : 5))
    ((attempt+=1))
    # An outage can leave the previous probe path waiting for lease recovery.
    # Use a fresh path so this checks whether new writes work after recovery.
    readiness_path="readiness-${BASHPID}-${attempt}.bin"
    if timeout --kill-after=1s "${budget}s" "$mutation_binary" --storage "$hdfs_storage" \
      --path "$readiness_path" --phase seed >"$log_file" 2>&1; then
      (( SECONDS < deadline )) && return 0
      break
    fi
    if (( SECONDS < deadline )); then sleep 1; fi
  done
  redact_log "$log_file" | tee -a "$artifact" >&2
  echo "HDFS data plane did not become writable" >&2
  return 1
}

kill_mutation_at_checkpoint() {
  local phase="$1" path="$2" destination="${3:-}"
  local ready="$local_root/$phase.ready" go="$local_root/$phase.go"
  local log_file="$local_root/$phase.log" pid status
  local -a args
  rm -f -- "$ready" "$go"
  args=(--storage "$hdfs_storage" --path "$path" --phase "$phase" \
    --ready-file "$ready" --go-file "$go")
  if [[ -n "$destination" ]]; then
    args+=(--destination-path "$destination")
  fi
  "$mutation_binary" "${args[@]}" >"$log_file" 2>&1 &
  pid=$!
  child_pid="$pid"
  for _ in {1..400}; do
    [[ -f "$ready" ]] && break
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.05
  done
  if [[ ! -f "$ready" ]]; then
    redact_log "$log_file" >&2
    # The EXIT trap kills and reaps a late writer still waiting for its go file.
    echo "$phase mutation did not reach its checkpoint" >&2
    return 1
  fi
  # Never release the barrier. This checks process death before the mutation,
  # independently of the proxy tests that require observed network hits.
  kill -STOP "$pid"
  kill -KILL "$pid" 2>/dev/null || true
  set +e
  wait "$pid"
  status=$?
  set -e
  child_pid=
  if (( status != 137 )); then
    redact_log "$log_file" >&2
    echo "$phase mutation was not terminated by SIGKILL (status $status)" >&2
    return 1
  fi
  echo "phase=$phase injection=process-only signal=SIGKILL exit_status=$status" >>"$artifact"
  wait_for_hdfs_write
}

recover_killed_append() {
  # Only the fault-owned writer just confirmed dead by SIGKILL may be fenced.
  # A new write probe proves cluster health, not closure of this file's lease.
  local path="$1" log_file="$local_root/append-lease-recovery.log"
  if ! timeout --kill-after=1s 125s "$mutation_binary" --storage "$hdfs_storage" \
    --path "$path" --phase recover-lease >"$log_file" 2>&1; then
    redact_log "$log_file" | tee -a "$artifact" >&2
    echo "killed append lease did not recover: $path" >&2
    return 1
  fi
  redact_log "$log_file" >>"$artifact"
}

wait_for_inspect() {
  local path="$1" attempt_limit="${2:?probe time limit required}" output remaining probe_seconds
  local deadline=$((SECONDS + 90)) log_file="$local_root/inspect-recovery.log"
  while (( (remaining = deadline - SECONDS) > 0 )); do
    probe_seconds=$((remaining < attempt_limit ? remaining : attempt_limit))
    if output="$(timeout --kill-after=1s "${probe_seconds}s" \
      "$inspect_binary" --storage "$hdfs_storage" --path "$path" 2>"$log_file")"; then
      (( SECONDS < deadline )) || break
      printf '%s\n' "$output"
      return 0
    fi
    if (( SECONDS < deadline )); then sleep 1; fi
  done
  redact_log "$log_file" | tee -a "$artifact" >&2
  echo "HDFS path did not become independently readable: $path" >&2
  return 1
}

wait_for_hdfs_write
"$copy_binary" --source "$local_root/source" --destination "$hdfs_storage" \
  --path replicated.bin
expected="$("$inspect_binary" --storage "$local_root/source" --path replicated.bin)"

single_output="$local_root/single-datanode.out"
single_error="$local_root/single-datanode.err"
single_ready="$local_root/single-datanode.ready"
single_go="$local_root/single-datanode.go"
rm -f -- "$single_ready" "$single_go"
"$inspect_binary" --storage "$hdfs_storage" --path replicated.bin \
  --ready-file "$single_ready" --go-file "$single_go" \
  --chunk-delay-ms 500 \
  >"$single_output" 2>"$single_error" &
# The EXIT trap owns all failure paths until the inspector has exited.
child_pid=$!
for _ in {1..600}; do
  [[ -f "$single_ready" ]] && break
  kill -0 "$child_pid" 2>/dev/null || break
  sleep 0.05
done
if [[ ! -f "$single_ready" ]]; then
  echo "replica failover read did not reach its start barrier" >&2
  exit 1
fi
# No other client uses this run's proxy. Wait for the preceding write's sockets
# to disappear while the inspector is still blocked at the metadata barrier.
wait_for_replica_connections() {
  local phase="$1" deadline=$((SECONDS + 10)) node
  for _ in {1..150}; do
    node="$(fault state | python3 -c '
import json, sys
active = json.load(sys.stdin)["active"]
nodes = ("dn1", "dn2", "dn3")
if any(type(active.get(n)) is not int or active[n] < 0 for n in nodes):
    sys.exit("Invalid proxy connection counts")
print(next((n for n in nodes if active[n]), ""))
')" || return 1
    kill -0 "$child_pid" 2>/dev/null && (( SECONDS < deadline )) || return 1
    if [[ "$phase" == idle && -z "$node" || "$phase" == reading && -n "$node" ]]; then
      printf '%s' "$node"
      return 0
    fi
    sleep 0.03
  done
  return 1
}
wait_for_replica_connections idle || {
  echo "could not confirm idle DataNode connections before replica read" >&2
  exit 1
}
: >"$single_go"
active_datanode="$(wait_for_replica_connections reading)" || {
  echo "could not resolve the active DataNode connection" >&2
  exit 1
}
start_fault replica-read down "$active_datanode"
require_fault_hit
for _ in {1..900}; do
  kill -0 "$child_pid" 2>/dev/null || break
  sleep 0.1
done
if kill -0 "$child_pid" 2>/dev/null; then
  echo "replica failover read did not finish within 90 seconds" >&2
  exit 1
fi
wait "$child_pid"
child_pid=
actual="$(cat "$single_output")"
[[ "$actual" == "$expected" ]]
finish_fault
echo "single replica connection dropped during read: digest verified" >>"$artifact"

for role in datanodes namenodes; do
  start_fault "$role-disconnect" down "$role"
  # BlocksMissing/DataTransfer is mapped to transient entry corruption by HDFS.
  expected_failure='Entry Read Corruption Transient|Session Read (Connectivity|Timeout) Transient'
  if [[ "$role" == namenodes ]]; then
    expected_failure='Session (Connect|Observe) (Connectivity|Timeout) Transient'
  fi
  run_expect_failure "$role unavailable to client" 45 "$local_root/$role.log" "$expected_failure" \
    "$inspect_binary" --storage "$hdfs_storage" --path replicated.bin
  finish_fault check-write
  echo "$role connection loss: bounded failure and recovery verified" >>"$artifact"
done

start_fault silent-timeout stall datanodes
run_expect_failure 'silent DataNode connections' 25 "$local_root/stalled.log" 'Session Read Timeout Transient'  \
  "$inspect_binary" --storage "$hdfs_storage" --path replicated.bin

finish_fault
echo "silent DataNode connections: bounded failure and readback verified" >>"$artifact"

# Keep the watchdog outside the inspector's process tree. On timeout the EXIT
# trap still owns child_pid and reaps it before clearing the proxy.
wait_for_inspector_exit() {
  timeout --kill-after=1s 12s tail --pid="$child_pid" -s 0.05 -f /dev/null
  status=0
  wait "$child_pid" || status=$?
  child_pid=
}

start_fault token-cancel stall datanodes
cancel_file="$(mktemp -d "$local_root/cancel.XXXXXXXX")/trigger"
# Track the inspector itself so the EXIT trap can kill and reap it before proxy recovery.
"$inspect_binary" --storage "$hdfs_storage" --path replicated.bin --cancel-file "$cancel_file" \
  >"$local_root/token-read.log" 2>&1 &
child_pid=$!
for _ in {1..100}; do
  if require_fault_hit 2>/dev/null; then break; fi
  kill -0 "$child_pid" 2>/dev/null || break
  sleep 0.025
done
require_fault_hit
: >"$cancel_file"
wait_for_inspector_exit
verify_failure 'cancel stalled read' 12 "$local_root/token-read.log" 'Entry Read Cancelled Transient' "$status"
awk -F= '
  /^cancel_elapsed_ms=/ {
    samples++
    if ($0 !~ /^cancel_elapsed_ms=[0-9]+$/ || $2 + 0 > 2000) invalid = 1
  }
  END { exit (samples != 1 || invalid) }
' "$local_root/token-read.log" || {
  echo "expected one cancellation latency within 2000 ms" >&2
  exit 1
}
finish_fault
echo "silent DataNode connection: token cancellation and readback verified" >>"$artifact"

start_fault sigterm stall datanodes
"$inspect_binary" --storage "$hdfs_storage" --path replicated.bin \
  >"$local_root/cancelled-read.log" 2>&1 &
child_pid=$!
for _ in {1..40}; do
  if require_fault_hit 2>/dev/null; then break; fi
  kill -0 "$child_pid" 2>/dev/null || break
  sleep 0.025
done
require_fault_hit
kill -TERM "$child_pid"
wait_for_inspector_exit
[[ "$status" == 143 ]] || { echo "stalled DataNode read cancellation returned status $status" >&2; exit 1; }
finish_fault
echo "silent DataNode connection: SIGTERM and readback verified" >>"$artifact"

kill_mutation_at_checkpoint create create-killed.bin
run_expect_failure "killed create final path" 15 "$local_root/create-inspect.log" 'Entry Observe NotFound Permanent'  \
  "$inspect_binary" --storage "$hdfs_storage" --path create-killed.bin

kill_mutation_at_checkpoint close close-killed.bin
"$inspect_binary" --storage "$hdfs_storage" --path close-killed.bin >/dev/null

"$mutation_binary" --storage "$hdfs_storage" --path append-killed.bin --phase seed
before_append="$("$inspect_binary" --storage "$hdfs_storage" --path append-killed.bin)"
kill_mutation_at_checkpoint append append-killed.bin
recover_killed_append append-killed.bin
after_append="$(wait_for_inspect append-killed.bin 15)"
# The barrier before write_bytes was never released. Recovery must retain the seeded length and digest.
[[ "$after_append" == "$before_append" ]]

"$mutation_binary" --storage "$hdfs_storage" --path rename-source.bin --phase seed
rename_source="$("$inspect_binary" --storage "$hdfs_storage" --path rename-source.bin)"
kill_mutation_at_checkpoint rename rename-source.bin rename-destination.bin
[[ "$("$inspect_binary" --storage "$hdfs_storage" --path rename-source.bin)" == "$rename_source" ]]
run_expect_failure "killed rename destination" 15 "$local_root/rename-inspect.log" 'Entry Observe NotFound Permanent'  \
  "$inspect_binary" --storage "$hdfs_storage" --path rename-destination.bin

"$mutation_binary" --storage "$hdfs_storage" --path metadata-killed.bin --phase seed
kill_mutation_at_checkpoint metadata metadata-killed.bin
mode="$("$inspect_binary" --storage "$hdfs_storage" --path metadata-killed.bin --print-mode)"
[[ "$mode" == 644 ]]
