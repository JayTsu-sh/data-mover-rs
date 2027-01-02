"""Test the run-scoped HDFS fault gate and its recovery checks."""
import os
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUNNER = (ROOT / "tests/lab/run-hdfs-fault-e2e.sh").read_text()


def test_fault_gate_requires_its_own_proxy_before_preparing_credentials():
    result = subprocess.run(
        ["bash", str(ROOT / "tests/lab/run-hdfs-fault-e2e.sh"), "nightly-no-fault-proxy"],
        env={**os.environ, "RUN_ID": "nightly-no-fault-proxy", "LAB_HDFS_BASE_PATH": "/tmp/shared-lab",
             "LAB_HDFS_CLIENT_FAULT_SOCKET": "", "LAB_HDFS_CLIENT_FAULT_PROXY": ""},
        text=True, capture_output=True, timeout=5, check=False,
    )
    assert result.returncode == 2
    assert "requires the shared tunnel in --client-faults mode" in result.stderr


def test_failure_commands_must_finish_before_their_deadline() -> None:
    assert "status == 124" in RUNNER
    assert "did not return within" in RUNNER
    assert 'grep -Fq "$LAB_HDFS_RUN_ROOT"' in RUNNER


def test_mutation_checkpoints_are_killed_and_independently_inspected() -> None:
    for phase in ("create", "close", "append", "rename", "metadata"):
        assert f"kill_mutation_at_checkpoint {phase} " in RUNNER
    assert 'kill -STOP "$pid"' in RUNNER
    assert 'kill -KILL "$pid"' in RUNNER
    assert "status != 137" in RUNNER
    assert "wait_for_inspect append-killed.bin" in RUNNER


def test_replica_failover_read_uses_a_start_barrier_before_socket_detection() -> None:
    assert '--ready-file "$single_ready" --go-file "$single_go"' in RUNNER
    assert ': >"$single_go"' in RUNNER
    assert 'active_datanode="$(wait_for_replica_connections reading)' in RUNNER
    assert 'start_fault replica-read down "$active_datanode"' in RUNNER
    assert '[[ "$actual" == "$expected" ]]' in RUNNER


def test_kerberos_checks_use_the_instance_credential_probe() -> None:
    assert "/opt/hadoop/bin/hdfs" not in RUNNER
    assert '--path close-killed.bin' in RUNNER
    assert '--path metadata-killed.bin --print-mode' in RUNNER


def test_cluster_recovery_is_followed_by_a_real_write_probe() -> None:
    assert "wait_for_hdfs_write()" in RUNNER
    assert 'readiness_path="readiness-${BASHPID}-${attempt}.bin"' in RUNNER
    assert '--path "$readiness_path" --phase seed' in RUNNER
    assert RUNNER.count("wait_for_hdfs_write") >= 3


def test_write_recovery_limits_the_last_attempt_and_rejects_late_success():
    start = RUNNER.index("wait_for_hdfs_write() {")
    script = RUNNER[start:RUNNER.index("\n}", start) + 2] + r"""
set -eu
local_root=$1 artifact=$1/artifact mutation_binary=unused hdfs_storage=unused
# Disable the automatic Bash clock so elapsed time is deterministic.
unset SECONDS
SECONDS=0
sleep() { echo sleep; ((SECONDS+=$1)); }
redact_log() { cat "$1"; }
timeout() {
  echo "$SECONDS $2" >&3
  if (( SECONDS == 0 )); then SECONDS=43; return 1; fi
  SECONDS=$FINISH
  return "$STATUS"
}
wait_for_hdfs_write 3>&1
"""
    with tempfile.TemporaryDirectory() as root:
        for finish, status, expected in ((44, 0, 0), (45, 0, 1), (48, 0, 1), (45, 1, 1)):
            result = subprocess.run(
                ["bash", "-c", script, "_", root], env=dict(os.environ, FINISH=str(finish), STATUS=str(status)),
                capture_output=True, text=True, timeout=3,
            )
            assert result.returncode == expected, result
            assert result.stdout.splitlines() == ["0 5s", "sleep", "44 1s"], result


def test_network_readback_uses_the_remaining_window_and_rejects_late_results():
    functions = []
    for name in ("redact_log", "finish_fault", "wait_for_inspect"):
        start = RUNNER.index(f"{name}() {{")
        functions.append(RUNNER[start:RUNNER.index("\n}", start) + 2])
    script = "\n".join(functions) + r"""
set -euT
local_root=. artifact=artifact hdfs_storage=unused inspect_binary=unused expected=digest
fault_phase=disconnect fault_started=0
monotonic_ms() { echo 1; }
fault_hits() { echo hits=1; }
fault() { :; }
unset SECONDS
SECONDS=0
timeout() {
  echo "$2" >> budgets
  if [[ $SCENARIO == slow ]]; then
    (( ${2%s} >= 20 )) || return 124
  elif (( SECONDS == 0 )); then
    return 1
  fi
  echo digest
}
sleep() {
  if [[ $SCENARIO == slow ]]; then SECONDS=90; else SECONDS=89; fi
}
# Advance the parent shell clock after the command substitution returns.
trap 'if [[ ${output:-} == digest && $SCENARIO == late ]]; then SECONDS=90; fi' DEBUG
finish_fault
"""
    for scenario, success, budgets in (("slow", True, ["90s"]), ("last", True, ["90s", "1s"]),
                                       ("late", False, ["90s", "1s"])):
        with tempfile.TemporaryDirectory() as root:
            result = subprocess.run(["bash", "-c", script], cwd=root, env=dict(os.environ, SCENARIO=scenario),
                                    text=True, capture_output=True, timeout=3)
            assert (result.returncode == 0) == success, result
            assert Path(root, "budgets").read_text().splitlines() == budgets
            assert ("readback=verified" in Path(root, "artifact").read_text()) == success


def test_killed_append_explicitly_recovers_its_lease_before_exact_content_validation() -> None:
    killed = RUNNER.index("kill_mutation_at_checkpoint append append-killed.bin")
    recover = RUNNER.index("recover_killed_append append-killed.bin", killed)
    inspect = RUNNER.index("wait_for_inspect append-killed.bin", recover)
    assert killed < recover < inspect
    assert '[[ "$after_append" == "$before_append" ]]' in RUNNER
    assert '--phase recover-lease' in RUNNER
    assert "--kill-after=1s" in RUNNER
    assert 'redact_log "$log_file" | tee -a "$artifact" >&2' in RUNNER


def test_recovery_helpers_execute_in_order_and_preserve_failure_evidence() -> None:
    # Execute the actual shell functions, not a Python copy of their logic.
    functions = ""
    for name in ("redact_log", "recover_killed_append", "wait_for_inspect"):
        start = RUNNER.index(f"{name}() {{")
        end = RUNNER.index("\n}", start) + 2
        functions += RUNNER[start:end] + "\n"
    script = "set -euo pipefail\n" + functions + r'''
artifact="$local_root/artifact"
hdfs_storage=hdfs://private-principal@example.invalid/isolated-root
mutation_binary=mutation_probe
inspect_binary=inspect_probe
timeout() { printf '%s\n' "$*" >>"$local_root/timeouts"; shift 2; "$@"; }
sleep() { SECONDS=$((SECONDS + 100)); }
mutation_probe() {
  [[ "$*" == *"--phase recover-lease"* ]]
  if [[ "$failure_mode" == recovery ]]; then
    echo 'recovery diagnostic hdfs://private-principal@example.invalid/isolated-root'
    return 7
  fi
  touch "$local_root/recovered"
}
inspect_probe() {
  test -f "$local_root/recovered"
  touch "$local_root/inspected"
  if [[ "$failure_mode" == inspection ]]; then
    echo 'inspection diagnostic hdfs://private-principal@example.invalid/isolated-root' >&2
    return 8
  fi
  printf '4194321\tseed-digest\n'
}
recover_killed_append append-killed.bin
output="$(wait_for_inspect append-killed.bin 15)"
[[ "$output" == $'4194321\tseed-digest' ]]
'''
    for mode in ("none", "recovery", "inspection"):
        with tempfile.TemporaryDirectory(prefix="hdfs-fault-contract-") as directory:
            result = subprocess.run(
                ["bash", "-c", script], capture_output=True, text=True, timeout=5, check=False,
                env={**os.environ, "local_root": directory, "failure_mode": mode},
            )
            root = Path(directory)
            if mode == "none":
                assert result.returncode == 0, result.stderr
                assert (root / "inspected").exists()
            else:
                assert result.returncode != 0
                assert f"{mode} diagnostic" in (root / "artifact").read_text()
                assert "private-principal" not in (root / "artifact").read_text()
                if mode == "recovery":
                    assert not (root / "inspected").exists()
            timeouts = (root / "timeouts").read_text()
            assert "--kill-after=1s 125s" in timeouts
            if mode != "recovery":
                assert "--kill-after=1s 15s" in timeouts


def test_disconnect_requires_typed_evidence_and_normal_failure_exit():
    functions = []
    for name in ("redact_log", "verify_failure", "run_expect_failure"):
        start = RUNNER.index(f"{name}() {{")
        functions.append(RUNNER[start:RUNNER.index("\n}", start) + 2])
    script = "\n".join(functions) + r'''
artifact="$1/artifact"
LAB_HDFS_RUN_ROOT=/private/run
run_expect_failure "disconnected" 3 "$1/log" 'Session Connect Connectivity Transient' \
    bash -c 'echo "$1"; exit "$2"' _ "$2" "$3"
'''
    evidence = "FAULT Session Connect Connectivity Transient"
    with tempfile.TemporaryDirectory() as root:
        for line, status, valid in (
            (evidence, 1, True), (evidence, 101, False), (evidence, 139, False),
            (evidence, 0, False), ("untyped", 1, False),
            ("FAULT Session Connect PermissionDenied Permanent", 1, False),
            ("FAULT Session Read Connectivity Transient", 1, False),
        ):
            result = subprocess.run(
                ["bash", "-ceu", script, "_", root, line, str(status)],
                check=False, capture_output=True, timeout=5,
            )
            assert (result.returncode == 0) == valid, (line, status, result.stderr)


def test_controller_signal_records_interruption_and_still_attempts_cleanup():
    cleanup = RUNNER[RUNNER.index("cleanup_fault_run() {"):RUNNER.index('local_root="/tmp/')]
    script = r'''
set -euo pipefail
artifact=artifact child_pid= fault_phase= run_id=nightly-test
fault() { echo "$1" >> actions; }
cleanup_hdfs_run_root() { echo cleanup >> actions; return "$CLEANUP"; }
''' + cleanup + r'''
bash -c 'kill -"$SIGNAL" 0; sleep 1'
echo unexpected >> actions
'''
    for sig, code in (("TERM", 143), ("HUP", 129), ("INT", 130)):
        for failure in (0, 1):
            with tempfile.TemporaryDirectory() as root:
                result = subprocess.run(["bash", "-c", script], cwd=root, start_new_session=True,
                                        env=dict(os.environ, SIGNAL=sig, CLEANUP=str(failure)),
                                        text=True, capture_output=True, timeout=5)
                assert result.returncode == code, result
                assert Path(root, "actions").read_text().splitlines() == ["clear", "cleanup"]
                assert Path(root, "artifact").read_text().strip() == f"run_status={code} cleanup_status={failure}"


def test_missed_fault_reaps_inspector_before_proxy_clear():
    start = RUNNER.index("cleanup_fault_run() {")
    cleanup = RUNNER[start:RUNNER.index("\n}", start) + 2]
    start = RUNNER.index('cancel_file="$(mktemp')
    launch = RUNNER[start:RUNNER.index("for _ in {1..100}", start)]
    script = cleanup + r'''
set -eu
local_root=$1
artifact=$1/artifact
fault_phase=token-cancel
fault_started=10
fault_hits() { echo hits=0; return 1; }
monotonic_ms() { echo 15; }
inspect_binary=$1/inspect
hdfs_storage=unused
fault() {
  [[ "$1" == clear ]] && ! kill -0 "$(<"$local_root/pid")" 2>/dev/null
}
run_id=nightly-test
cleanup_hdfs_run_root() { [[ $1 == "$run_id" ]]; }
''' + launch + r'''
for _ in {1..100}; do
  [[ -s "$local_root/pid" ]] && break
  sleep .01
done
[[ -s "$local_root/pid" ]]
cleanup_fault_run 0
'''
    with tempfile.TemporaryDirectory() as root:
        probe = Path(root) / "inspect"
        probe.write_text('#!/bin/bash\necho "$$" >"$(dirname "$0")/pid"\nexec sleep 3\n')
        probe.chmod(0o700)
        subprocess.run(["bash", "-c", script, "_", root], check=True, timeout=5)
        log = (Path(root) / "artifact").read_text()
        assert "outcome=failed hits=0 elapsed_ms=5" in log
        assert "cleanup_status=0" in log


def test_replica_injection_only_targets_connections_after_an_idle_barrier():
    replica = RUNNER[RUNNER.index('single_output='):RUNNER.index('for role in datanodes')]
    helpers = RUNNER[RUNNER.index("monotonic_ms() {"):RUNNER.index('local_root="/tmp/')]
    script = r'''
set -euo pipefail
local_root=. artifact=artifact run_id=nightly-test hdfs_storage=unused
inspect_binary=./inspect child_pid= fault_phase= expected=digest
cleanup_hdfs_run_root() { echo cleanup >>events; }
wait_for_inspect() { echo digest; }
fault() {
  case $1 in
    state)
      old=1 new=0
      if [[ -e "$single_go" ]]; then
        new=1
        if [[ -e drained ]]; then old=0; fi
      elif [[ $mode == invalid ]]; then
        old=true
      elif [[ $mode == drain && -f pending ]]; then
        touch drained
        old=0
      else
        touch pending
      fi
      printf '{"active":{"dn1":%s,"dn2":%s,"dn3":0},"rejected":{"dn1":1,"dn2":1}}' "$old" "$new" ;;
    down) echo "down $2" >>events; touch hit ;;
    clear) echo clear >>events ;;
  esac
}
''' + helpers + replica.replace("{1..150}", "{1..4}")
    for mode in ("drain", "stuck", "invalid"):
        with tempfile.TemporaryDirectory() as root:
            probe = Path(root, "inspect")
            probe.write_text("""#!/bin/bash
touch single-datanode.ready
while [[ ! -e hit ]]; do sleep .01; done
echo digest
""")
            probe.chmod(0o700)
            result = subprocess.run(["bash", "-c", script], cwd=root, timeout=6, capture_output=True,
                                    env=dict(os.environ, mode=mode), text=True)
            events = Path(root, "events").read_text().splitlines()
            assert events[-2:] == ["clear", "cleanup"]
            if mode == "drain":
                assert result.returncode == 0, result.stderr
                assert events == ["down dn2", "clear", "clear", "cleanup"]
                assert "readback=verified" in Path(root, "artifact").read_text()
            else:
                assert result.returncode != 0
                assert not Path(root, "single-datanode.go").exists()
                assert events == ["clear", "cleanup"]


def test_token_gate_requires_one_in_budget_elapsed_sample():
    helpers = RUNNER[RUNNER.index("redact_log() {"):RUNNER.index("wait_for_hdfs_write() {")]
    token = RUNNER[RUNNER.index("wait_for_inspector_exit() {"):RUNNER.index("start_fault sigterm")]
    script = helpers + r'''
local_root=. artifact=artifact hdfs_storage=unused LAB_HDFS_RUN_ROOT=/private/run
inspect_binary=./inspect
start_fault() { :; }
require_fault_hit() { :; }
finish_fault() { touch finished; }
''' + token
    for values, valid in ((["0"], True), (["2000"], True), (["2001"], False), (["2200"], False),
                          ([], False), (["10", "10"], False), (["-1", "2"], False), (["1ms"], False)):
        with tempfile.TemporaryDirectory() as root:
            probe = Path(root, "inspect")
            probe.write_text("#!/bin/bash\necho 'FAULT Entry Read Cancelled Transient'\n"
                             + "".join(f"echo cancel_elapsed_ms={v}\n" for v in values) + "exit 1\n")
            probe.chmod(0o700)
            result = subprocess.run(["bash", "-ceu", script], cwd=root, capture_output=True, timeout=5)
            assert (result.returncode == 0) == valid, (values, result.stderr)
            assert Path(root, "finished").exists() == valid


def test_replica_failures_reap_term_ignoring_inspector_before_clear():
    cleanup = RUNNER[RUNNER.index("cleanup_fault_run() {"):RUNNER.index('local_root="/tmp/')]
    replica = RUNNER[RUNNER.index('single_output='):RUNNER.index('actual="$(cat "$single_output")"')]
    # Keep the actual launch, failure branches and EXIT trap. Shorten polling only.
    script = r'''
set -euo pipefail
local_root=. artifact=artifact run_id=nightly-test hdfs_storage=unused
inspect_binary=./inspect child_pid= fault_phase=
sleep() {
  for _ in {1..100}; do
    [[ -s pid ]] && return 0
    command sleep .01
  done
  return 1
}
fault() {
  case $1 in
    state)
      if [[ ! -f "$single_go" ]]; then active=0; fi
      printf '{"active":{"dn1":%s,"dn2":0,"dn3":0}}' "$active" ;;
    clear) ! kill -0 "$(<pid)" 2>/dev/null && echo clear >> events ;;
  esac
}
start_fault() { fault_phase=$1; fault_started=0; }
require_fault_hit() { :; }
fault_hits() { echo hits=1; }
monotonic_ms() { echo 1; }
cleanup_hdfs_run_root() { echo cleanup >> events; }
''' + cleanup + replica.replace("{1..150}", "{1..1}")
    for stage, error in (("ready", "start barrier"), ("node", "active DataNode"), ("read", "90 seconds")):
        with tempfile.TemporaryDirectory() as root:
            probe = Path(root, "inspect")
            probe.write_text('''#!/usr/bin/env python3
import os, signal, sys, time
from pathlib import Path
signal.signal(signal.SIGTERM, signal.SIG_IGN)
if os.environ["stage"] != "ready":
    Path(sys.argv[sys.argv.index("--ready-file") + 1]).touch()
Path("pid").write_text(str(os.getpid()))
time.sleep(2)
Path("expired").touch()
''')
            probe.chmod(0o700)
            result = subprocess.run(["bash", "-c", script], cwd=root, timeout=5, capture_output=True,
                                    env=dict(os.environ, stage=stage, active=str(int(stage == "read"))), text=True)
            assert result.returncode == 1 and error in result.stderr, result
            assert not Path(root, "expired").exists(), stage
            assert Path(root, "events").read_text().splitlines() == ["clear", "cleanup"]
            log = Path(root, "artifact").read_text()
            assert "run_status=1 cleanup_status=0" in log
            assert ("phase=replica-read outcome=failed hits=1" in log) == (stage == "read")


def test_sigterm_watchdog_reaps_an_unresponsive_inspector_before_recovery():
    functions = []
    for name in ("cleanup_fault_run", "wait_for_inspector_exit"):
        start = RUNNER.index(f"{name}() {{")
        functions.append(RUNNER[start:RUNNER.index("\n}", start) + 2])
    start = RUNNER.index('start_fault sigterm stall datanodes')
    script = "\n".join(functions) + r'''
set -eu
local_root=$1
artifact=$1/artifact
inspect_binary=$1/inspect
hdfs_storage=unused
fault_phase=
start_fault() { fault_phase=$1; fault_started=0; }
require_fault_hit() { test -s "$local_root/pid"; }
fault_hits() { echo hits=1; }
monotonic_ms() { echo 100; }
timeout() {
  [[ $1 == --kill-after=1s && $2 == 12s ]]
  shift 2
  command timeout 0.2s "$@"
}
fault() { ! kill -0 "$(<"$local_root/pid")" 2>/dev/null && touch "$local_root/reaped"; }
run_id=nightly-test
cleanup_hdfs_run_root() { [[ $1 == "$run_id" ]]; }
trap 'cleanup_fault_run $?' EXIT
''' + RUNNER[start:RUNNER.index('finish_fault', start)]
    with tempfile.TemporaryDirectory() as root:
        probe = Path(root) / "inspect"
        probe.write_text('''#!/bin/bash
trap '' TERM
echo "$$" >"$(dirname "$0")/pid"
exec sleep 3
''')
        probe.chmod(0o700)
        result = subprocess.run(["bash", "-c", script, "_", root], timeout=5,
                                capture_output=True, text=True)
        assert result.returncode == 124, result
        assert (Path(root) / "reaped").exists()
        assert "run_status=124 cleanup_status=0" in (Path(root) / "artifact").read_text()


def test_fault_evidence_requires_target_hits_and_independent_readback():
    functions = RUNNER[RUNNER.index("monotonic_ms() {"):RUNNER.index("cleanup_fault_run() {")]
    script = functions + r'''
artifact="$1/artifact"
expected=digest
fault() {
  case "$1" in
    down) [[ "$2" == datanodes ]] ;;
    state) if [[ -e "$root/started" ]]; then echo "$STATE"; else echo '{"rejected":{}}'; fi ;;
    clear) touch "$root/clear" ;;
  esac
}
wait_for_hdfs_write() { test -e "$root/clear"; touch "$root/write"; }
wait_for_inspect() { test -e "$root/write" && echo "$digest"; }
start_fault disconnect down datanodes
touch "$root/started"
finish_fault check-write
'''
    for state, digest, success in (
        ('{"dn1":2,"dn3":1,"nn2":9}', "digest", True),
        ('{"nn1":1}', "digest", False),
        ('{"dn1":0}', "digest", False),
        ('{"dn1":-1}', "digest", False),
        ('{"dn1":1}', "wrong", False),
    ):
        with tempfile.TemporaryDirectory() as root:
            result = subprocess.run(
                ["bash", "-euo", "pipefail", "-c", script, "_", root],
                env={**os.environ, "root": root, "digest": digest, "STATE": '{"rejected":' + state + '}'},
                capture_output=True, text=True, timeout=5,
            )
            log = (Path(root) / "artifact").read_text()
            assert (result.returncode == 0) == success, (result, log)
            assert ("readback=verified" in log) == success
            if success:
                assert "phase=disconnect injection=down target=datanodes" in log
                assert "hits=3 dn1=2 dn2=0 dn3=1" in log
                for metric in ("exit_elapsed_ms", "recovery_elapsed_ms"):
                    assert int(log.split(metric + "=")[1].split()[0]) >= 0
            elif digest != "digest":
                assert "readback=failed" in log
            else:
                assert "outcome=unconfirmed" in log
                assert not (Path(root) / "clear").exists()


def test_only_replica_drop_can_count_a_connection_open_before_injection():
    functions = RUNNER[RUNNER.index("monotonic_ms() {"):RUNNER.index("cleanup_fault_run() {")]
    script = functions + r'''
artifact=/dev/null
fault() {
  if [[ $1 == state ]]; then
    printf '{"rejected":{"dn1":%d,"nn1":5}}\n' "$count"
  fi
}
count=1
start_fault "$1" stall datanodes
if require_fault_hit 2>/dev/null; then exit 42; fi
count=2
require_fault_hit
fault_hits
start_fault replica-read down dn1
require_fault_hit
fault_hits
'''
    for phase in ("token-cancel", "sigterm", "silent-timeout", "datanodes-disconnect"):
        result = subprocess.run(["bash", "-euo", "pipefail", "-c", script, "_", phase],
                                capture_output=True, text=True, timeout=5)
        assert result.returncode == 0, (phase, result)
        assert result.stdout.splitlines() == ["hits=1 dn1=1 dn2=0 dn3=0", "hits=2 dn1=2"]


def test_mutation_checkpoint_does_not_claim_a_network_hit():
    start = RUNNER.index("kill_mutation_at_checkpoint() {")
    function = RUNNER[start:RUNNER.index("\n}", start) + 2]
    script = function + r'''
local_root=$1
artifact=$1/artifact
mutation_binary=$1/mutation
hdfs_storage=unused
wait_for_hdfs_write() { :; }
fault() { exit 99; }
kill_mutation_at_checkpoint create fixture
'''
    with tempfile.TemporaryDirectory() as root:
        probe = Path(root) / "mutation"
        probe.write_text('#!/bin/bash\ntouch "$8"\nexec sleep 3\n')
        probe.chmod(0o700)
        result = subprocess.run(["bash", "-eu", "-c", script, "_", root],
                                capture_output=True, text=True, timeout=5)
        assert result.returncode == 0, result.stderr
        log = (Path(root) / "artifact").read_text()
        assert "injection=process-only signal=SIGKILL exit_status=137" in log
        assert not (Path(root) / "create.go").exists()


if __name__ == "__main__":
    tests = [value for name, value in globals().copy().items() if name.startswith("test_")]
    for test in tests:
        test()
    print(f"{len(tests)} HDFS fault harness tests passed")
