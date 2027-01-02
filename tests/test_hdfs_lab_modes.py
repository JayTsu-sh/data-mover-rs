"""Exercise the real launcher and controller with local stand-ins for all I/O."""
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import yaml

from hdfs_memory_capacity import GATEWAYS
from validate_current_evidence_baseline import validate_record

ROOT = Path(__file__).resolve().parents[1]
LAUNCH = ROOT / "tests/lab/with-hdfs-lab.sh"
HA = "tests/lab/run-hdfs-ha-e2e.sh"


class LabModes(unittest.TestCase):
    def script(self, name, body):
        path = self.home / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("#!/bin/bash\nset -eu\n" + body)
        path.chmod(0o700)

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.run_id = "nightly-123-1"
        self.receipt = self.home / ".local/state/data-mover-hdfs-ha" / self.run_id
        self.env = dict(HOME=tmp.name, PATH=tmp.name + ":" + os.defpath,
                        RUN_ID=self.run_id, LAB_HDFS_MODE="dedicated",
                        LAB_HDFS_CONFIG_DIR=tmp.name, LAB_HDFS_ALLOW_FAILOVER="true",
                        LAB_HDFS_KEYTAB=str(self.home / "keytab"))
        self.env["PYTHONPATH"] = tmp.name
        (self.home / "sitecustomize.py").write_text("""
import os, socket
def resolve(host, *args, **kwargs):
    ips = {"hdfs-namenode.hdfs.local": os.getenv("NN1", "10.131.9.30"),
           "hdfs-namenode2.hdfs.local": os.getenv("NN2", "10.131.9.33")}
    if not ips.get(host):
        raise socket.gaierror("unavailable")
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ips[host], 0))]
socket.getaddrinfo = resolve
""")
        (self.home / "keytab").touch()
        (self.home / "core-site.xml").write_text("<configuration/>")
        props = {"dfs.nameservices": "hdfs-ha",
                 "dfs.ha.namenodes.hdfs-ha": "nn1,nn2",
                 "dfs.namenode.rpc-address.hdfs-ha.nn1": "10.131.9.30:9000",
                 "dfs.namenode.rpc-address.hdfs-ha.nn2": "10.131.9.33:9000"}
        (self.home / "hdfs-site.xml").write_text("<configuration>" + "".join(
            f"<property><name>{k}</name><value>{v}</value></property>"
            for k, v in props.items()) + "</configuration>")
        self.active = self.home / "active"
        self.active.write_text("nn1")
        self.script("cargo", """if [[ $1 == test ]]; then
          echo "$LAB_HDFS_RUN_ROOT" >> "$HOME/deleted"
          exit "${CLEANUP_STATUS:-0}"
        elif [[ $1 == metadata ]]; then
          echo '{"target_directory":"'"$HOME"'"}'
        elif [[ $1 == build ]]; then
          [[ " $* " == *" --locked "* && " $* " == *" --example hdfs_ha_probe "* ]]
          [[ -z ${NO_ARTIFACT:-} ]] || exit 0
          target='{"kind":["example"],"name":"hdfs_ha_probe"}'
          printf '{"reason":"compiler-artifact","target":%s,"executable":"%s"}\\n' \
            "$target" "$HOME/host target/debug/examples/hdfs_ha_probe"
        fi""")
        self.script("debug/examples/hdfs_ha_probe", 'touch "$HOME/stale"; exit 42')
        self.script("host target/debug/examples/hdfs_ha_probe", """
        case "$6" in
          seed) ;;
          inspect) if [[ -f $HOME/stopped && -n ${BAD_DIGEST:-} ]]; then echo bad; else echo ok; fi ;;
          metadata-loop)
            touch "$8"
            while [[ ! -e ${10} ]]; do
              [[ ! -e "$HOME/end-observer" ]] || exit 9
              sleep 0.02
            done ;;
          *) exit 2 ;;
        esac""")
        self.script("ssh", """
        case "${!#}" in
          "qm config '301'") echo 'name: hdfs-namenode'; echo 'ipconfig0: ip=10.131.9.30/24' ;;
          "qm config '304'") echo 'name: hdfs-namenode2'; echo 'ipconfig0: ip=10.131.9.33/24' ;;
          *hostname*) ;;
          *-getServiceState*)
            if [[ -n ${SPLIT:-} || ${!#} == *"$(cat "$HOME/active")" ]]; then echo active; else echo standby; fi ;;
          *'stop hadoop-namenode.service')
            touch "$HOME/stopped"
            if [[ "$*" == *'@10.131.9.30 '* ]]; then echo nn2; else echo nn1; fi > "$HOME/active"
            [[ -z ${INTERRUPT:-} ]] || exit 143 ;;
          *'start hadoop-namenode.service') [[ -z ${FAIL_START:-} ]] ;;
          *'start hadoop-zkfc.service') ;;
          *-failover*) echo "${!#}" | awk '{print $NF}' > "$HOME/active" ;;
          *) exit 2 ;;
        esac""")

    def launch(self, *args, success=True, cwd=ROOT, **env):
        result = subprocess.run([LAUNCH, *args], cwd=cwd, env={**self.env, **env},
                                text=True, capture_output=True, timeout=12)
        self.assertEqual(result.returncode == 0, success, result)
        return result.stdout.strip()

    def test_shared_delegates_only_client_faults(self):
        self.script(".lab/terrasync-hdfs/tests/lab/with-hdfs-tunnel.sh",
                    'echo "$* ${LAB_HDFS_HA_LOCATION:-unset} ${LAB_HDFS_MEMORY_JMX_CA_FILE:-unset}"')
        self.env.pop("LAB_HDFS_MODE")
        self.assertEqual(self.launch("--client-faults", "probe", cwd=self.home,
                                     LAB_HDFS_HA_LOCATION="old", LAB_HDFS_MEMORY_JMX_CA_FILE="old.pem"),
                         "--client-faults probe unset unset")

    def test_cleanup_binds_positional_run_to_launcher_before_any_deletion(self):
        cleanup = "tests/lab/cleanup-run.sh"
        deleted = self.home / "deleted"
        other = "nightly-456-1"
        self.launch(cleanup, other, "--hdfs-only", success=False)
        self.assertFalse(deleted.exists())
        self.launch(cleanup, self.run_id, "--hdfs-only")
        self.assertTrue(deleted.read_text().strip().endswith(f"/{self.run_id}/hdfs"))
        deleted.unlink()

        # Fresh shared cleanup and recovery can also run outside the launcher.
        for mode in ("shared", "dedicated"):
            env = dict(self.env, LAB_HDFS_MODE=mode, LAB_HDFS_LOCATION="hdfs://ci@10.131.9.30:9000/")
            for run in (other, "release-456-1"):
                with self.subTest(mode=mode, run=run):
                    result = subprocess.run([cleanup, run, "--hdfs-only"], env=env, cwd=ROOT,
                                            text=True, capture_output=True, timeout=5)
                    self.assertEqual(result.returncode, 2, result)
                    self.assertIn("RUN_ID", result.stderr)
                    self.assertFalse(deleted.exists())
            del env["RUN_ID"]
            subprocess.run([cleanup, other, "--hdfs-only"], env=env, cwd=ROOT, check=True, timeout=5)
            self.assertTrue(deleted.read_text().strip().endswith(f"/{other}/hdfs"))
            deleted.unlink()

    def test_workflow_cleanup_uses_shared_tunnel_and_preserves_failures(self):
        self.script(".lab/terrasync-hdfs/tests/lab/with-hdfs-tunnel.sh",
                    'export TUNNELED=yes; exec "$@"')
        self.script("tests/lab/cleanup-run.sh", """
            echo "$1 $2 ${TUNNELED:-no}"
            if [[ $2 == --hdfs-only ]]; then exit "$HDFS_STATUS"; fi
            exit "$OTHER_STATUS"
        """)
        (self.home / "tests/lab/with-hdfs-lab.sh").symlink_to(LAUNCH)
        (self.home / "tests/lab/cleanup-timeout.py").symlink_to(ROOT / "tests/lab/cleanup-timeout.py")
        for workflow, job_name, run in (
            ("nightly", "storage-contracts", self.run_id),
            ("release-validation", "release", "release-123-1"),
        ):
            path = ROOT / f".github/workflows/{workflow}.yml"
            job = yaml.safe_load(path.read_text())["jobs"][job_name]
            cleanup = next(step for step in job["steps"] if step.get("name") == "Cleanup")
            command = cleanup["run"].replace("/tmp/terrasync-lab-tests.lock", '"$HOME/lab.lock"')
            env = {**self.env, "HDFS_LAB": job["env"]["HDFS_LAB"], "RUN_ID": run}
            env.pop("LAB_HDFS_MODE")
            for hdfs, other in ((0, 0), (42, 0), (0, 43), (42, 43)):
                with self.subTest(workflow=workflow, hdfs=hdfs, other=other):
                    result = subprocess.run(
                        ["bash", "-eo", "pipefail", "-c", command], cwd=self.home,
                        env={**env, "HDFS_STATUS": str(hdfs), "OTHER_STATUS": str(other)},
                        capture_output=True, text=True, timeout=5,
                    )
                    self.assertEqual(result.returncode, other or hdfs, result)
                    self.assertEqual(result.stdout.splitlines(), [
                        f"{run} --hdfs-only yes", f"{run} --non-hdfs no",
                    ])

    def test_workflow_hdfs_deadline_releases_lock_and_preserves_failure(self):
        # Inject the monitor's real alarm only after the target is ready.
        self.script("tests/lab/cleanup-timeout.py",
                    f'export MONITOR_PID=$$; exec "{ROOT}/tests/lab/cleanup-timeout.py" "$@"')
        self.script(".lab/terrasync-hdfs/tests/lab/with-hdfs-tunnel.sh", """
            if [[ $STALL == tunnel ]]; then
                kill -ALRM "$MONITOR_PID"
                exec sleep 2
            fi
            exec "$@"
        """)
        self.script("worker", """
            trap '' TERM
            kill -ALRM "$MONITOR_PID"
            sleep 2
            echo late
        """)
        self.script("cargo", """
            if [[ $STALL == stubborn ]]; then trap '' TERM; fi
            echo cargo
            if [[ $STALL == worker ]]; then worker; exit 0; fi
            kill -ALRM "$MONITOR_PID"
            sleep 2
            echo late
        """)
        self.script("tests/lab/cleanup-run.sh", f"""
            if [[ $2 == --non-hdfs ]]; then echo other; exit 0; fi
            exec "{ROOT}/tests/lab/cleanup-run.sh" "$@"
        """)
        (self.home / "tests/lab/with-hdfs-lab.sh").symlink_to(LAUNCH)
        for workflow, job_name, run in (
            ("nightly", "storage-contracts", self.run_id),
            ("release-validation", "release", "release-123-1"),
            ("hdfs-ha-maintenance", "observe", "release-ha-123-1"),
        ):
            job = yaml.safe_load((ROOT / f".github/workflows/{workflow}.yml").read_text())["jobs"][job_name]
            step = next(s for s in job["steps"] if s.get("name") == "Cleanup" or s.get("id") == "reconcile")
            command = step["run"].replace("/tmp/terrasync-lab-tests.lock", '"$HOME/lab.lock"')
            self.assertIn("--grace 240 300", command)
            command = command.replace("--grace 240", "--grace 0.2")
            for stall in ("tunnel", "cargo", "stubborn", "worker"):
                with self.subTest(workflow=workflow, stall=stall):
                    env = dict(self.env, HDFS_LAB=job["env"].get("HDFS_LAB", ""), RUN_ID=run,
                               LAB_HDFS_MODE="shared", STALL=stall)
                    result = subprocess.run(["bash", "-eo", "pipefail", "-c", command], cwd=self.home,
                                            env=env, capture_output=True, text=True, timeout=10)
                    self.assertEqual(result.returncode, 137 if stall == "stubborn" else 124, result)
                    expected = [] if stall == "tunnel" else ["cargo"]
                    if job_name != "observe":
                        expected.append("other")
                    self.assertEqual(result.stdout.splitlines(), expected)
                    subprocess.run(["flock", "-n", self.home / "lab.lock", "true"], check=True)

    def test_cleanup_deadline_and_external_cancellation(self):
        timer = ROOT / "tests/lab/cleanup-timeout.py"
        for duration, command, expected in (
            ("0.2", ["sleep", "5"], 124),
            ("10", ["bash", "-c", 'kill -TERM "$PPID"; sleep 5'], 143),
            ("10", ["bash", "-c", "exit 42"], 42),
            ("10", ["bash", "-c", "kill -TERM $$"], 143),
            ("10", ["missing-cleanup-executable"], 127),
            ("0", ["touch", "started"], 2),
        ):
            with self.subTest(command=command):
                result = subprocess.run([timer, "--grace", "1", duration, *command],
                                        cwd=self.home, env=self.env, capture_output=True, text=True, timeout=4)
                self.assertEqual(result.returncode, expected, result)
                self.assertFalse((self.home / "started").exists())

    def test_release_preserves_admin_override(self):
        self.assertEqual(self.launch("printenv", "LAB_HDFS_HA_LOCATION", RUN_ID="release-42",
                                     LAB_HDFS_ADMIN_USER="ci@HDFS.LOCAL"),
                         "hdfs://ci%40HDFS.LOCAL@hdfs-ha/tmp/data-mover-release/release-42/hdfs/ha")

    def test_invalid_recovery_arguments_never_start_observation_or_cleanup(self):
        self.script("cargo", 'touch "$HOME/cargo-called"; exit 99')
        for args in (("--restore_only",), ("--help",), ("",), ("--restore-only", "extra")):
            with self.subTest(args=args):
                self.launch(HA, self.run_id, *args, success=False)
                self.assertFalse((self.home / "cargo-called").exists())
                self.assertFalse(self.receipt.parent.exists())
        env = dict(self.env, LAB_HDFS_MODE="shared", LAB_HDFS_LOCATION="hdfs://ci@hdfscluster/",
                   LAB_HDFS_BASE_PATH="/tmp/terrasync-nightly/terrasync-lab-ci")
        site = self.home / "hdfs-site.xml"
        site.write_text(site.read_text().replace("hdfs-ha", "hdfscluster"))
        result = subprocess.run([HA, self.run_id, "--restore-only"], cwd=ROOT, env=env,
                                capture_output=True, text=True, timeout=5)
        self.assertEqual(result.returncode, 2, result)
        self.assertFalse((self.home / "cargo-called").exists())

    def test_reject_mixed_or_unapproved_targets(self):
        for key, value in dict(LAB_HDFS_MODE="other", LAB_HDFS_BASE_PATH="/shared",
                               LAB_HDFS_ALLOW_FAILOVER="false", LAB_HDFS_HA_NAMENODE2_VMID="301",
                               LAB_HDFS_LOCATION="hdfs://hdfscluster/",
                               LAB_HDFS_MEMORY_LOCATION="hdfs://hdfs-ha/tmp").items():
            with self.subTest(key=key):
                self.launch("true", success=False, **{key: value})
        self.launch(HA, self.run_id, success=False, SPLIT="1")
        self.assertFalse((self.home / "stopped").exists())

    def test_reject_foreign_rpc_target_before_service_action(self):
        site = self.home / "hdfs-site.xml"
        site.write_text(site.read_text().replace("10.131.9.33", "192.0.2.1"))
        self.launch(HA, self.run_id, success=False)
        self.assertFalse((self.home / "stopped").exists())

    def test_dedicated_rpc_ports_bind_both_peers_but_not_vm_restoration(self):
        site = self.home / "hdfs-site.xml"
        valid = site.read_text()
        for host, port in (("10.131.9.30", 8020), ("10.131.9.33", 22)):
            with self.subTest(host=host):
                site.write_text(valid.replace(f"{host}:9000", f"{host}:{port}"))
                self.launch(HA, self.run_id, success=False)
                self.launch("tests/lab/cleanup-run.sh", self.run_id, "--hdfs-only", success=False,
                            LAB_HDFS_LOCATION="hdfs://ci@hdfs-ha/")
                self.assertFalse((self.home / "stopped").exists())
                self.assertFalse((self.home / "deleted").exists())
        self.receipt.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        self.receipt.write_text("nn1\n")
        self.active.write_text("nn2")
        self.launch(HA, self.run_id, "--restore-only")
        self.assertFalse(self.receipt.exists())
        self.assertEqual(self.active.read_text().strip(), "nn1")

    def test_port_drift_after_stop_allows_recovery_but_not_storage_cleanup(self):
        (self.home / "ssh").rename(self.home / "normal-ssh")
        self.script("ssh", """
        if [[ ${!#} == *'stop hadoop-namenode.service' ]]; then
          sed -i "s/10.131.9.33:9000/10.131.9.33:0/" "$HOME/hdfs-site.xml"
        fi
        exec "$HOME/normal-ssh" "$@"
        """)
        output = self.home / "report"
        self.launch(HA, self.run_id, success=False, HDFS_HA_OUTPUT=str(output))
        fields = dict(line.split("=", 1) for line in output.read_text().splitlines())
        self.assertEqual(fields["restoration"], "success")
        self.assertEqual(fields["cleanup"], "failure")
        self.assertFalse((self.home / "deleted").exists())
        self.assertFalse(self.receipt.exists())
        self.assertEqual(self.active.read_text().strip(), "nn1")

    def test_restore_only_requires_pinned_hosts_even_when_ports_are_unusable(self):
        site = self.home / "hdfs-site.xml"
        valid = site.read_text()
        self.receipt.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        self.receipt.write_text("nn2\n")
        for address in ("192.0.2.30:0", "10.131.9.30:22@other", "10.131.9.30:22:90", ""):
            with self.subTest(invalid=address):
                site.write_text(valid.replace("10.131.9.30:9000", address))
                self.launch(HA, self.run_id, "--restore-only", success=False)
                self.assertEqual(self.receipt.read_text().strip(), "nn2")
                self.assertEqual(self.active.read_text().strip(), "nn1")
        for suffix in (":0", ":90000", ":", "", ":invalid", ": 9000", ":9 000"):
            with self.subTest(port=suffix):
                site.write_text(valid.replace("10.131.9.30:9000", "10.131.9.30" + suffix))
                self.receipt.write_text("nn2\n")
                self.active.write_text("nn1")
                self.launch(HA, self.run_id, "--restore-only")
                self.assertFalse(self.receipt.exists())
                self.assertEqual(self.active.read_text().strip(), "nn2")
                self.launch(HA, self.run_id, success=False)
                self.assertFalse((self.home / "stopped").exists())
                self.assertFalse((self.home / "deleted").exists())

    def test_dedicated_readiness_requires_one_usable_member_but_stop_requires_both(self):
        self.script("getent", """
        case "$2" in
          hdfs-datanode1.hdfs.local) echo 10.10.1.31 ;;
          hdfs-datanode2.hdfs.local) echo 10.10.1.32 ;;
          *) exit 2 ;;
        esac""")
        self.script("ssh", 'if [[ ${!#} == *nfs-status* ]]; then echo "+3 +4.1"; fi')
        self.script("curl", "echo 200")
        output = self.home / "outputs"
        for host, first, second, valid in (
            ("hdfs-ha", "10.131.9.30", "", True),
            ("hdfs-ha", "", "10.131.9.33", True),
            ("hdfs-ha", "", "", False),
            ("hdfs-ha", "10.131.9.30", "192.0.2.33", False),
            ("10.131.9.30:9000", "10.131.9.30", "", True),
            ("10.131.9.30:9000", "", "10.131.9.33", False),
        ):
            with self.subTest(host=host, first=first, second=second):
                output.write_text("")
                self.launch("tests/lab/health-check.sh", GITHUB_OUTPUT=str(output), success=valid,
                            LAB_HDFS_LOCATION=f"hdfs://ci@{host}/", NN1=first, NN2=second)
                self.assertEqual(output.read_text().strip(), "hdfs=success" if valid else "")
        self.launch(HA, self.run_id, NN2="", success=False)
        self.assertFalse(self.receipt.parent.exists())
        # nn1 has no RPC address and nn2 has no canonical name. Neither is usable.
        site = self.home / "hdfs-site.xml"
        site.write_text(site.read_text().replace("10.131.9.30", "hdfs-namenode"))
        self.launch("tests/lab/health-check.sh", LAB_HDFS_LOCATION="hdfs://ci@hdfs-ha/",
                    NN2="", success=False)

    def test_storage_and_health_require_the_same_usable_ha_member(self):
        site = self.home / "hdfs-site.xml"
        original = site.read_text()
        env = dict(self.env, LAB_HDFS_LOCATION="hdfs://ci@hdfs-ha/")
        for ip, short, missing in (("10.131.9.30", "hdfs-namenode", "NN2"),
                                   ("10.131.9.33", "hdfs-namenode2", "NN1")):
            # Only the other member has a usable RPC address. Its canonical
            # name must work too, including on a fresh cleanup invocation.
            site.write_text(original.replace(ip, short))
            for command in (["python3", "tests/hdfs_dedicated_gate.py", "--health"],
                            ["tests/lab/run-hdfs-smoke.sh", self.run_id],
                            ["tests/lab/cleanup-run.sh", self.run_id, "--hdfs-only"]):
                with self.subTest(short=short, command=command):
                    (self.home / "deleted").unlink(missing_ok=True)
                    result = subprocess.run(command, cwd=ROOT, env=dict(env, **{missing: ""}),
                                            text=True, capture_output=True, timeout=6)
                    self.assertNotEqual(result.returncode, 0, result)
                    self.assertIn("insufficient verified NameNodes", result.stderr)
                    self.assertFalse((self.home / "deleted").exists())
            self.launch("tests/lab/cleanup-run.sh", self.run_id, "--hdfs-only",
                        LAB_HDFS_LOCATION=env["LAB_HDFS_LOCATION"])
            self.assertTrue((self.home / "deleted").exists())

    def test_dedicated_gate_checks_each_rpc_alias_before_cleanup(self):
        # Override the resolver in the Python preflight without consulting lab DNS.
        (self.home / "sitecustomize.py").write_text("""
import os, socket
def resolve(host, *args, **kwargs):
    ips = os.environ[host].split(",")
    if ips == ["unavailable"]:
        raise socket.gaierror("unavailable")
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, 0)) for ip in ips]
socket.getaddrinfo = resolve
""")
        site = self.home / "hdfs-site.xml"
        site.write_text(site.read_text().replace("10.131.9.30", "hdfs-namenode")
                        .replace("10.131.9.33", "hdfs-namenode2.hdfs.local"))
        env = dict(PYTHONPATH=str(self.home), LAB_HDFS_LOCATION="hdfs://ci@hdfs-ha/")
        for first, second, valid in (
            ("192.0.2.30", "10.131.9.33", False),
            ("10.131.9.30", "10.131.9.33,192.0.2.33", False),
            ("unavailable", "unavailable", False),
            ("unavailable", "10.131.9.33", True),
            ("10.131.9.30", "10.131.9.33", True),
        ):
            with self.subTest(first=first, second=second):
                (self.home / "deleted").unlink(missing_ok=True)
                env.update({"hdfs-namenode": first, "hdfs-namenode.hdfs.local": "10.131.9.30",
                            "hdfs-namenode2.hdfs.local": second})
                self.launch("tests/lab/cleanup-run.sh", self.run_id, "--hdfs-only", success=valid, **env)
                self.assertEqual((self.home / "deleted").exists(), valid)

    def test_eager_ip_resolution_requires_all_rpc_hosts_before_storage(self):
        site = self.home / "hdfs-site.xml"
        xml = site.read_text()
        eager = ("<configuration><property><name>dfs.client.failover.resolve-needed.hdfs-ha</name>"
                 "<value>true</value></property><property>"
                 "<name>dfs.client.failover.resolver.useFQDN.hdfs-ha</name>"
                 "<value>false</value></property></configuration>")
        (self.home / "yarn-site.xml").write_text(eager)
        env = dict(self.env, LAB_HDFS_LOCATION="hdfs://ci@hdfs-ha/")
        for ip, short in (("10.131.9.30", "hdfs-namenode"), ("10.131.9.33", "hdfs-namenode2")):
            site.write_text(xml.replace(ip, short))
            for command in (["tests/lab/health-check.sh"], ["tests/lab/run-hdfs-smoke.sh", self.run_id],
                            ["tests/lab/cleanup-run.sh", self.run_id, "--hdfs-only"]):
                with self.subTest(short=short, command=command):
                    result = subprocess.run(command, cwd=ROOT, env=env, capture_output=True, text=True, timeout=5)
                    self.assertNotEqual(result.returncode, 0, result)
                    self.assertIn("resolve", result.stderr)
                    self.assertFalse((self.home / "deleted").exists())
        # Explicitly disable eager resolution in hdfs-site. A usable peer suffices again.
        override = ("<property><name>dfs.client.failover.resolve-needed.hdfs-ha</name>"
                    "<value>false</value></property>")
        site.write_text(site.read_text().replace("</configuration>", override + "</configuration>"))
        self.launch("tests/lab/cleanup-run.sh", self.run_id, "--hdfs-only",
                    LAB_HDFS_LOCATION=env["LAB_HDFS_LOCATION"])
        self.assertTrue((self.home / "deleted").exists())

    def test_reverse_dns_rewrite_blocks_storage_and_switch_but_not_vm_recovery(self):
        prop = ("<property><name>dfs.client.failover.resolve-needed.hdfs-ha</name>"
                "<value>TrUe</value></property>")
        env = dict(self.env, LAB_HDFS_LOCATION="hdfs://ci@hdfs-ha/")
        for name in ("core", "hdfs", "yarn", "mapred"):
            path = self.home / f"{name}-site.xml"
            original = path.read_text() if path.exists() else "<configuration></configuration>"
            (self.home / "deleted").unlink(missing_ok=True)
            xml = original.replace("<configuration/>", "<configuration></configuration>")
            path.write_text(xml.replace("</configuration>", prop + "</configuration>"))
            with self.subTest(name=name):
                result = subprocess.run(["tests/lab/cleanup-run.sh", self.run_id, "--hdfs-only"],
                                        cwd=ROOT, env=env, capture_output=True, text=True, timeout=5)
                self.assertNotEqual(result.returncode, 0, result)
                self.assertIn("resolve-needed", result.stderr)
                self.assertFalse((self.home / "deleted").exists())
            path.write_text(original)
        (self.home / "yarn-site.xml").write_text(f"<configuration>{prop}</configuration>")
        (self.home / "core-site.xml").write_text(
            "<configuration><property><name>dfs.replication</name><value>3</value></property></configuration>")
        for script in (HA, "tests/lab/run-hdfs-memory-e2e.sh"):
            self.launch(script, self.run_id, success=False)
            self.assertFalse((self.home / "stopped").exists())
            self.assertFalse((self.home / "deleted").exists())
        # Client-only conflicts still block storage but must not strand a stopped VM.
        (self.home / "core-site.xml").write_text(
            f'<configuration>{prop}{prop.replace("TrUe", "false")}</configuration>')
        self.launch("tests/lab/cleanup-run.sh", self.run_id, "--hdfs-only", success=False)
        self.assertFalse((self.home / "deleted").exists())
        self.receipt.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        self.receipt.write_text("nn1\n")
        self.active.write_text("nn2")
        self.launch(HA, self.run_id, "--restore-only", NN1="", NN2="")
        self.assertFalse(self.receipt.exists())
        self.assertEqual(self.active.read_text().strip(), "nn1")

    def test_dns_drift_after_stop_allows_vm_recovery_but_not_storage_cleanup(self):
        site = self.home / "hdfs-site.xml"
        site.write_text(site.read_text().replace("10.131.9.30", "hdfs-namenode"))
        (self.home / "sitecustomize.py").write_text("""
import os, socket
def resolve(host, *args, **kwargs):
    if host == "hdfs-namenode2.hdfs.local":
        ip = "10.131.9.33"
    else:
        ip = "192.0.2.30" if os.path.exists(os.environ["HOME"] + "/stopped") else "10.131.9.30"
    return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (ip, 0))]
socket.getaddrinfo = resolve
""")
        env = dict(PYTHONPATH=str(self.home))
        output = self.home / "output"
        self.launch(HA, self.run_id, success=False, HDFS_HA_OUTPUT=str(output), **env)
        fields = dict(line.split("=", 1) for line in output.read_text().splitlines())
        self.assertEqual(fields["restoration"], "success")
        self.assertEqual(fields["cleanup"], "failure")
        self.assertFalse((self.home / "deleted").exists())
        self.assertEqual(self.active.read_text().strip(), "nn1")
        self.receipt.write_text("nn1\n")
        self.active.write_text("nn2")
        self.launch(str(ROOT / HA), self.run_id, "--restore-only", **env)
        self.assertFalse(self.receipt.exists())
        self.assertEqual(self.active.read_text().strip(), "nn1")
        self.assertFalse((self.home / "deleted").exists())

    def test_ambiguous_ha_configuration_blocks_launch_before_cleanup(self):
        site = self.home / "hdfs-site.xml"
        valid = site.read_text()
        for invalid in (
            valid.replace("nn1,nn2", "nn1, nn2"),
            valid.replace("nn1,nn2", "nn1,nn1,nn2"),
            valid.replace("</configuration>",
                          "<property><name> dfs.namenode.rpc-address.hdfs-ha.nn1 </name>"
                          "<value>192.0.2.30:9000</value></property></configuration>"),
        ):
            with self.subTest(config=invalid):
                site.write_text(invalid)
                self.launch("tests/lab/cleanup-run.sh", self.run_id, "--hdfs-only", success=False)
                self.assertFalse((self.home / "deleted").exists())

    def test_namespaced_override_cannot_redirect_cleanup(self):
        site = self.home / "hdfs-site.xml"
        (self.home / "core-site.xml").write_text(site.read_text())
        for element in ("configuration", "property", "name", "value"):
            with self.subTest(element=element):
                override = ("<configuration><property><name>dfs.namenode.rpc-address.hdfs-ha.nn1</name>"
                            "<value>192.0.2.30:9000</value></property></configuration>")
                site.write_text(override.replace(f"<{element}>", f'<{element} xmlns="urn:config">'))
                self.launch("tests/lab/cleanup-run.sh", self.run_id, "--hdfs-only", success=False,
                            LAB_HDFS_LOCATION="hdfs://ci@hdfs-ha/")
                self.assertFalse((self.home / "deleted").exists())

    def test_logical_cleanup_cannot_use_a_second_cluster(self):
        ordinary = self.home / "ordinary"
        ordinary.mkdir()
        (ordinary / "core-site.xml").touch()
        site = (self.home / "hdfs-site.xml").read_text()
        (ordinary / "hdfs-site.xml").write_text(site.replace("10.131.9.", "192.0.2."))
        self.script("cargo", 'echo "$LAB_HDFS_CONFIG_DIR" > "$HOME/cleanup"')
        options = dict(LAB_HDFS_LOCATION="hdfs://ci@hdfs-ha/",
                       LAB_HDFS_HA_CONFIG_DIR=str(self.home))
        self.launch("tests/lab/cleanup-run.sh", self.run_id, "--hdfs-only", **options,
                    LAB_HDFS_CONFIG_DIR=str(ordinary), success=False)
        self.assertFalse((self.home / "cleanup").exists())
        self.launch("tests/lab/cleanup-run.sh", self.run_id, "--hdfs-only", **options)
        self.assertEqual((self.home / "cleanup").read_text().strip(), str(self.home))

    def test_memory_root_must_match_the_actual_run_before_capacity_or_cleanup(self):
        self.script("python3", """
        if [[ $1 == tests/hdfs_memory_capacity.py ]]; then
            echo "$LAB_HDFS_RUN_ROOT $LAB_HDFS_CONFIG_DIR" > "$HOME/capacity"
            exit 47
        fi
        exec /usr/bin/python3 "$@"
        """)
        self.script("cargo", 'touch "$HOME/cleanup"; exit 99')
        runner = "tests/lab/run-hdfs-memory-e2e.sh"
        self.launch(runner, "nightly-new", success=False)
        self.assertFalse((self.home / "capacity").exists())
        self.assertFalse((self.home / "cleanup").exists())
        self.launch(runner, self.run_id, success=False, LAB_HDFS_MEMORY_CONFIG_DIR="/other")
        root = f"hdfs://hdfs%2Fterrasync-runner%40HDFS.LOCAL@hdfs-ha/tmp/data-mover-nightly/{self.run_id}/hdfs"
        self.assertEqual((self.home / "capacity").read_text().strip(), f"{root} {self.home}")
        self.assertFalse((self.home / "cleanup").exists())

    def test_missing_cargo_artifact_never_falls_back_to_cached_probe(self):
        self.launch(HA, self.run_id, success=False, NO_ARTIFACT="1")
        self.assertFalse((self.home / "stale").exists())
        self.assertFalse((self.home / "stopped").exists())

    def test_both_initial_roles(self):
        for original in ("nn1", "nn2"):
            self.active.write_text(original)
            evidence = self.home / "output"
            evidence.write_text("")
            output = self.launch(HA, self.run_id, HDFS_HA_OUTPUT=str(evidence))
            self.assertIn(f"switch {original} to", output)
            fields = dict(line.split("=", 1) for line in evidence.read_text().splitlines())
            self.assertEqual(fields["active_before"], original)
            self.assertEqual({fields["active_after"], original}, {"nn1", "nn2"})
            for key in ("observation", "restoration", "cleanup"):
                self.assertEqual(fields[key], "success")
            for host in ("10.131.9.30", "10.131.9.33"):
                self.assertIn(host, fields["fingerprint"])
            deleted = (self.home / "deleted").read_text().splitlines()
            self.assertTrue(deleted[-1].endswith(f"@hdfs-ha/tmp/data-mover-nightly/{self.run_id}/hdfs"))
            self.assertEqual(self.active.read_text().strip(), original)
            self.assertFalse(self.receipt.exists())

    def test_dedicated_observer_reserves_the_full_switch_and_readback_window(self):
        # Account for each slow pre-switch operation at its actual timeout limit.
        self.script("timeout", """
        case "$*" in
          *" --action metadata-loop "*) echo "observer $2" >> "$HOME/timing" ;;
          *" --action inspect"*) echo "inspect $2" >> "$HOME/timing" ;;
          *" ssh "*|*" tests/hdfs_dedicated_gate.py "*)
            echo "check $2" >> "$HOME/timing" ;;
        esac
        exec /usr/bin/timeout "$@"
        """)
        self.launch(HA, self.run_id)
        events = [(name, int(duration.rstrip("s"))) for name, duration in
                  (line.split() for line in (self.home / "timing").read_text().splitlines())]
        observer = next(i for i, (name, _) in enumerate(events) if name == "observer")
        readback = next(i for i, (name, _) in enumerate(events) if i > observer and name == "inspect")
        # Both VM identities checked before starting the observer.
        self.assertGreaterEqual(sum(name == "check" for name, _ in events[:observer]), 4)
        # Last query before readback is inside the switch window.
        preparation = sum(budget for _, budget in events[observer + 1:readback - 1])
        self.assertGreaterEqual(preparation, 240)
        self.assertGreaterEqual(events[observer][1], 10 + preparation + 360 + 60 + 30 + 60)

    def test_pre_stop_failures_leave_services_and_external_role_changes_alone(self):
        (self.home / "ssh").rename(self.home / "normal-ssh")
        self.script("ssh", """
        case "${!#}" in
          *'systemctl stop '*|*'systemctl start '*|*'-failover '*) echo "${!#}" >> "$HOME/actions" ;;
        esac
        exec "$HOME/normal-ssh" "$@"
        """)
        self.script("timeout", """
        if [[ "$*" == *" --action metadata-loop "* ]]; then
          echo $$ > "$HOME/observer-pid"
        elif [[ "$*" == *" tests/hdfs_dedicated_gate.py "*" --switch" ]]; then
          touch "$HOME/checked"
          case "$FAILURE" in
            port) sed -i 's/10.131.9.33:9000/10.131.9.33:22/' "$HOME/hdfs-site.xml" ;;
            rejected) echo nn2 > "$HOME/active"; exit 2 ;;
            changed) echo nn2 > "$HOME/active" ;;
            observer)
              touch "$HOME/end-observer"
              pid="$(cat "$HOME/observer-pid")"
              for _ in {1..100}; do
                kill -0 "$pid" 2>/dev/null || break
                sleep 0.02
              done ;;
          esac
        fi
        exec /usr/bin/timeout "$@"
        """)
        for failure in ("rejected", "changed", "observer", "port"):
            with self.subTest(failure=failure):
                self.active.write_text("nn1")
                for name in ("checked", "end-observer", "actions", "report"):
                    (self.home / name).unlink(missing_ok=True)
                self.launch(HA, self.run_id, success=False, FAILURE=failure,
                            HDFS_HA_OUTPUT=str(self.home / "report"))
                self.assertTrue((self.home / "checked").exists())
                self.assertFalse((self.home / "actions").exists())
                self.assertFalse(self.receipt.exists())
                self.assertEqual(self.active.read_text().strip(), "nn1" if failure in ("observer", "port") else "nn2")
                self.assertIn("restoration=skipped", (self.home / "report").read_text())

    def test_failed_ssh_with_active_output_does_not_confirm_switch(self):
        ssh = self.home / "ssh"
        ssh.rename(self.home / "normal-ssh")
        self.script("ssh", """
        if [[ ${!#} == *'start hadoop-namenode.service' ]]; then
          touch "$HOME/restarting"
        elif [[ ${!#} == *-getServiceState* && -e $HOME/stopped && ! -e $HOME/restarting ]]; then
          echo active
          exit 255
        fi
        exec "$HOME/normal-ssh" "$@"
        """)
        output = self.home / "output"
        script = (ROOT / HA).read_text().replace("switch_window=360", "switch_window=1")
        self.launch("bash", "-c", script, HA, self.run_id, success=False, HDFS_HA_OUTPUT=str(output))
        fields = dict(line.split("=", 1) for line in output.read_text().splitlines())
        self.assertEqual(fields["active_after"], "")
        self.assertEqual(fields["observation"], "failure")
        self.assertEqual(fields["restoration"], "success")

    def test_late_role_query_fails_observation_but_restores_services(self):
        # Simulate a result delivered after the deadline despite the timeout.
        self.script("timeout", """
        if [[ "$*" == *-getServiceState* && -f $HOME/stopped && ! -e $HOME/late ]]; then
          echo "$2" > "$HOME/late"
          sleep 2
          echo active
          exit 0
        fi
        exec /usr/bin/timeout "$@"
        """)
        output = self.home / "output"
        script = (ROOT / HA).read_text().replace("switch_window=360", "switch_window=1")
        self.launch("bash", "-c", script, HA, self.run_id, success=False, HDFS_HA_OUTPUT=str(output))
        self.assertEqual((self.home / "late").read_text().strip(), "1s")
        fields = dict(line.split("=", 1) for line in output.read_text().splitlines())
        self.assertEqual(fields["active_after"], "")
        self.assertEqual(fields["observation"], "failure")
        self.assertEqual(fields["restoration"], "success")
        self.assertEqual(fields["cleanup"], "success")
        self.assertEqual(self.active.read_text().strip(), "nn1")

    def test_bad_digest_and_interrupted_stop_restore_original(self):
        for failure in ("BAD_DIGEST", "INTERRUPT"):
            (self.home / "stopped").unlink(missing_ok=True)
            self.launch(HA, self.run_id, success=False, **{failure: "1"})
            self.assertTrue((self.home / "stopped").exists())
            self.assertEqual(self.active.read_text().strip(), "nn1")
            self.assertFalse(self.receipt.exists())

    def test_dedicated_workflows_save_the_actual_attempt_report(self):
        for workflow, job, run, failure in (
            ("nightly", "storage-contracts", self.run_id, False),
            ("release-validation", "release", "release-123-1", True),
        ):
            with self.subTest(workflow=workflow):
                path = ROOT / f".github/workflows/{workflow}.yml"
                steps = yaml.safe_load(path.read_text())["jobs"][job]["steps"]
                observe = next(step for step in steps if step.get("id") == "dedicated_ha")
                report = next(step for step in steps if step.get("run") == "python3 tests/hdfs_ha_evidence.py")
                upload = next(step for step in steps if step.get("name") == "Upload dedicated HA evidence")
                for step in (report, upload):
                    self.assertIn("always()", step["if"])
                    self.assertIn("env.LAB_HDFS_MODE == 'dedicated'", step["if"])
                self.assertEqual(upload["with"]["path"], "${{ runner.temp }}/${{ env.RUN_ID }}-evidence.json")
                output = self.home / f"{run}.outputs"
                command = observe["run"].replace("/tmp/terrasync-lab-tests.lock", '"$HOME/lab.lock"')
                env = dict(self.env, RUN_ID=run, HDFS_LAB=str(LAUNCH), GITHUB_OUTPUT=str(output),
                           FAIL_START="1" if failure else "")
                result = subprocess.run(["bash", "-e", "-c", command], cwd=ROOT, env=env,
                                        text=True, capture_output=True, timeout=12)
                self.assertEqual(result.returncode == 0, not failure, result)
                if failure:
                    self.launch(HA, run, "--restore-only", RUN_ID=run)
                values = {"steps.checkout.outputs.commit": "a" * 40,
                          "steps.dedicated_ha.outcome": "failure" if failure else "success",
                          "steps.restore_ha.outcome": "success" if failure else "skipped"}
                for line in output.read_text().splitlines():
                    key, value = line.split("=", 1)
                    values[f"steps.dedicated_ha.outputs.{key}"] = value
                bindings = {key: values[expr.removeprefix("${{ ").removesuffix(" }}")]
                            for key, expr in report["env"].items()}
                env.update(bindings, RUNNER_TEMP=str(self.home), GITHUB_REPOSITORY="owner/repo",
                           GITHUB_RUN_ID="123", GITHUB_RUN_ATTEMPT="1", GITHUB_SERVER_URL="https://github.com",
                           GITHUB_STEP_SUMMARY=str(self.home / "summary"))
                subprocess.run([sys.executable, "tests/hdfs_ha_evidence.py"], cwd=ROOT, env=env,
                               check=True, timeout=5)
                record = json.loads((self.home / f"{run}-evidence.json").read_text())
                self.assertEqual(record["run_id"], run)
                self.assertEqual(record["step_outcome"], values["steps.dedicated_ha.outcome"])
                self.assertEqual(validate_record(record, "hdfs", 0, datetime.now(timezone.utc)), record["outcome"])
                self.assertEqual(record["outcome"], "failed" if failure else "passed")
                self.assertEqual(record["restoration"], "failure" if failure else "success")
                self.assertEqual(record["reconciliation"], "success" if failure else "skipped")
                if not failure:
                    # Replaying otherwise successful outputs in a new attempt must fail the CLI.
                    retry = self.home / "retry"
                    retry.mkdir()
                    env.update(GITHUB_RUN_ATTEMPT="2", RUNNER_TEMP=str(retry))
                    stale = subprocess.run([sys.executable, "tests/hdfs_ha_evidence.py"], cwd=ROOT,
                                           env=env, text=True, capture_output=True, timeout=5)
                    self.assertEqual(stale.returncode, 1, stale)
                    self.assertIn("inconsistent", stale.stderr)
                    rejected = json.loads((retry / f"{run}-evidence.json").read_text())
                    self.assertEqual(rejected["outcome"], "failed")

    def run_ha_signal_case(self, command, env):
        # A background test runner may inherit SIG_IGN for INT. Bash cannot
        # trap signals ignored on entry. Restore the injected signals only
        # in the isolated controller session, leaving the runner unchanged.
        defaults = [f"--default-signal={sig}" for sig in ("TERM", "HUP", "INT")]
        return subprocess.run(["env", *defaults, *command], env=env, cwd=ROOT, start_new_session=True,
                              capture_output=True, text=True, timeout=12)

    def test_shared_cancellation_leaves_cleanup_to_fresh_tunnel(self):
        # The pinned tunnel signals the controller's process group, then kills
        # it after 230 s. A new 300 s cleanup cannot start in that interval.
        site = self.home / "hdfs-site.xml"
        site.write_text(site.read_text().replace("hdfs-ha", "hdfscluster"))
        report = self.home / "report"
        order = self.home / "order"
        run = "release-ha-123-1"
        env = dict(self.env, LAB_HDFS_MODE="shared", RUN_ID=run, HDFS_HA_OUTPUT=str(report),
                   LAB_HDFS_LOCATION="hdfs://ci@hdfscluster/", RUNNER_TEMP=str(self.home),
                   LAB_HDFS_BASE_PATH="/tmp/terrasync-nightly/terrasync-lab-ci")
        self.script("cargo", """
            if [[ $1 == build ]]; then
                kill -s "$INTERRUPT" -- "-$PPID"
                exit 1
            fi
            if [[ $1 == test ]]; then echo "${TUNNEL:-old}" >> "$HOME/order"; fi
        """)
        self.script(".lab/terrasync-hdfs/tests/lab/with-hdfs-tunnel.sh", 'export TUNNEL=fresh; exec "$@"')
        for name in ("cleanup-timeout.py", "cleanup-run.sh"):
            # Run the real cleanup script at its repository location so it can source common.sh.
            self.script("tests/lab/" + name, f'exec "{ROOT}/tests/lab/{name}" "$@"')
        job = yaml.safe_load((ROOT / ".github/workflows/hdfs-ha-maintenance.yml").read_text())["jobs"]["observe"]
        retry = next(step for step in job["steps"] if step.get("id") == "reconcile")
        command = retry["run"].replace("/tmp/terrasync-lab-tests.lock", '"$HOME/lab.lock"')
        for sig in ("TERM", "HUP", "INT"):
            with self.subTest(sig=sig):
                report.write_text("")
                order.write_text("")
                result = self.run_ha_signal_case([HA, run], dict(env, INTERRUPT=sig))
                self.assertEqual(result.returncode, 143, result)
                self.assertEqual(order.read_text(), "")
                original = report.read_text()
                self.assertIn("observation=failure", original)
                self.assertIn("cleanup=skipped", original)
                for _ in range(2):
                    subprocess.run(["bash", "-ec", command], env=env, cwd=self.home, check=True, timeout=8)
                self.assertEqual(order.read_text().splitlines(), ["fresh", "fresh"])
                self.assertEqual(report.read_text(), original)

    def shared_observation_env(self, output):
        # Exercise the real gate on every sample, including both confirmations.
        self.script("ssh", r"""
        node="${!#}"
        node="${node%% *}"
        if [[ "$*" == *"@$FIRST_GATEWAY "* ]]; then
            [[ $node == nn1 ]] || exit 1
            echo '{"beans":[{"tag.HAState":"active"}]}'
            exit 0
        fi
        if [[ -n ${STOP_OBSERVER:-} ]]; then
            touch "$HOME/end-observer"
            sleep 0.3
        fi
        echo query >> "$HOME/$node"
        count=$(wc -l < "$HOME/$node")
        active=nn2
        if [[ $count == 1 ]]; then active=nn1; fi
        state=standby
        if [[ $node == "$active" ]]; then state=active; fi
        printf '{"beans":[{"tag.HAState":"%s"}]}\n' "$state"
        if [[ $count == "$FAIL_QUERY" ]]; then exit 1; fi
        """)
        site = self.home / "hdfs-site.xml"
        site.write_text(site.read_text().replace("hdfs-ha", "hdfscluster"))
        return dict(self.env, LAB_HDFS_MODE="shared", LAB_HDFS_LOCATION="hdfs://ci@hdfscluster/",
                    LAB_HDFS_BASE_PATH="/tmp/terrasync-nightly/terrasync-lab-ci",
                    LAB_HDFS_FINGERPRINT="shared/test", HDFS_HA_OUTPUT=str(output),
                    FIRST_GATEWAY=GATEWAYS[0])

    def test_shared_observer_reports_actual_roles_and_cleanup(self):
        output = self.home / "output"
        env = self.shared_observation_env(output)
        for result, fail_query in (("success", 0), ("failure", 0), ("success", 3), ("success", 4)):
            with self.subTest(cleanup=result, fail_query=fail_query):
                env["FAIL_QUERY"] = str(fail_query)
                env["CLEANUP_STATUS"] = "42" if result == "failure" else "0"
                for node in ("nn1", "nn2"):
                    (self.home / node).unlink(missing_ok=True)
                output.write_text("")
                process = subprocess.run([HA, self.run_id], cwd=ROOT, env=env, capture_output=True,
                                         text=True, timeout=10)
                self.assertEqual(process.returncode == 0, result == "success" and not fail_query, process)
                self.assertEqual(dict(line.split("=", 1) for line in output.read_text().splitlines()),
                                 dict(fingerprint="shared/test", active_before="nn1",
                                      active_after="nn2", observation="failure" if fail_query else "success",
                                      cleanup=result))

        for node in ("nn1", "nn2"):
            (self.home / node).unlink()
        output.write_text("")
        process = subprocess.run([HA, self.run_id], cwd=ROOT,
                                 env=dict(env, FAIL_QUERY="0", STOP_OBSERVER="yes"),
                                 capture_output=True, text=True, timeout=10)
        self.assertNotEqual(process.returncode, 0)
        self.assertIn("observer exited early", process.stderr)
        self.assertNotIn("Operator may now", process.stdout)
        self.assertIn("observation=failure", output.read_text())
        self.assertIn("cleanup=success", output.read_text())

    def test_shared_cancellation_during_cleanup_launch(self):
        output = self.home / "output"
        env = self.shared_observation_env(output)
        # Interrupt argument expansion, then the interval after the initial
        # cancellation check but before the supervisor can receive signals.
        script = """
        dirname() {
            /usr/bin/dirname "$@"
            if [[ $STAGE == resolve && ${FUNCNAME[1]:-} == cleanup ]]; then
                touch "$HOME/cancelled"
                kill -TERM -- "-$$"
            fi
        }
        mkfifo() {
            if [[ $STAGE == interrupted_setup ]]; then
                bash -c 'touch "$HOME/cancelled"; kill -TERM -- "-$PPID"; exit 1'
                return $?
            fi
            if [[ $STAGE == failed_setup ]]; then return 1; fi
            /usr/bin/mkfifo "$@" || return 1
            if [[ $STAGE == launch ]]; then
                touch "$HOME/cancelled"
                kill -TERM -- "-$$"
            fi
        }
        printf() {
            if [[ $STAGE == grant && ${FUNCNAME[1]:-} == run_shared_cleanup && $1 == start* ]]; then
                : > "$HOME/cancelled"
                kill -TERM -- "-$$"
            fi
            builtin printf "$@"
        }
        export -f dirname mkfifo printf
        exec "$@"
        """
        for stage in ("resolve", "interrupted_setup", "launch", "grant", "failed_setup"):
            with self.subTest(stage=stage):
                for name in ("nn1", "nn2", "cancelled", "output", "deleted"):
                    (self.home / name).unlink(missing_ok=True)
                result = self.run_ha_signal_case(
                    ["bash", "-c", script, "_", HA, self.run_id],
                    dict(env, FAIL_QUERY="0", STAGE=stage, RUNNER_TEMP=str(self.home)))
                cancelled = stage != "failed_setup"
                self.assertEqual((self.home / "cancelled").exists(), cancelled, result)
                self.assertEqual(result.returncode, 143 if cancelled else 1, result)
                self.assertFalse((self.home / "deleted").exists())
                self.assertIn("observation=success", output.read_text())
                self.assertIn("cleanup=skipped" if cancelled else "cleanup=failure", output.read_text())
                self.assertFalse(list(self.home.glob("hdfs-ha-observer.*")))

    def test_shared_cancellation_during_cleanup_keeps_observation(self):
        output = self.home / "output"
        env = self.shared_observation_env(output)
        # Signal the controller group only after the supervisor has actually
        # started cleanup. The completed observation must survive cancellation.
        (self.home / "cargo").rename(self.home / "normal-cargo")
        self.script("cargo", """
            if [[ $1 == test ]]; then
                : > "$HOME/started"
                kill -s "$INTERRUPT" -- "-$CONTROLLER"
                exec sleep 30
            fi
            exec "$HOME/normal-cargo" "$@"
        """)
        # The child can start cleanup before the sender is scheduled again.
        script = """
        printf() {
            builtin printf "$@"
            if [[ $PAUSE == yes && ${FUNCNAME[1]:-} == run_shared_cleanup && $1 == start* ]]; then
                for _ in {1..250}; do
                    [[ ! -e "$HOME/started" ]] || break
                    sleep 0.02
                done
            fi
        }
        export -f printf
        export CONTROLLER=$$
        exec "$@"
        """
        for sig, pause in (("TERM", "no"), ("HUP", "no"), ("INT", "no"), ("TERM", "yes")):
            with self.subTest(during_cleanup=sig, pause=pause):
                for node in ("nn1", "nn2", "started"):
                    (self.home / node).unlink(missing_ok=True)
                output.write_text("")
                process = self.run_ha_signal_case(
                    ["bash", "-c", script, "_", HA, self.run_id],
                    dict(env, FAIL_QUERY="0", INTERRUPT=sig, PAUSE=pause, RUNNER_TEMP=str(self.home)))
                self.assertTrue((self.home / "started").exists(), process)
                self.assertIn("switch nn1 to nn2 verified", process.stdout)
                self.assertEqual(process.returncode, 143, process)
                self.assertEqual(dict(line.split("=", 1) for line in output.read_text().splitlines()),
                                 dict(fingerprint="shared/test", active_before="nn1", active_after="nn2",
                                      observation="success", cleanup="failure"))
                self.assertFalse(list(self.home.glob("hdfs-ha-observer.*")))

    def test_cancel_after_cleanup_exit_preserves_actual_status(self):
        output = self.home / "output"
        env = self.shared_observation_env(output)
        # The supervisor has seen the worker exit. Interrupt the controller's
        # first wait while the supervisor is still reaping the process group.
        with (self.home / "sitecustomize.py").open("a") as bootstrap:
            bootstrap.write("""
import signal, sys, time
if sys.argv[0].endswith("/cleanup-timeout.py"):
    send = os.killpg
    def interrupt_wait(group, sig):
        if sig == signal.SIGKILL:
            send(os.getpgrp(), signal.SIGTERM)
            time.sleep(0.1)
        send(group, sig)
    os.killpg = interrupt_wait
""")
        for status, expected in (("0", "success"), ("42", "failure")):
            with self.subTest(status=status):
                for name in ("nn1", "nn2", "output", "deleted"):
                    (self.home / name).unlink(missing_ok=True)
                process = self.run_ha_signal_case(
                    [HA, self.run_id], dict(env, FAIL_QUERY="0", CLEANUP_STATUS=status, RUNNER_TEMP=str(self.home)))
                self.assertEqual(process.returncode, 143, process)
                self.assertTrue((self.home / "deleted").exists())
                self.assertIn("observation=success", output.read_text())
                self.assertIn(f"cleanup={expected}", output.read_text())
                self.assertFalse(list(self.home.glob("hdfs-ha-observer.*")))

    def test_standalone_storage_checks_target_before_writes_and_again_on_exit(self):
        self.script("cargo", """
        echo "$4" >> "$HOME/tests"
        if [[ -n ${DRIFT:-} ]]; then
          sed -i 's/10.131.9.33/192.0.2.33/' "$HOME/hdfs-site.xml"
        fi
        """)
        self.script("python3", """
        if [[ $1 == */s3_helper.py ]]; then
          echo "$2" >> "$HOME/s3-cleanup"
          exit 0
        fi
        exec /usr/bin/python3 "$@"
        """)
        env = dict(self.env, LAB_S3_ACCESS_KEY="id", LAB_S3_SECRET_KEY="secret")
        env.pop("LAB_HDFS_ALLOW_FAILOVER")
        calls = self.home / "tests"
        for runner in ("run-hdfs-smoke.sh", "run-hdfs-s3-metadata.sh"):
            for host, valid in (("10.131.9.30:9000", True), ("hdfs-ha", True), ("192.0.2.30:9000", False)):
                with self.subTest(runner=runner, host=host):
                    calls.write_text("")
                    cleanup = self.home / "s3-cleanup"
                    cleanup.write_text("")
                    result = subprocess.run(
                        ["tests/lab/" + runner, self.run_id], cwd=ROOT, timeout=5,
                        env=dict(env, LAB_HDFS_LOCATION=f"hdfs://ci@{host}/"), text=True, capture_output=True,
                    )
                    self.assertEqual(result.returncode == 0, valid, result)
                    invoked = calls.read_text().splitlines()
                    expected = ["abort-multipart-prefix", "delete-prefix"] if valid and "s3" in runner else []
                    self.assertEqual(cleanup.read_text().splitlines(), expected)
                    self.assertEqual(len(invoked), 2 if valid else 0)
                    if valid:
                        self.assertEqual(invoked[-1], "nightly_lab_cleanup_confined_run_root")
        calls.write_text("")
        result = subprocess.run(
            ["tests/lab/run-hdfs-smoke.sh", self.run_id], cwd=ROOT, timeout=5,
            env=dict(env, LAB_HDFS_LOCATION="hdfs://ci@hdfs-ha/", DRIFT="1"), text=True, capture_output=True,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(calls.read_text().splitlines(), ["nightly_lab_"])
        self.assertIn("unexpected HA RPC address", result.stderr)

    def test_pending_restore_blocks_smoke_and_memory_before_any_io(self):
        self.receipt.parent.mkdir(parents=True, mode=0o700)
        self.receipt.write_text("nn1\n")
        self.script("python3", """
        if [[ $1 == tests/hdfs_memory_capacity.py ]]; then touch "$HOME/capacity"; exit 0; fi
        exec /usr/bin/python3 "$@"
        """)
        self.script("cargo", 'touch "$HOME/cargo-called"; exit 1')
        for runner in ("run-hdfs-smoke.sh", "run-hdfs-memory-e2e.sh"):
            with self.subTest(runner=runner):
                self.launch("tests/lab/" + runner, self.run_id, success=False, HDFS_SMOKE_ATTEMPTS="1")
                self.assertFalse((self.home / "capacity").exists())
                self.assertFalse((self.home / "cargo-called").exists())
                self.assertEqual(self.receipt.read_text(), "nn1\n")

    def test_smoke_rechecks_restore_receipt_at_cleanup(self):
        self.script("cargo", """
        if [[ $4 == nightly_lab_cleanup_confined_run_root ]]; then touch "$HOME/deleted"; exit 0; fi
        mkdir -p "$HOME/.local/state/data-mover-hdfs-ha"
        echo nn1 > "$HOME/.local/state/data-mover-hdfs-ha/$RUN_ID"
        """)
        self.launch("tests/lab/run-hdfs-smoke.sh", self.run_id, success=False)
        self.assertTrue(self.receipt.exists())
        self.assertFalse((self.home / "deleted").exists())

    def test_recovery_deadline_covers_both_ssh_queries_and_keeps_receipt(self):
        controller = (ROOT / "tests/lab/hdfs-dedicated-ha.sh").read_text()
        script = controller.replace("SECONDS + 120", "SECONDS + 1") + """
        restore_file="$HOME/receipt"
        ha_start() { return 0; }
        ha_check_node() { return 0; }
        ha_admin() {
          echo "$1 $2" >> "$HOME/queries"
          if [[ "$2" == "$SLOW" ]]; then sleep 2; fi
          if [[ "$2" == 1 ]]; then echo active; else echo standby; fi
        }
        ha_restore
        """
        for slow in (1, 2):
            with self.subTest(slow=slow):
                receipt = self.home / "receipt"
                receipt.write_text("nn1\n")
                queries = self.home / "queries"
                queries.write_text("")
                result = subprocess.run(["bash", "-euc", script], env=dict(self.env, SLOW=str(slow)),
                                        capture_output=True, text=True, timeout=6)
                self.assertEqual(result.returncode, 1, result)
                self.assertEqual(queries.read_text().splitlines(), ["1 1", "1 2"][:slow])
                self.assertEqual(receipt.read_text(), "nn1\n")

    def test_workflow_recovery_without_client_keytab_still_checks_identity_and_consent(self):
        self.launch(HA, self.run_id, success=False, FAIL_START="1")
        (self.home / "keytab").unlink()
        self.script("cargo", 'touch "$HOME/storage-access"; exit 99')
        for args, overrides in (
            ((HA, self.run_id), {}),
            ((HA, self.run_id, "--restore-only", "extra"), {}),
            ((HA, self.run_id, "--restore-only"), {"RUN_ID": "nightly-other"}),
            ((HA, self.run_id, "--restore-only"), {"LAB_HDFS_ALLOW_FAILOVER": "false"}),
            ((HA, self.run_id, "--restore-only"), {"LAB_HDFS_HA_NAMENODE1_VMID": "304"}),
            (("true", self.run_id, "--restore-only"), {}),
        ):
            with self.subTest(args=args, overrides=overrides):
                self.launch(*args, success=False, **overrides)
                self.assertTrue(self.receipt.exists())
                self.assertEqual(self.active.read_text().strip(), "nn2")
        self.launch(str(ROOT / HA), self.run_id, "--restore-only")
        self.assertFalse(self.receipt.exists())
        self.assertEqual(self.active.read_text().strip(), "nn1")
        self.assertFalse((self.home / "storage-access").exists())

    def test_restore_rechecks_peer_before_admin_and_preserves_receipt_for_retry(self):
        (self.home / "ssh").rename(self.home / "normal")
        self.script("ssh", r"""
        if [[ -f "$HOME/stopped" && -n ${DRIFT_VM:-} ]]; then
          case "${!#}" in
            "qm config '$DRIFT_VM'") echo 'name: unexpected'; exit 0 ;;
            *-failover*) touch "$HOME/failover" ;;
          esac
        fi
        exec "$HOME/normal" "$@"
        """)
        for original, peer, vm in (("nn1", "nn2", "304"), ("nn2", "nn1", "301")):
            with self.subTest(original=original):
                (self.home / "stopped").unlink(missing_ok=True)
                self.active.write_text(original)
                evidence = self.home / "output"
                self.launch(HA, self.run_id, success=False, DRIFT_VM=vm, HDFS_HA_OUTPUT=str(evidence))
                self.assertIn("restoration=failure", evidence.read_text())
                self.assertIn("cleanup=skipped", evidence.read_text())
                self.launch(HA, self.run_id, "--restore-only", success=False, DRIFT_VM=vm)
                self.assertFalse((self.home / "failover").exists())
                self.assertEqual(self.receipt.read_text().strip(), original)
                self.assertEqual(self.active.read_text().strip(), peer)
                self.launch(HA, self.run_id, "--restore-only")
                self.assertFalse(self.receipt.exists())
                self.assertEqual(self.active.read_text().strip(), original)

    def test_failed_restart_requires_retry(self):
        evidence = self.home / "output"
        self.launch(HA, self.run_id, success=False, FAIL_START="1", HDFS_HA_OUTPUT=str(evidence))
        fields = dict(line.split("=", 1) for line in evidence.read_text().splitlines())
        self.assertEqual(fields["observation"], "success")
        self.assertEqual(fields["restoration"], "failure")
        self.assertEqual(fields["cleanup"], "skipped")
        self.assertEqual(self.receipt.read_text().strip(), "nn1")
        self.assertFalse((self.home / "deleted").exists())
        self.launch("tests/lab/cleanup-run.sh", self.run_id, "--hdfs-only", success=False)
        self.assertFalse((self.home / "deleted").exists())
        self.launch(HA, "nightly-456", RUN_ID="nightly-456", success=False)
        self.launch(HA, self.run_id, "--restore-only")
        self.assertFalse(self.receipt.exists())
        self.launch("tests/lab/cleanup-run.sh", self.run_id, "--hdfs-only")
        self.assertTrue((self.home / "deleted").exists())
        self.assertEqual(self.active.read_text().strip(), "nn1")


if __name__ == "__main__":
    unittest.main()
