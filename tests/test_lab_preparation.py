"""Exercise partial preparation without accessing lab hosts or buckets."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

import yaml

ROOT = Path(__file__).resolve().parents[1]


class LabPreparation(unittest.TestCase):
    def test_hdfs_readiness_survives_only_unrelated_health_failures(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / "outputs"
            for name, body in {
                "ssh": """if [[ ${!#} == *nfs-status* ]]; then
                    if [[ $FAIL == nfs ]]; then echo '+3'; else echo '+3 +4.1'; fi
                fi""",
                "curl": "if [[ $FAIL == s3 ]]; then echo 503; else echo 200; fi",
                "getent": "echo '192.0.2.1 wrong-host'",
            }.items():
                script = root / name
                script.write_text("#!/bin/bash\n" + body + "\n")
                script.chmod(0o700)
            for failure in ("none", "nfs", "s3", "hdfs"):
                with self.subTest(failure=failure):
                    output.write_text("")
                    env = dict(PATH=directory + os.pathsep + os.defpath, FAIL=failure,
                               GITHUB_OUTPUT=str(output), LAB_HDFS_BASE_PATH="" if failure == "hdfs" else "/shared")
                    result = subprocess.run(["tests/lab/health-check.sh"], cwd=ROOT, env=env,
                                            capture_output=True, text=True, timeout=5)
                    self.assertEqual(result.returncode == 0, failure == "none", result)
                    self.assertEqual(output.read_text().strip(), "" if failure == "hdfs" else "hdfs=success")

    def test_fixture_failures_are_independent_and_fail_the_matrix(self):
        with tempfile.TemporaryDirectory() as directory:
            home = Path(directory)
            output = home / "outputs"
            ssh = home / "ssh"
            ssh.write_text('''#!/bin/bash
case "${!#}" in
  *rustfs*)
    [[ "$FAIL" != credentials ]] || exit 1
    if [[ "$*" == *'@source '* ]]; then
      [[ "$FAIL" != source_ssh ]] || exit 1
    else
      [[ "$FAIL" != dest_ssh ]] || exit 1
      if [[ "$FAIL" == mismatch ]]; then printf 'other-id\\nother-secret\\n'; exit 0; fi
    fi
    printf 'test-id\\ntest-secret\\n' ;;
  */srv/nfs/v3/*) [[ "$FAIL" != nfs3 ]] ;;
  */srv/nfs/v4/*) [[ "$FAIL" != nfs41 ]] ;;
  */var/lib/terrasync-ci/*) [[ "$FAIL" != management ]] ;;
  *) exit 2 ;;
esac
''')
            python = home / "python3"
            python.write_text('''#!/bin/bash
[[ "$2" == ensure-bucket && "$3" == --endpoint && "$4" != "$FAIL" ]]
''')
            for script in (ssh, python):
                script.chmod(0o700)
            keys = ("nfs3", "nfs41", "s3_source", "s3_destination")
            for failure in ("none", "management", "credentials", "source_ssh", "dest_ssh", "mismatch", *keys):
                with self.subTest(failure=failure):
                    output.write_text("")
                    result = subprocess.run(
                        ["tests/lab/prepare-run.sh", "nightly-123-1"], cwd=ROOT, timeout=5,
                        env=dict(HOME=directory, PATH=directory + os.pathsep + os.defpath,
                                 LAB_SOURCE_MGMT="source", LAB_DEST_MGMT="dest",
                                 LAB_SOURCE_DATA="s3_source", LAB_DEST_DATA="s3_destination",
                                 GITHUB_OUTPUT=str(output), FAIL=failure), capture_output=True, text=True,
                    )
                    self.assertEqual(result.returncode, int(failure != "none"), result)
                    failed = {"credentials": keys[2:], "source_ssh": ("s3_source",),
                              "dest_ssh": ("s3_destination",)}.get(failure, (failure,))
                    expected = {key: "failure" if key in failed else "success" for key in keys}
                    self.assertEqual(dict(line.split("=") for line in output.read_text().splitlines()), expected)

    def test_release_checks_candidate_interfaces_before_running_contracts(self):
        workflow = ROOT / ".github/workflows/release-validation.yml"
        steps = yaml.safe_load(workflow.read_text())["jobs"]["release"]["steps"]
        by_id = {step["id"]: step for step in steps if "id" in step}
        for guard, action in (("dxn_supported", "dxn_contract"), ("dedicated_ha_supported", "dedicated_ha")):
            self.assertLess(steps.index(by_id[guard]), steps.index(by_id[action]))
            self.assertIn(f"steps.{guard}.outcome == 'success'", by_id[action]["if"])
            self.assertIn("!cancelled()", by_id[guard]["if"])
        self.assertIn("env.LAB_HDFS_MODE == 'dedicated'", by_id["dedicated_ha_supported"]["if"])
        self.assertNotIn("dedicated_ha_supported", by_id["dxn_contract"]["if"])
        self.assertNotIn("dxn_supported", by_id["dedicated_ha"]["if"])
        self.assertIn("steps.lab_supported.outcome == 'success'", by_id["lab_ready"]["if"])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            lab = root / "tests/lab"
            lab.mkdir(parents=True)
            dxn = lab / "run-dxn-s3-contract.sh"
            controller = lab / "run-hdfs-ha-e2e.sh"
            report = root / "tests/hdfs_ha_evidence.py"
            for path in (dxn, controller, report, lab / "with-hdfs-lab.sh", lab / "hdfs-dedicated-ha.sh",
                         lab / "cleanup-timeout.py",
                         root / "tests/hdfs_upstream_contract.py", root / "Cargo.lock"):
                shutil.copy(ROOT / path.relative_to(root), path)

            def check(name, supported):
                result = subprocess.run(["bash", "-eo", "pipefail", "-c", by_id[name]["run"]], cwd=root,
                                        env=dict(PATH=os.environ["PATH"], PYTHONDONTWRITEBYTECODE="1"),
                                        text=True, capture_output=True, timeout=5)
                self.assertEqual(result.returncode == 0, supported, result)
                self.assertFalse((root / "executed").exists())

            check("lab_supported", True)
            (lab / "cleanup-timeout.py").unlink()
            check("lab_supported", False)
            check("dxn_supported", True)
            check("dedicated_ha_supported", True)
            # Older runners ignore extra arguments. Never probe them with a run ID.
            dxn.write_text("#!/bin/bash\ntouch executed\n# --cleanup-only is unsupported\n")
            check("dxn_supported", False)
            check("dedicated_ha_supported", True)
            report.unlink()
            check("dedicated_ha_supported", False)
            report.write_text("def gate_record(env, revision): return {'mode': 'shared-maintenance'}\n")
            check("dedicated_ha_supported", False)
            report.write_text("""def gate_record(env, revision):
    status = env["RESTORATION"]
    return dict(mode="dedicated-failover", restoration=status, step_outcome=env["STEP_OUTCOME"],
                outcome="passed" if status == "success" else "failed")
""")
            check("dedicated_ha_supported", False)
            current = (ROOT / "tests/hdfs_ha_evidence.py").read_text()
            report.write_text(current + """
build = gate_record
def gate_record(env, revision):
    record = build(env, revision)
    record.pop("step_outcome")
    return record
""")
            check("dedicated_ha_supported", False)
            for status in ("failure", "cancelled"):
                with self.subTest(status=status):
                    report.write_text(current + f"""
build = gate_record
def gate_record(env, revision):
    if env["STEP_OUTCOME"] == "{status}":
        env = dict(env, STEP_OUTCOME="success")
    return build(env, revision)
""")
                    check("dedicated_ha_supported", False)
            shutil.copy(ROOT / "tests/hdfs_ha_evidence.py", report)
            controller.write_text(controller.read_text().replace("restoration=%s", "old_field=%s"))
            check("dedicated_ha_supported", False)
            shutil.copy(ROOT / "tests/lab/run-dxn-s3-contract.sh", dxn)
            check("dxn_supported", True)

    def test_standalone_contracts_consume_only_their_own_preparation(self):
        for workflow, job in (("nightly", "storage-contracts"), ("release-validation", "release")):
            with self.subTest(workflow=workflow):
                path = ROOT / f".github/workflows/{workflow}.yml"
                steps = yaml.safe_load(path.read_text())["jobs"][job]["steps"]
                conditions = {s["name"]: s.get("if", "") for s in steps if "name" in s}
                smoke = next(s["if"] for s in steps if s.get("id") == "hdfs_smoke")
                self.assertIn("steps.lab_ready.outputs.hdfs == 'success'", smoke)
                self.assertIn("!cancelled()", smoke)
                self.assertIn("steps.lab_ready.outcome == 'success'",
                              conditions["Storage matrix E2E (protocol defaults)"])
                base = "steps.checkout.outcome == 'success' && steps.toolchain.outcome == 'success'"
                dxn = base
                if job == "release":
                    base += " && steps.lab_supported.outcome == 'success'"
                    dxn += " && steps.dxn_supported.outcome == 'success'"
                independent = "${{ !cancelled() && " + base + " }}"
                self.assertEqual(conditions["DM-DXN-CONTRACT"], "${{ !cancelled() && " + dxn + " }}")
                self.assertEqual(conditions["Cleanup"], "always() && " + base)
                self.assertIn("steps.lab_prepare.outcome == 'success'",
                              conditions["Storage matrix E2E (protocol defaults)"])
                if job == "storage-contracts":
                    self.assertEqual(conditions["ArchitectureReady NFSv4.0 contract"], independent)
                    for version, key in (("3", "nfs3"), ("4.1", "nfs41")):
                        self.assertEqual(conditions[f"ArchitectureReady NFSv{version} contract"],
                                         "${{ !cancelled() && steps.lab_prepare.outputs." + key + " == 'success' }}")
                standard = conditions["ArchitectureReady standard S3 contract"]
                self.assertIn("!cancelled()", standard)
                self.assertIn("steps.lab_prepare.outputs.s3_source == 'success'", standard)
                self.assertNotIn("s3_destination", standard)
                self.assertNotIn("lab_ready", standard)


if __name__ == "__main__":
    unittest.main()
