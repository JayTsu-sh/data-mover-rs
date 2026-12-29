"""Exercise partial preparation without accessing lab hosts or buckets."""
import os
from pathlib import Path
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
                if job == "release":
                    base += " && steps.lab_supported.outcome == 'success'"
                independent = "${{ !cancelled() && " + base + " }}"
                self.assertEqual(conditions["DM-DXN-CONTRACT"], independent)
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
