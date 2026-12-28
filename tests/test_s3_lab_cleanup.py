"""Run the real lab scripts with isolated storage, SSH and Cargo stand-ins."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
RUN = "nightly-test-215"


class CleanupTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name)
        lab = self.home / "tests/lab"
        lab.mkdir(parents=True)
        for name in ("common.sh", "run-dxn-s3-contract.sh", "run-s3-architecture-contract.sh"):
            shutil.copy(ROOT / "tests/lab" / name, lab)
        script = (ROOT / "tests/lab/cleanup-run.sh").read_text()
        (lab / "cleanup-run.sh").write_text(script.replace("/tmp/data-mover-lab/", "$HOME/runs/"))
        self.env = dict(PATH=str(self.home) + os.pathsep + os.defpath, HOME=str(self.home),
                        LAB_SOURCE_DATA="source", LAB_DEST_DATA="dest")
        self.env["GIT_DIR"] = subprocess.check_output(
            ["git", "rev-parse", "--absolute-git-dir"], cwd=ROOT, text=True
        ).strip()
        (self.home / "ssh").write_text("""#!/bin/bash
case "${!#}" in
    *rustfs*) [[ -z ${NO_CREDS:-} ]] || exit 1; printf 'test-id\\ntest-secret\\n' ;;
    *'/srv/nfs/'*) echo cleaned >> nfs ;;
esac
""")
        (self.home / "ssh").chmod(0o700)
        (self.home / "tests/run_cargo_test.py").write_text("""
import os, sys
from pathlib import Path
from urllib.parse import urlsplit
if '--test' in sys.argv:
    name = 'LAB_DXN_S3_ARCHITECTURE_' if 'dxn' in sys.argv[1] else 'LAB_S3_ARCHITECTURE_'
    root = urlsplit(os.environ[name + 'URL']).path.strip('/')
    key = os.environ[name + 'KEY']
    for prefix in ('', 'copy-target'):
        target = Path('objects') / root / prefix / key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.touch()
""")
        (lab / "s3_helper.py").write_text("""
import os, sys, shutil
from pathlib import Path
assert os.environ['LAB_S3_ACCESS_KEY'] and os.environ['LAB_S3_SECRET_KEY']
endpoint = sys.argv[sys.argv.index('--endpoint') + 1]
prefix = sys.argv[sys.argv.index('--prefix') + 1]
with open('calls', 'a') as log:
    print(endpoint, sys.argv[1], prefix, file=log)
if sys.argv[1] == 'delete-prefix':
    assert ('--single-delete' in sys.argv) == prefix.endswith('/dxn-s3-architecture/')
    if os.getenv('FAIL_DELETE') == endpoint:
        sys.exit(1)
    path = Path('objects') / prefix
    if path.exists():
        shutil.rmtree(path)
""")

    def run_lab(self, script, *args, **overrides):
        return subprocess.run(["bash", "tests/lab/" + script, RUN, *args],
                              cwd=self.home, env={**self.env, **overrides},
                              capture_output=True, text=True, timeout=10)

    def test_native_copy_and_source_share_cleanup_scope(self):
        for script, profile in (("run-dxn-s3-contract.sh", "dxn-s3"),
                                ("run-s3-architecture-contract.sh", "s3")):
            with self.subTest(profile=profile):
                sentinel = self.home / f"objects/ci/{RUN}-other/{profile}-architecture/keep"
                sentinel.parent.mkdir(parents=True)
                sentinel.touch()
                result = self.run_lab(script, LAB_DXN_S3_ACCESS_KEY="test-id",
                                      LAB_DXN_S3_SECRET_KEY="test-secret")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertTrue(sentinel.exists())
                self.assertEqual(list((self.home / "objects").rglob("published.bin")), [])
                calls = (self.home / "calls").read_text().splitlines()[-2:]
                self.assertEqual([line.split(" ", 1)[1] for line in calls], [
                    f"{op} ci/{RUN}/{profile}-architecture/"
                    for op in ("abort-multipart-prefix", "delete-prefix")
                ])

    def test_failed_dxn_cleanup_invalidates_evidence(self):
        result = self.run_lab("run-dxn-s3-contract.sh", LAB_DXN_S3_ACCESS_KEY="test-id",
                              LAB_DXN_S3_SECRET_KEY="test-secret", LAB_DXN_S3_ENDPOINT="http://dxn",
                              FAIL_DELETE="http://dxn")
        self.assertNotEqual(result.returncode, 0)
        report = json.loads((self.home / "dxn-s3-evidence.json").read_text())
        self.assertEqual(report["outcome"], "failed")

    def test_fresh_cleanup_loads_credentials_and_attempts_both_endpoints(self):
        for failed in ("", "source"):
            with self.subTest(failed=failed):
                calls = self.home / "calls"
                calls.write_text("")
                result = self.run_lab("cleanup-run.sh", "--non-hdfs", FAIL_DELETE=failed)
                self.assertEqual(result.returncode == 0, not failed, result.stderr)
                self.assertCountEqual(calls.read_text().splitlines(), [
                    f"{host} {operation} ci/{RUN}/" for host in ("source", "dest")
                    for operation in ("abort-multipart-prefix", "delete-prefix")
                ])

    def test_missing_credentials_fail_without_blocking_nfs_cleanup(self):
        for overrides in ({"NO_CREDS": "1"}, {"LAB_S3_ACCESS_KEY": "partial"}):
            with self.subTest(overrides=overrides):
                result = self.run_lab("cleanup-run.sh", "--non-hdfs", **overrides)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse((self.home / "calls").exists())
                self.assertEqual((self.home / "nfs").read_text().splitlines(), ["cleaned"] * 2)
                (self.home / "nfs").unlink()


if __name__ == "__main__":
    unittest.main()
