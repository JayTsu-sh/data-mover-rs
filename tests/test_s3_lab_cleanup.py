"""Run the real lab scripts with isolated storage, SSH and Cargo stand-ins."""
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

import yaml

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
                        LAB_SOURCE_MGMT="source-mgmt", LAB_DEST_MGMT="dest-mgmt",
                        LAB_SOURCE_DATA="source", LAB_DEST_DATA="dest")
        self.env["GIT_DIR"] = subprocess.check_output(
            ["git", "rev-parse", "--absolute-git-dir"], cwd=ROOT, text=True
        ).strip()
        (self.home / "ssh").write_text("""#!/bin/bash
case "${!#}" in
    *rustfs*)
        [[ -z ${NO_CREDS:-} ]] || exit 1
        [[ "$*" != *"@${FAIL_MGMT:-none}-mgmt "* ]] || exit 1
        printf 'test-id\\ntest-secret\\n' ;;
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
if os.getenv('LAB_DXN_S3_BUCKET'):
    assert sys.argv[sys.argv.index('--bucket') + 1] == os.environ['LAB_DXN_S3_BUCKET']
prefix = sys.argv[sys.argv.index('--prefix') + 1]
keys = [sys.argv[i + 1] for i, arg in enumerate(sys.argv) if arg == '--upload-key']
expected = []
if prefix.endswith('-architecture/'):
    expected = ['objects/published.bin', 'objects/published.bin.restart', 'copy-target/objects/published.bin']
    if prefix.endswith('/dxn-s3-architecture/'):
        expected.append('objects/published.bin.rename limit destination %?# 中文.bin')
elif endpoint == 'source':
    expected = ['s3-architecture/' + key for key in (
        'objects/published.bin', 'objects/published.bin.restart', 'copy-target/objects/published.bin')]
assert keys == expected
if sys.argv[1] == 'delete-prefix':
    assert ('--single-delete' in sys.argv) == prefix.endswith('-architecture/')
with open('calls', 'a') as log:
    print(endpoint, sys.argv[1], prefix, file=log)
if sys.argv[1] == 'delete-prefix':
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

    def test_workflows_retry_dxn_cleanup_without_rerunning_tests_or_rewriting_evidence(self):
        env = dict(self.env, RUN_ID=RUN, LAB_DXN_S3_ACCESS_KEY="id", LAB_DXN_S3_SECRET_KEY="secret",
                   LAB_DXN_S3_ENDPOINT="http://dxn", LAB_DXN_S3_BUCKET="custom-bucket")
        result = self.run_lab("run-dxn-s3-contract.sh", FAIL_DELETE="http://dxn", **env)
        self.assertNotEqual(result.returncode, 0)
        evidence = self.home / "dxn-s3-evidence.json"
        original = evidence.read_bytes()
        self.assertEqual(json.loads(original)["outcome"], "failed")
        self.assertTrue(list((self.home / "objects").rglob("published.bin")))
        (self.home / "tests/run_cargo_test.py").write_text("raise SystemExit(42)")
        for workflow, job in (("nightly", "storage-contracts"), ("release-validation", "release")):
            with self.subTest(workflow=workflow):
                path = ROOT / f".github/workflows/{workflow}.yml"
                steps = yaml.safe_load(path.read_text())["jobs"][job]["steps"]
                contract = next(s for s in steps if s.get("name") == "DM-DXN-CONTRACT")
                cleanup = next(s for s in steps if s.get("name") == "Reconcile DXN contract fixtures")
                self.assertIn('run-dxn-s3-contract.sh "$RUN_ID" --cleanup-only', cleanup["run"])
                self.assertLess(steps.index(contract), steps.index(cleanup))
                self.assertEqual(cleanup["env"], contract["env"])
                support = "steps.dxn_supported.outcome == 'success' && " if job == "release" else ""
                self.assertEqual(cleanup["if"], f"always() && {support}steps.{contract['id']}.outcome != 'skipped'")
                command = cleanup["run"].replace("/tmp/terrasync-lab-tests.lock", '"$HOME/lab.lock"')
                for fail in ("http://dxn", ""):
                    calls = self.home / "calls"
                    calls.write_text("")
                    result = subprocess.run(["bash", "-ec", command], cwd=self.home, timeout=5,
                                            env=dict(env, FAIL_DELETE=fail), capture_output=True, text=True)
                    self.assertEqual(result.returncode == 0, not fail, result)
                    self.assertEqual(calls.read_text().splitlines(), [
                        f"http://dxn {op} ci/{RUN}/dxn-s3-architecture/"
                        for op in ("abort-multipart-prefix", "delete-prefix")
                    ])
                    self.assertEqual(evidence.read_bytes(), original)
                self.assertFalse(list((self.home / "objects").rglob("published.bin")))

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

    def test_finalizer_recovers_uploads_hidden_from_run_prefix_listing(self):
        lab = self.home / "tests/lab"
        shutil.copy(ROOT / "tests/lab/s3_helper.py", lab)
        (lab / "botocore").mkdir()
        (lab / "botocore/__init__.py").touch()
        (lab / "botocore/config.py").write_text("def Config(**kwargs): return {}")
        (lab / "botocore/exceptions.py").write_text(
            "class ClientError(Exception): pass\nclass BotoCoreError(Exception): pass"
        )
        (lab / "boto3.py").write_text("""
import os
from pathlib import Path
class client:
    def __init__(self, service, **kwargs):
        self.source = kwargs['endpoint_url'] in ('http://source:9000', 'http://dxn:8184')
    def list_objects_v2(self, **kwargs):
        return {}
    def list_multipart_uploads(self, Prefix, **kwargs):
        if self.source and Path(Prefix).is_file():
            return {'Uploads': [{'Key': Prefix, 'UploadId': 'unfinished'}]}
        return {}
    def abort_multipart_upload(self, Key, **kwargs):
        if not os.getenv('KEEP_UPLOAD'):
            Path(Key).unlink()
""")
        upload = self.home / f"ci/{RUN}/s3-architecture/copy-target/objects/published.bin"
        upload.parent.mkdir(parents=True)
        upload.touch()
        result = self.run_lab("cleanup-run.sh", "--non-hdfs", KEEP_UPLOAD="1")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("still contains multipart uploads", result.stderr)
        result = self.run_lab("cleanup-run.sh", "--non-hdfs")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(upload.exists())

        # Simulate an interrupted DXN rename with no EXIT trap or evidence file.
        rename = self.home / f"ci/{RUN}/dxn-s3-architecture/objects/published.bin.rename limit destination %?# 中文.bin"
        rename.parent.mkdir(parents=True)
        rename.touch()
        result = self.run_lab("run-dxn-s3-contract.sh", "--cleanup-only",
                              LAB_DXN_S3_ENDPOINT="http://dxn:8184", LAB_DXN_S3_ACCESS_KEY="id",
                              LAB_DXN_S3_SECRET_KEY="secret")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(rename.exists())
        self.assertFalse((self.home / "dxn-s3-evidence.json").exists())

    def test_contract_only_needs_source_credentials(self):
        result = self.run_lab("run-s3-architecture-contract.sh", FAIL_MGMT="dest")
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_one_unreachable_management_host_does_not_block_other_cleanup(self):
        for failed, reachable in (("source", "dest"), ("dest", "source")):
            with self.subTest(failed=failed):
                calls = self.home / "calls"
                calls.write_text("")
                result = self.run_lab("cleanup-run.sh", "--non-hdfs", FAIL_MGMT=failed)
                self.assertNotEqual(result.returncode, 0)
                self.assertEqual(calls.read_text().splitlines(), [
                    f"{reachable} {op} ci/{RUN}/" for op in ("abort-multipart-prefix", "delete-prefix")
                ])

    def test_explicit_credentials_do_not_require_management_access(self):
        result = self.run_lab("cleanup-run.sh", "--non-hdfs", NO_CREDS="1",
                              LAB_S3_ACCESS_KEY="test-id", LAB_S3_SECRET_KEY="test-secret")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(len((self.home / "calls").read_text().splitlines()), 4)

    def test_missing_credentials_fail_without_blocking_nfs_cleanup(self):
        for overrides in ({"NO_CREDS": "1"}, {"LAB_S3_ACCESS_KEY": "partial"}):
            with self.subTest(overrides=overrides):
                result = self.run_lab("cleanup-run.sh", "--non-hdfs", **overrides)
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse((self.home / "calls").exists())
                self.assertEqual((self.home / "nfs").read_text().splitlines(), ["cleaned"] * 2)
                (self.home / "nfs").unlink()


class ServiceError(Exception):
    pass


class MultipartCleanupTests(unittest.TestCase):
    prefix = f"ci/{RUN}/s3-architecture/"
    key = "copy-target/objects/published.bin"

    def run_helper(self, command, s3, *, single=True):
        helper = ROOT / "tests/lab/s3_helper.py"
        modules = {"boto3": Mock(), "botocore.config": Mock(), "botocore.exceptions": Mock()}
        modules["boto3"].client.return_value = s3
        modules["botocore.exceptions"].ClientError = ServiceError
        modules["botocore.exceptions"].BotoCoreError = OSError
        argv = [str(helper), command, "--endpoint", "local", "--bucket", "test",
                "--prefix", self.prefix]
        if single:
            argv.extend(["--upload-key", self.key, "--single-delete"])
        with patch.dict(sys.modules, modules), patch.object(sys, "argv", argv), patch.dict(
            os.environ, LAB_S3_ACCESS_KEY="test-id", LAB_S3_SECRET_KEY="test-secret"
        ):
            runpy.run_path(str(helper), run_name="__main__")

    def test_exact_key_finds_hidden_upload_and_reports_failed_cleanup(self):
        s3 = Mock()
        upload = {"Key": self.prefix + self.key, "UploadId": "unfinished"}
        s3.list_multipart_uploads.side_effect = lambda **args: (
            {"Uploads": [upload]} if args["Prefix"] == upload["Key"] else {}
        )
        self.run_helper("abort-multipart-prefix", s3)
        s3.abort_multipart_upload.assert_called_once_with(Bucket="test", **upload)
        s3.list_objects_v2.return_value = {}
        with self.assertRaisesRegex(SystemExit, "still contains multipart uploads"):
            self.run_helper("delete-prefix", s3)

    def test_abort_failures_do_not_block_later_uploads_pages_or_hidden_keys(self):
        bad = {"Key": self.prefix + "source", "UploadId": "bad"}
        good = dict(bad, UploadId="good")
        hidden = {"Key": self.prefix + self.key, "UploadId": "hidden"}
        for failure in ("abort", "list", "both"):
            with self.subTest(failure=failure):
                s3 = Mock()
                s3.list_multipart_uploads.side_effect = [
                    {"Uploads": [bad, good], "IsTruncated": True,
                     "NextKeyMarker": good["Key"], "NextUploadIdMarker": "good"},
                    TimeoutError() if failure != "abort" else {"Uploads": [dict(good, UploadId="next")]},
                    {"Uploads": [hidden]},
                ]
                s3.abort_multipart_upload.side_effect = [
                    ServiceError("denied") if failure != "list" else {}, {}, {}, {},
                ]
                with self.assertRaisesRegex(SystemExit, "failed"):
                    self.run_helper("abort-multipart-prefix", s3)
                calls = [call.kwargs for call in s3.list_multipart_uploads.call_args_list]
                self.assertEqual([call["Prefix"] for call in calls], [self.prefix, self.prefix, hidden["Key"]])
                self.assertEqual(calls[1]["UploadIdMarker"], "good")
                self.assertNotIn("KeyMarker", calls[2])
                ids = [call.kwargs["UploadId"] for call in s3.abort_multipart_upload.call_args_list]
                self.assertEqual(ids, ["bad", "good"] + (["next"] if failure == "abort" else []) + ["hidden"])

    def test_single_delete_failure_still_deletes_siblings_and_rechecks_uploads(self):
        s3 = Mock()
        objects = [{"Key": self.prefix + key} for key in ("bad", "good")]
        s3.list_objects_v2.side_effect = [{"Contents": objects}, {"Contents": objects[:1]}]
        s3.delete_object.side_effect = [ServiceError("denied"), {}]
        s3.list_multipart_uploads.side_effect = [TimeoutError(), {}]
        with self.assertRaisesRegex(SystemExit, "failed"):
            self.run_helper("delete-prefix", s3)
        self.assertEqual([call.kwargs["Key"] for call in s3.delete_object.call_args_list],
                         [obj["Key"] for obj in objects])
        self.assertEqual([call.kwargs["Prefix"] for call in s3.list_multipart_uploads.call_args_list],
                         [self.prefix, self.prefix + self.key])

    def test_stuck_pagination_fails_without_blocking_the_next_prefix(self):
        s3 = Mock()
        stuck = {"IsTruncated": True, "NextKeyMarker": self.prefix + "same"}
        hidden = {"Key": self.prefix + self.key, "UploadId": "hidden"}
        s3.list_multipart_uploads.side_effect = [stuck, stuck, {"Uploads": [hidden]}]
        with self.assertRaisesRegex(SystemExit, "did not advance"):
            self.run_helper("abort-multipart-prefix", s3)
        s3.abort_multipart_upload.assert_called_once_with(Bucket="test", **hidden)

    def test_bulk_errors_do_not_hide_later_pages_or_allow_false_success(self):
        s3 = Mock()
        s3.list_objects_v2.side_effect = [
            {"Contents": [{"Key": self.prefix + "first"}], "IsTruncated": True, "NextContinuationToken": "next"},
            {"Contents": [{"Key": self.prefix + "second"}]},
        ]
        s3.delete_objects.side_effect = [{"Errors": [{"Code": "AccessDenied"}]}, {}]
        with self.assertRaisesRegex(SystemExit, "bulk deletion reported object errors"):
            self.run_helper("delete-prefix", s3, single=False)
        self.assertEqual(s3.delete_objects.call_count, 2)

    def test_mixed_page_is_rejected_before_any_object_deletion(self):
        for single in (True, False):
            with self.subTest(single=single):
                s3 = Mock()
                s3.list_objects_v2.side_effect = [
                    {"Contents": [{"Key": self.prefix + self.key}, {"Key": f"ci/{RUN}-other/keep"}]},
                    {},
                ]
                s3.list_multipart_uploads.return_value = {}
                with self.assertRaisesRegex(SystemExit, "outside the requested scope"):
                    self.run_helper("delete-prefix", s3, single=single)
                s3.delete_object.assert_not_called()
                s3.delete_objects.assert_not_called()

    def test_unrelated_upload_is_never_aborted(self):
        s3 = Mock()
        s3.list_multipart_uploads.return_value = {
            "Uploads": [{"Key": self.prefix + "owned", "UploadId": "owned"},
                        {"Key": f"ci/{RUN}-other/keep", "UploadId": "other"}]
        }
        with self.assertRaisesRegex(SystemExit, "outside the requested scope"):
            self.run_helper("abort-multipart-prefix", s3)
        s3.abort_multipart_upload.assert_not_called()
        s3.list_multipart_uploads.assert_called_once()


if __name__ == "__main__":
    unittest.main()
