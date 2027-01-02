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
        for name in ("common.sh", "cleanup-timeout.py", "run-dxn-s3-contract.sh", "run-s3-architecture-contract.sh"):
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

    def test_dxn_interruption_never_publishes_success_or_loses_evidence(self):
        env = dict(self.env, LAB_DXN_S3_ACCESS_KEY="test-id", LAB_DXN_S3_SECRET_KEY="test-secret")
        evidence = self.home / "dxn-s3-evidence.json"
        # Signal only our private process group, as a runner cancelling a step would.
        interrupt = """
import os, signal, sys
from pathlib import Path
stage = sys.argv[1] if sys.argv[0].endswith("s3_helper.py") else "test"
if stage == os.getenv("INTERRUPT"):
    Path("interrupted").write_text(stage)
    os.killpg(0, getattr(signal, os.environ["CANCEL_SIGNAL"]))
"""
        for name in ("tests/run_cargo_test.py", "tests/lab/s3_helper.py"):
            path = self.home / name
            path.write_text(interrupt + path.read_text())
        script = "tests/lab/run-dxn-s3-contract.sh"
        for stage, sig in (("test", "SIGTERM"), ("abort-multipart-prefix", "SIGTERM"),
                           ("delete-prefix", "SIGTERM"), ("delete-prefix", "SIGKILL")):
            with self.subTest(stage=stage, signal=sig):
                evidence.write_text('{"outcome":"passed","run_id":"stale"}')
                result = subprocess.run(["bash", script, RUN], cwd=self.home, start_new_session=True,
                                        env=dict(env, INTERRUPT=stage, CANCEL_SIGNAL=sig), capture_output=True, timeout=8)
                self.assertEqual((self.home / "interrupted").read_text(), stage)
                self.assertNotEqual(result.returncode, 0)
                original = evidence.read_bytes()
                record = json.loads(original)
                self.assertEqual((record["run_id"], record["outcome"]), (RUN, "failed"))
                if stage != "test":
                    self.assertIsNone(record["completed_at"])
                retry = self.run_lab("run-dxn-s3-contract.sh", "--cleanup-only", **env)
                self.assertEqual(retry.returncode, 0, retry.stderr)
                self.assertEqual(evidence.read_bytes(), original)
        self.assertEqual(self.run_lab("run-dxn-s3-contract.sh", **env).returncode, 0)
        self.assertEqual(json.loads(evidence.read_text())["outcome"], "passed")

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
                upload = next(s for s in steps if s.get("with", {}).get("path") == "dxn-s3-evidence.json")
                self.assertEqual(upload["with"]["if-no-files-found"], "error")
                self.assertIn("always()", upload["if"])
                self.assertLess(steps.index(contract), steps.index(cleanup))
                self.assertLess(steps.index(cleanup), steps.index(upload))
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

    def test_cleanup_preserves_nfs_receipt_on_timer_failure_and_retries_independently(self):
        receipt = self.home / "runs" / RUN / "nfs40.mount"
        receipt.parent.mkdir(parents=True)
        receipt.write_text("nfs://10.128.135.141/labenv-nfs?version=4.0&noresvport=true&uid=0&gid=0\n")
        cargo = self.home / "cargo"
        cargo.write_text('#!/bin/bash\necho "$@" >> cargo_calls\n')
        cargo.chmod(0o700)
        timer = self.home / "tests/lab/cleanup-timeout.py"
        timer.chmod(0o600)
        result = self.run_lab("cleanup-run.sh", "--non-hdfs")
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue(receipt.exists())
        self.assertFalse((self.home / "cargo_calls").exists())
        self.assertEqual(len((self.home / "calls").read_text().splitlines()), 4)
        timer.chmod(0o700)
        for _ in range(2):
            result = self.run_lab("cleanup-run.sh", "--non-hdfs")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse(receipt.exists())
        self.assertEqual((self.home / "cargo_calls").read_text().count("--delete-nfs40-run"), 1)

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
        (lab / "botocore/parsers.py").write_text("class ResponseParserError(Exception): pass")
        (lab / "boto3.py").write_text("""
import os
from pathlib import Path
from unittest.mock import Mock
class client:
    meta = Mock()
    def get_bucket_versioning(self, **kwargs):
        return {}
    def __init__(self, service, **kwargs):
        self.source = kwargs['endpoint_url'] in ('http://source:9000', 'http://dxn:8184')
    def list_objects_v2(self, **kwargs):
        return {'IsTruncated': False}
    def list_multipart_uploads(self, Prefix, **kwargs):
        if self.source and Path(Prefix).is_file():
            return {'IsTruncated': False, 'Uploads': [{'Key': Prefix, 'UploadId': 'unfinished'}]}
        return {'IsTruncated': False}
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


class ParserError(Exception):
    pass


class MultipartCleanupTests(unittest.TestCase):
    prefix = f"ci/{RUN}/s3-architecture/"
    key = "copy-target/objects/published.bin"

    empty = {"IsTruncated": False}

    def service(self):
        s3 = Mock()
        s3.get_bucket_versioning.return_value = {}
        s3.list_objects_v2.return_value = self.empty
        s3.delete_objects.return_value = {}
        s3.list_multipart_uploads.return_value = self.empty
        return s3

    def run_helper(self, command, s3, *, single=True):
        modules = {"boto3": Mock(), "botocore.config": Mock(), "botocore.exceptions": Mock()}
        modules["botocore.parsers"] = Mock(ResponseParserError=ParserError)
        modules["boto3"].client.return_value = s3
        modules["botocore.exceptions"].ClientError = ServiceError
        modules["botocore.exceptions"].BotoCoreError = OSError
        with patch.dict(sys.modules, modules):
            self.invoke(command, single)

    def invoke(self, command, single):
        helper = ROOT / "tests/lab/s3_helper.py"
        argv = [str(helper), command, "--endpoint", "local", "--bucket", "test",
                "--prefix", self.prefix]
        if single:
            argv.extend(["--upload-key", self.key, "--single-delete"])
        with patch.object(sys, "argv", argv), patch.dict(
            os.environ, LAB_S3_ACCESS_KEY="test-id", LAB_S3_SECRET_KEY="test-secret"
        ):
            runpy.run_path(str(helper), run_name="__main__")

    def test_sdk_preserves_listing_scope_checks(self):
        import boto3
        from botocore.awsrequest import AWSResponse

        # Intercept only transport so the SDK parses the original XML and
        # drops fields outside each operation's model, as it does in the lab.
        roots = {"ListObjectsV2": "ListBucketResult", "ListObjectVersions": "ListVersionsResult",
                 "ListMultipartUploads": "ListMultipartUploadsResult"}

        def respond(request, event_name, **kwargs):
            operation = event_name.split(".")[-1]
            if operation == "GetBucketVersioning":
                status = "<Status>Enabled</Status>" if api == "ListObjectVersions" else ""
                body = f"<VersioningConfiguration>{status}</VersioningConfiguration>"
            else:
                root = roots[operation]
                scope = echo if operation == api else ""
                body = f'<{root} xmlns="urn:s3">{scope}<IsTruncated>false</IsTruncated></{root}>'
            raw = Mock()
            raw.stream.return_value = [body.encode()]
            return AWSResponse(request.url, 200, {}, raw)

        for api in roots:
            field = "Name" if api == "ListMultipartUploads" else "Bucket"
            valid = f"<Name>test</Name><Bucket>test</Bucket><Prefix>{self.prefix}</Prefix>"
            for echo in (valid, f"<{field}>other</{field}>", "<Bucket>test</Bucket><Name>other</Name>",
                         "<Bucket>test</Bucket><Bucket>test</Bucket>", "<Prefix>x</Prefix><Prefix>y</Prefix>",
                         "<Name>test<Part>other</Part></Name>", "<Prefix/>"):
                with self.subTest(api=api, echo=echo):
                    s3 = boto3.client("s3", region_name="us-east-1", endpoint_url="https://lab.invalid",
                                      aws_access_key_id="test-id", aws_secret_access_key="test-secret")
                    s3.meta.events.register("before-send.s3", respond)
                    with patch.object(boto3, "client", return_value=s3):
                        if echo == valid:
                            self.invoke("delete-prefix", False)
                        else:
                            with self.assertRaisesRegex(SystemExit, "scope mismatch"):
                                self.invoke("delete-prefix", False)

    def sdk_cleanup(self, api, pages, calls, *, single=True, versioning=None, command=None):
        """Exercise botocore decoding and pagination, replacing only HTTP transport."""
        import boto3
        from botocore.awsrequest import AWSResponse

        roots = {"ListObjectsV2": "ListBucketResult", "ListObjectVersions": "ListVersionsResult",
                 "ListMultipartUploads": "ListMultipartUploadsResult"}
        remaining = iter(pages)

        def respond(request, event_name, **kwargs):
            operation = event_name.split(".")[-1]
            calls.append(operation)
            if operation == "GetBucketVersioning":
                status = "<Status>Enabled</Status>" if api == "ListObjectVersions" else ""
                body = versioning if versioning is not None else f"<VersioningConfiguration>{status}</VersioningConfiguration>"
            elif operation in roots:
                empty = "<IsTruncated>false</IsTruncated>"
                fields = next(remaining, empty) if operation == api else empty
                root = roots[operation]
                body = fields if isinstance(fields, bytes) else f'<{root} xmlns="urn:s3">{fields}</{root}>'
            else:
                body = "<DeleteResult/>" if operation == "DeleteObjects" else ""
            raw = Mock()
            raw.stream.return_value = [body if isinstance(body, bytes) else body.encode()]
            return AWSResponse(request.url, 200, {}, raw)

        s3 = boto3.client("s3", region_name="us-east-1", endpoint_url="https://lab.invalid",
                          aws_access_key_id="test-id", aws_secret_access_key="test-secret")
        s3.meta.events.register("before-send.s3", respond)
        if command is None:
            command = "abort-multipart-prefix" if api == "ListMultipartUploads" else "delete-prefix"
        with patch.object(boto3, "client", return_value=s3):
            self.invoke(command, single)

    def test_sdk_rejects_misplaced_listing_fields_before_mutation_and_on_recheck(self):
        end = "<IsTruncated>false</IsTruncated>"
        for api, tag, identity in (
            ("ListObjectsV2", "Contents", ""),
            ("ListObjectVersions", "Version", "<VersionId>v</VersionId>"),
            ("ListObjectVersions", "DeleteMarker", "<VersionId>d</VersionId>"),
            ("ListMultipartUploads", "Upload", "<UploadId>u</UploadId>"),
        ):
            item = f"<{tag}><Key>{self.prefix}visible</Key>{identity}</{tag}>"
            hidden = "<Entries>" + item.replace("visible", "hidden") + "</Entries>"
            for single in (True, False):
                for fields in (hidden + item, item + hidden, hidden, hidden * 2):
                    with self.subTest(tag=tag, single=single, fields=fields):
                        calls = []
                        with self.assertRaisesRegex(SystemExit, "cleanup failed"):
                            self.sdk_cleanup(api, [end + fields], calls, single=single)
                        self.assertFalse({"DeleteObject", "DeleteObjects", "AbortMultipartUpload"} & set(calls))
                if tag != "Upload":
                    calls = []
                    with self.assertRaisesRegex(SystemExit, "verify"):
                        self.sdk_cleanup(api, [end + item, end + hidden], calls, single=single)
                    self.assertEqual(calls.count("DeleteObject" if single else "DeleteObjects"), 1)
                    self.assertIn("ListMultipartUploads", calls)

        for hidden in ("<Key>other</Key>", "<NextContinuationToken>x</NextContinuationToken>",
                       "<Prefix>other/</Prefix>", "<Contents/>", "<CommonPrefixes/>"):
            with self.subTest(hidden=hidden), self.assertRaisesRegex(SystemExit, "verify objects"):
                self.sdk_cleanup("ListObjectsV2", [end, end + f"<Extension>{hidden}</Extension>"], [])
        self.sdk_cleanup("ListObjectsV2", [end + "<Extension><Extra/></Extension>"], [])

    def test_sdk_xml_encoding_errors_keep_confirmed_pages_and_independent_checks(self):
        end = "<IsTruncated>false</IsTruncated>"
        first = ("<IsTruncated>true</IsTruncated><NextContinuationToken>more</NextContinuationToken>"
                 f"<Contents><Key>{self.prefix}key</Key></Contents>")
        for encoding in ("unknown", "UTF-7"):
            xml = f'<?xml version="1.0" encoding="{encoding}"?>'
            for single in (True, False):
                for stage in ("versioning", "first", "next", "verify"):
                    with self.subTest(encoding=encoding, single=single, stage=stage):
                        bad = (xml + "<ListBucketResult>" + end + "</ListBucketResult>").encode()
                        versioning = xml + "<VersioningConfiguration/>" if stage == "versioning" else None
                        pages = {"versioning": [], "first": [bad], "next": [first, bad], "verify": [end, bad]}
                        calls = []
                        with self.assertRaisesRegex(SystemExit, "cleanup failed") as error:
                            self.sdk_cleanup("ListObjectsV2", pages[stage], calls,
                                             single=single, versioning=versioning)
                        self.assertNotIn(encoding, str(error.exception))
                        self.assertEqual(calls.count("DeleteObject" if single else "DeleteObjects"), int(stage == "next"))
                        self.assertEqual(calls[-(3 if single else 2):],
                                         ["ListObjectsV2"] + ["ListMultipartUploads"] * (2 if single else 1))

    def test_sdk_rejects_explicit_errors_in_cleanup_evidence(self):
        end = "<IsTruncated>false</IsTruncated>"
        error = "<Error><Code>AccessDenied</Code><Message>private-detail</Message></Error>"
        for api, tag, identity in (
            ("ListObjectsV2", "Contents", ""),
            ("ListObjectVersions", "Version", "<VersionId>v</VersionId>"),
            ("ListMultipartUploads", "Upload", "<UploadId>u</UploadId>"),
        ):
            item = f"<{tag}><Key>{self.prefix}visible</Key>{identity}</{tag}>"
            for single in (True, False):
                for body in (error + item, item + "<Errors>" + error + "</Errors>"):
                    with self.subTest(api=api, single=single, body=body):
                        calls = []
                        with self.assertRaisesRegex(SystemExit, "cleanup failed") as failure:
                            self.sdk_cleanup(api, [end + body], calls, single=single)
                        self.assertNotIn("private-detail", str(failure.exception))
                        self.assertFalse({"DeleteObject", "DeleteObjects", "AbortMultipartUpload"} & set(calls))
                with self.subTest(api=api, single=single, verify=True):
                    pages = [end + error] if tag == "Upload" else [end, end + error]
                    with self.assertRaisesRegex(SystemExit, "verify"):
                        self.sdk_cleanup(api, pages, [], single=single, command="delete-prefix")

    def test_sdk_rejects_unrequested_listing_filters_before_mutation_and_on_recheck(self):
        end = "<IsTruncated>false</IsTruncated>"
        for api, tag, identity, field in (
            ("ListObjectsV2", "Contents", "", "Delimiter"),
            ("ListObjectsV2", "Contents", "", "StartAfter"),
            ("ListObjectsV2", "Contents", "", "Marker"),
            ("ListObjectsV2", "Contents", "", "NextMarker"),
            ("ListObjectVersions", "Version", "<VersionId>v</VersionId>", "Delimiter"),
            ("ListMultipartUploads", "Upload", "<UploadId>u</UploadId>", "Delimiter"),
        ):
            item = f"<{tag}><Key>{self.prefix}visible</Key>{identity}</{tag}>"
            empty = f"<{field}/>"
            value = f"<{field}>/</{field}>"
            duplicate = value + f"<{field}>.</{field}>"
            for encoding in ("", "<EncodingType>url</EncodingType>"):
                header = end + encoding
                for fields in (duplicate, empty * 2, value, f"<Extension>{empty}</Extension>"):
                    with self.subTest(api=api, encoding=encoding, fields=fields):
                        calls = []
                        with self.assertRaisesRegex(SystemExit, "cleanup failed"):
                            self.sdk_cleanup(api, [header + fields + item], calls)
                        self.assertFalse({"DeleteObject", "DeleteObjects", "AbortMultipartUpload"} & set(calls))
                with self.subTest(api=api, encoding=encoding, field=field, verify=True):
                    pages = [header + duplicate] if tag == "Upload" else [end, header + duplicate]
                    with self.assertRaisesRegex(SystemExit, "verify"):
                        self.sdk_cleanup(api, pages, [], single=False, command="delete-prefix")
                    calls = []
                    self.sdk_cleanup(api, [header + empty + item], calls)
                    self.assertIn("AbortMultipartUpload" if tag == "Upload" else "DeleteObject", calls)

    def test_sdk_rejects_duplicate_mutation_identities_before_applying_a_page(self):
        end = "<IsTruncated>false</IsTruncated>"
        for api, left, right, identifier in (
            ("ListObjectsV2", "Contents", "Contents", ""),
            ("ListObjectVersions", "Version", "Version", "VersionId"),
            ("ListObjectVersions", "Version", "DeleteMarker", "VersionId"),
            ("ListObjectVersions", "DeleteMarker", "DeleteMarker", "VersionId"),
            ("ListMultipartUploads", "Upload", "Upload", "UploadId"),
        ):
            def entry(tag, key, value):
                identity = f"<{identifier}>{value}</{identifier}>" if identifier else ""
                return f"<{tag}><Key>{self.prefix}{key}</Key>{identity}</{tag}>"

            a = entry(left, "object", "null")
            b = entry(right, "object", "null")
            distinct = entry(right, "object" if identifier else "different", "v2")
            for single in (True, False):
                for fields in (a + b, b + a):
                    with self.subTest(api=api, single=single, fields=fields):
                        calls = []
                        with self.assertRaisesRegex(SystemExit, "cleanup failed"):
                            self.sdk_cleanup(api, [end + distinct + fields], calls, single=single)
                        self.assertFalse({"DeleteObject", "DeleteObjects", "AbortMultipartUpload"} & set(calls))
                calls = []
                self.sdk_cleanup(api, [end + a + distinct], calls, single=single)
                if identifier == "UploadId":
                    self.assertEqual(calls.count("AbortMultipartUpload"), 2)
                else:
                    self.assertEqual(calls.count("DeleteObject" if single else "DeleteObjects"), 2 if single else 1)

    def test_sdk_rejects_ambiguous_identity_before_mutating_any_entry(self):
        for api, entry, identifier in (("ListObjectsV2", "Contents", None),
                                       ("ListObjectVersions", "Version", "VersionId"),
                                       ("ListObjectVersions", "DeleteMarker", "VersionId"),
                                       ("ListMultipartUploads", "Upload", "UploadId")):
            fields = {"Key": self.prefix + self.key}
            if identifier:
                fields[identifier] = "first"
            valid = "".join(f"<{k}>{v}</{k}>" for k, v in fields.items())
            earlier = f"<{entry}>{valid}</{entry}>"
            calls = []
            self.sdk_cleanup(api, ["<IsTruncated>false</IsTruncated>" + earlier], calls,
                             single=entry != "DeleteMarker")
            mutation = {"Upload": "AbortMultipartUpload", "DeleteMarker": "DeleteObjects"}
            self.assertEqual(calls.count(mutation.get(entry, "DeleteObject")), 1)
            for field in fields:
                for fragment in ("<extra/>more", f"</{field}><{field}>second"):
                    with self.subTest(entry=entry, field=field, fragment=fragment):
                        invalid = valid.replace(f"</{field}>", fragment + f"</{field}>")
                        page = f"<IsTruncated>false</IsTruncated>{earlier}<{entry}>{invalid}</{entry}>"
                        calls = []
                        with self.assertRaisesRegex(SystemExit, "cleanup failed"):
                            self.sdk_cleanup(api, [page], calls, single=entry != "DeleteMarker")
                        self.assertFalse({"DeleteObject", "DeleteObjects", "AbortMultipartUpload"} & set(calls))
                        self.assertEqual(calls.count(api), 2)

    def test_sdk_requires_lossless_key_decoding_for_the_entire_page(self):
        header = "<EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>"
        for api, tag, identifier in (
            ("ListObjectsV2", "Contents", ""),
            ("ListObjectVersions", "Version", "<VersionId>null</VersionId>"),
            ("ListObjectVersions", "DeleteMarker", "<VersionId>v</VersionId>"),
            ("ListMultipartUploads", "Upload", "<UploadId>id</UploadId>"),
        ):
            def entry(key):
                return f"<{tag}><Key>{self.prefix}{key}</Key>{identifier}</{tag}>"

            for key in ("x%FF", "%c0%af", "%", "%0", "%GG"):
                with self.subTest(tag=tag, key=key):
                    calls = []
                    page = header + entry("ok") + entry(key)
                    with self.assertRaisesRegex(SystemExit, "cleanup failed"):
                        self.sdk_cleanup(api, [page], calls, single=tag != "DeleteMarker")
                    self.assertFalse({"DeleteObject", "DeleteObjects", "AbortMultipartUpload"} & set(calls))
                    self.assertEqual(calls.count(api), 2)
            # The SDK does not URL-decode MPU listings. Never abort a literal
            # percent-encoded key when the page advertises another identity.
            if tag == "Upload":
                with self.assertRaisesRegex(SystemExit, "cleanup failed"):
                    self.sdk_cleanup(api, [header + entry("x%20y")], [])
            else:
                # Botocore interprets a raw plus as a space.
                with self.assertRaisesRegex(SystemExit, "cleanup failed"):
                    self.sdk_cleanup(api, [header + entry("a+b")], [])
                calls = []
                self.sdk_cleanup(api, [header + entry("x%EF%BF%BD") + entry("%25FF%2B%20")], calls)
                self.assertEqual(calls.count("DeleteObject"), 2)
            calls = []
            self.sdk_cleanup(api, ["<IsTruncated>false</IsTruncated>" + entry("x%FF")], calls)
            self.assertIn("AbortMultipartUpload" if tag == "Upload" else "DeleteObject", calls)

    def test_sdk_rejects_ambiguous_encoding_and_lossy_cursor_before_deletion(self):
        valid = f"<Version><Key>{self.prefix}a</Key><VersionId>v</VersionId></Version>"
        for header in ("<EncodingType>other</EncodingType><IsTruncated>false</IsTruncated>",
                       "<EncodingType>url</EncodingType><IsTruncated>true</IsTruncated>"
                       "<NextKeyMarker>x%ff</NextKeyMarker>"):
            with self.subTest(header=header):
                calls = []
                with self.assertRaisesRegex(SystemExit, "cleanup failed"):
                    self.sdk_cleanup("ListObjectVersions", [header + valid], calls)
                self.assertNotIn("DeleteObject", calls)

    def test_sdk_requires_decimal_key_count_before_delete_and_on_recheck(self):
        end = "<IsTruncated>false</IsTruncated>"
        item = f"<Contents><Key>{self.prefix}key</Key></Contents>"
        for single in (True, False):
            for count in ("0_1", "１", "1 ", "2"):
                with self.subTest(single=single, count=count):
                    calls = []
                    with self.assertRaisesRegex(SystemExit, "list objects"):
                        self.sdk_cleanup("ListObjectsV2", [end + f"<KeyCount>{count}</KeyCount>" + item],
                                         calls, single=single)
                    self.assertFalse({"DeleteObject", "DeleteObjects"} & set(calls))
                    self.assertIn("ListMultipartUploads", calls)

            for count in ("0_0", "０", "0 ", "1", "0"):
                with self.subTest(single=single, verify=count):
                    calls = []
                    pages = [end + "<KeyCount>1</KeyCount>" + item, end + f"<KeyCount>{count}</KeyCount>"]
                    if count == "0":
                        self.sdk_cleanup("ListObjectsV2", pages, calls, single=single)
                    else:
                        with self.assertRaisesRegex(SystemExit, "verify objects"):
                            self.sdk_cleanup("ListObjectsV2", pages, calls, single=single)
                    self.assertEqual(calls.count("DeleteObject" if single else "DeleteObjects"), 1)
                    self.assertIn("ListMultipartUploads", calls)

    def test_sdk_listing_capacity_must_support_the_requested_empty_check(self):
        end = "<IsTruncated>false</IsTruncated>"
        for api in ("ListObjectsV2", "ListObjectVersions"):
            for limit in (0, -1, 2, 1):
                with self.subTest(api=api, limit=limit):
                    pages = [end + "<MaxKeys>1000</MaxKeys>", end + f"<MaxKeys>{limit}</MaxKeys>"]
                    calls = []
                    if limit == 1:
                        self.sdk_cleanup(api, pages, calls)
                    else:
                        with self.assertRaisesRegex(SystemExit, "verify"):
                            self.sdk_cleanup(api, pages, calls)
                    self.assertIn("ListMultipartUploads", calls)
            with self.assertRaisesRegex(SystemExit, "verify"):
                self.sdk_cleanup(api, [end, end + "<MaxKeys>1</MaxKeys><MaxKeys>0</MaxKeys>"], [])
        for limit in (0, 2, True):
            with self.subTest(uploads=limit):
                s3 = self.service()
                s3.list_multipart_uploads.side_effect = [dict(self.empty, MaxUploads=limit), self.empty]
                with self.assertRaisesRegex(SystemExit, "verify uploads"):
                    self.run_helper("delete-prefix", s3)
                self.assertEqual(s3.list_multipart_uploads.call_count, 2)

    def test_sdk_listing_capacity_bounds_the_whole_page_before_mutation(self):
        for api, tags, mutation in (
            ("ListObjectsV2", ("Contents", "Contents"), "DeleteObjects"),
            ("ListObjectVersions", ("Version", "Version"), "DeleteObject"),
            ("ListObjectVersions", ("Version", "DeleteMarker"), "DeleteObject"),
            ("ListObjectVersions", ("DeleteMarker", "Version"), "DeleteObjects"),
            ("ListMultipartUploads", ("Upload", "Upload"), "AbortMultipartUpload"),
        ):
            def entry(tag, key):
                identifier = {"Contents": "", "Upload": "<UploadId>u</UploadId>"}.get(tag, "<VersionId>v</VersionId>")
                return f"<{tag}><Key>{self.prefix}{key}</Key>{identifier}</{tag}>"

            limit = "MaxUploads" if api == "ListMultipartUploads" else "MaxKeys"
            cursor = "NextContinuationToken" if api == "ListObjectsV2" else "NextKeyMarker"
            first = (f"<IsTruncated>true</IsTruncated><{cursor}>{self.prefix}a</{cursor}>"
                     + entry(tags[0], "a"))
            entries = entry(tags[0], "b") + entry(tags[1], "c")
            single = mutation != "DeleteObjects"
            for previous in ([], [first]):
                with self.subTest(api=api, tags=tags, previous=bool(previous)):
                    calls = []
                    bad = f"<IsTruncated>false</IsTruncated><{limit}>1</{limit}>" + entries
                    with self.assertRaisesRegex(SystemExit, "capacity"):
                        self.sdk_cleanup(api, [*previous, bad], calls, single=single)
                    self.assertEqual(calls.count(mutation), len(previous))
                    self.assertEqual(calls.count(api), len(previous) + 2)
                    self.assertIn("ListMultipartUploads", calls)

            calls = []
            full = f"<IsTruncated>false</IsTruncated><{limit}>2</{limit}>" + entries
            self.sdk_cleanup(api, [full], calls, single=single)
            self.assertEqual(calls.count(mutation), 2 if single else 1)

    def test_sdk_checks_pagination_before_mutation_and_on_empty_verification(self):
        end = "<IsTruncated>false</IsTruncated>"
        more = "<IsTruncated>true</IsTruncated>"
        for api, tag, identifier, marker in (
            ("ListObjectsV2", "Contents", "", "NextContinuationToken"),
            ("ListObjectVersions", "Version", "<VersionId>v</VersionId>", "NextKeyMarker"),
            ("ListMultipartUploads", "Upload", "<UploadId>u</UploadId>", "NextKeyMarker"),
        ):
            item = f"<{tag}><Key>{self.prefix}key</Key>{identifier}</{tag}>"
            cursor = f"<{marker}>{self.prefix}key</{marker}>"
            invalid = [end + cursor, more, end + "<NextUploadIdMarker>orphan</NextUploadIdMarker>"]
            if marker == "NextKeyMarker":
                invalid.append(more + "<NextKeyMarker>ci/other/key</NextKeyMarker>")
            for bad in invalid:
                for previous in ([], [more + cursor + item]):
                    with self.subTest(api=api, bad=bad, previous=bool(previous)):
                        calls = []
                        with self.assertRaisesRegex(SystemExit, "cleanup failed"):
                            self.sdk_cleanup(api, [*previous, bad + item], calls, single=tag != "Version")
                        mutations = {"DeleteObject", "DeleteObjects", "AbortMultipartUpload"}
                        self.assertEqual(sum(op in mutations for op in calls), len(previous))
                        self.assertEqual(calls.count(api), len(previous) + 2)
            if tag != "Upload":
                with self.subTest(verify=api), self.assertRaisesRegex(SystemExit, "verify"):
                    self.sdk_cleanup(api, [end, end + cursor], [])
            calls = []
            self.sdk_cleanup(api, [more + cursor + item, end + f"<{marker}/>"], calls)
            self.assertEqual(calls.count(api), 3)

    def test_sdk_continuation_echo_must_match_the_requested_page(self):
        for api, tag, extra, name in (
            ("ListObjectsV2", "Contents", "", "ContinuationToken"),
            ("ListObjectVersions", "Version", "<VersionId>v</VersionId>", "KeyMarker"),
            ("ListMultipartUploads", "Upload", "<UploadId>u</UploadId>", "KeyMarker"),
        ):
            key = self.prefix + "first"
            cursor = "opaque%2Ftoken" if name == "ContinuationToken" else key
            first = (f"<IsTruncated>true</IsTruncated><Next{name}>{cursor}</Next{name}>"
                     f"<{tag}><Key>{key}</Key>{extra}</{tag}>")
            for echo in (cursor, self.prefix + "elsewhere"):
                with self.subTest(api=api, echo=echo):
                    second = (f"<IsTruncated>false</IsTruncated><{name}>{echo}</{name}>"
                              f"<{tag}><Key>{self.prefix}last</Key>{extra}</{tag}>")
                    calls = []
                    if echo == cursor:
                        self.sdk_cleanup(api, [first, second], calls)
                    else:
                        with self.assertRaisesRegex(SystemExit, "cleanup failed"):
                            self.sdk_cleanup(api, [first, second], calls)
                    self.assertEqual(sum(op in ("DeleteObject", "AbortMultipartUpload") for op in calls),
                                     2 if echo == cursor else 1)

    def test_final_upload_check_rejects_orphan_cursor_and_keeps_checking_exact_keys(self):
        for field in ("NextKeyMarker", "NextUploadIdMarker"):
            with self.subTest(field=field):
                s3 = self.service()
                s3.list_multipart_uploads.side_effect = [dict(self.empty, **{field: self.prefix}), self.empty]
                with self.assertRaisesRegex(SystemExit, "verify uploads"):
                    self.run_helper("delete-prefix", s3)
                self.assertEqual(s3.list_multipart_uploads.call_count, 2)

    def test_sdk_url_decoding_failure_preserves_previous_page_and_rechecks(self):
        encoding = "<EncodingType>url</EncodingType>"
        for entry in ("Contents", "Version", "DeleteMarker"):
            versioned = entry != "Contents"
            api = "ListObjectVersions" if versioned else "ListObjectsV2"
            marker = (f"<NextKeyMarker>{self.prefix}a</NextKeyMarker><NextVersionIdMarker>v1</NextVersionIdMarker>"
                      if versioned else "<NextContinuationToken>more</NextContinuationToken>")
            version = "<VersionId>v1</VersionId>" if versioned else ""
            first = (f"{encoding}<IsTruncated>true</IsTruncated><{entry}><Key>{self.prefix}a%20b</Key>"
                     f"{version}</{entry}>{marker}")
            duplicate = f"<Key>{self.prefix}a</Key><Key>{self.prefix}b</Key>"
            for fields in ("<Size>7</Size>", duplicate):
                bad = f"{encoding}<IsTruncated>false</IsTruncated><{entry}>{version}{fields}</{entry}>"
                for single in (True, False):
                    for pages in ([bad], [first, bad]):
                        with self.subTest(entry=entry, fields=fields, single=single, pages=len(pages)):
                            calls = []
                            with self.assertRaisesRegex(SystemExit, "cleanup failed"):
                                self.sdk_cleanup(api, pages, calls, single=single)
                            self.assertEqual(calls.count("DeleteObject" if single else "DeleteObjects"), len(pages) - 1)
                            self.assertEqual(calls.count(api), len(pages) + 1)
                            self.assertEqual(calls[-(3 if single else 2):],
                                             ["ListObjectsV2"] + ["ListMultipartUploads"] * (2 if single else 1))

        for field in ("Prefix", "Delimiter"):
            calls = []
            bad = encoding + "<IsTruncated>false</IsTruncated>" + f"<{field}>a</{field}>" * 2
            with self.subTest(field=field), self.assertRaisesRegex(SystemExit, "verify objects"):
                self.sdk_cleanup("ListObjectsV2", ["<IsTruncated>false</IsTruncated>", bad], calls)
            self.assertEqual(calls[-2:], ["ListMultipartUploads", "ListMultipartUploads"])

    def test_versioning_response_must_confirm_bucket_mode_before_mutation(self):
        end = "<IsTruncated>false</IsTruncated>"
        page = end + f"<Contents><Key>{self.prefix}key</Key></Contents>"
        enabled = "<Status>Enabled</Status>"
        malformed = ("Enabled", f"<VersioningConfiguration>{enabled}</VersioningConfiguration>",
                     "<Status>other</Status>", "<Status/>", "<MfaDelete>Disabled</MfaDelete>",
                     enabled * 2, "text" + enabled, enabled + "text",
                     enabled + "<Error><Code>InternalError</Code></Error>")
        bodies = ["", "<html/>", '<VersioningConfiguration Status="Enabled"/>']
        bodies.extend(f"<VersioningConfiguration>{inner}</VersioningConfiguration>" for inner in malformed)
        for body in bodies:
            with self.subTest(body=body):
                calls = []
                with self.assertRaisesRegex(SystemExit, "list objects"):
                    self.sdk_cleanup("ListObjectsV2", [page], calls, versioning=body)
                self.assertEqual(calls, ["GetBucketVersioning", "ListObjectsV2",
                                         "ListMultipartUploads", "ListMultipartUploads"])

        for inner in (" ", enabled, "<MfaDelete>Disabled</MfaDelete><Status>Suspended</Status>"):
            with self.subTest(valid=inner):
                body = f'<VersioningConfiguration xmlns="urn:s3">{inner}</VersioningConfiguration>'
                calls = []
                self.sdk_cleanup("ListObjectsV2", [], calls, versioning=body)
                self.assertEqual(calls.count("ListObjectVersions"), 2 if inner.strip() else 0)

    def test_cleanup_rejects_wrong_scope_on_initial_and_verification_pages(self):
        for api, bucket_field in (("list_objects_v2", "Name"), ("list_object_versions", "Name"),
                                  ("list_multipart_uploads", "Bucket")):
            for mismatch in ({bucket_field: "other"}, {"Prefix": self.prefix + "elsewhere/"},
                             {"Prefix": [self.prefix, "other/"]}):
                for verify in (False, True):
                    with self.subTest(api=api, mismatch=mismatch, verify=verify):
                        s3 = self.service()
                        if api == "list_object_versions":
                            s3.get_bucket_versioning.return_value = {"Status": "Enabled"}
                        uploads = api == "list_multipart_uploads"
                        method = getattr(s3, api)
                        bad = dict(self.empty, **mismatch)
                        if uploads and verify and isinstance(bad.get("Prefix"), str):
                            # A broad run-prefix echo does not confirm an exact-key query.
                            bad["Prefix"] = self.prefix
                        method.side_effect = [self.empty, bad] if verify else [bad, self.empty]
                        command = "abort-multipart-prefix" if uploads and not verify else "delete-prefix"
                        with self.assertRaisesRegex(SystemExit, "cleanup failed"):
                            self.run_helper(command, s3)

    def test_scope_is_checked_before_mutation_even_when_entry_key_matches(self):
        s3 = self.service()
        item = {"Key": self.prefix + self.key}
        s3.list_objects_v2.side_effect = [
            dict(self.empty, Name="other", Prefix=self.prefix, Contents=[item]), self.empty,
        ]
        with self.assertRaisesRegex(SystemExit, "cleanup failed"):
            self.run_helper("delete-prefix", s3)
        s3.delete_object.assert_not_called()

    def test_bulk_cleanup_rechecks_objects_and_uploads_even_without_contract_keys(self):
        for leftover in ("object", "upload", "none"):
            with self.subTest(leftover=leftover):
                s3 = self.service()
                item = {"Key": self.prefix + "left.bin"}
                page = dict(self.empty, Name="test", Prefix=self.prefix, Contents=[item])
                s3.list_objects_v2.side_effect = [page, page if leftover == "object" else self.empty]
                s3.delete_objects.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}
                if leftover == "upload":
                    s3.list_multipart_uploads.return_value = dict(self.empty, Uploads=[dict(item, UploadId="late")])
                if leftover == "none":
                    self.run_helper("delete-prefix", s3, single=False)
                else:
                    with self.assertRaisesRegex(SystemExit, "still contains"):
                        self.run_helper("delete-prefix", s3, single=False)
                self.assertEqual(s3.list_objects_v2.call_args.kwargs["MaxKeys"], 1)
                s3.list_multipart_uploads.assert_called_once_with(Bucket="test", Prefix=self.prefix, MaxUploads=1)

    def test_sdk_parse_errors_keep_confirmed_pages_and_independent_upload_keys(self):
        confirmed = {"Key": self.prefix + "source", "UploadId": "earlier"}
        hidden = {"Key": self.prefix + self.key, "UploadId": "hidden"}
        first = dict(IsTruncated=True, Uploads=[confirmed], NextKeyMarker=confirmed["Key"],
                     NextUploadIdMarker=confirmed["UploadId"])
        for error in (ValueError("private timestamp"), ParserError("private XML"), LookupError("private codec")):
            for previous in ([], [first]):
                with self.subTest(error=type(error), earlier=bool(previous)):
                    s3 = self.service()
                    s3.list_multipart_uploads.side_effect = [
                        *previous, error, dict(self.empty, Bucket="test", Prefix=hidden["Key"], Uploads=[hidden]),
                    ]
                    with self.assertRaisesRegex(SystemExit, "cleanup failed") as failure:
                        self.run_helper("abort-multipart-prefix", s3)
                    self.assertNotIn("private", str(failure.exception))
                    self.assertEqual([c.kwargs["UploadId"] for c in s3.abort_multipart_upload.call_args_list],
                                     ["earlier", "hidden"] if previous else ["hidden"])

    def test_unconfirmed_listing_never_proves_cleanup(self):
        for bad in ({}, {"ResponseMetadata": {"HTTPStatusCode": 200}}, {"IsTruncated": "false"},
                    {"IsTruncated": True}, {"IsTruncated": False, "KeyCount": 1}):
            for stage in ("list", "verify", "upload"):
                with self.subTest(bad=bad, stage=stage):
                    s3 = self.service()
                    s3.list_objects_v2.side_effect = [bad if stage == "list" else self.empty,
                                                      bad if stage == "verify" else self.empty]
                    s3.list_multipart_uploads.side_effect = [bad if stage == "upload" else self.empty,
                                                            self.empty]
                    with self.assertRaisesRegex(SystemExit, "cleanup failed"):
                        self.run_helper("delete-prefix", s3)
                    self.assertEqual(s3.list_multipart_uploads.call_count, 2)

    def test_invalid_upload_page_does_not_block_hidden_key(self):
        for invalid in ({}, {"IsTruncated": False, "Uploads": [{}]}):
            s3 = self.service()
            hidden = {"Key": self.prefix + self.key, "UploadId": "hidden"}
            s3.list_multipart_uploads.side_effect = [invalid, dict(self.empty, Uploads=[hidden])]
            with self.assertRaisesRegex(SystemExit, "cleanup failed"):
                self.run_helper("abort-multipart-prefix", s3)
            s3.abort_multipart_upload.assert_called_once_with(Bucket="test", **hidden)

    def test_versions_and_markers_are_deleted_by_id_and_rechecked(self):
        key = self.prefix + "objects/published.bin.rename limit destination %?# 中文.bin"
        versions = [{"Key": key, "VersionId": value} for value in ("v2", "null")]
        marker = {"Key": key, "VersionId": "removed"}
        for status in ("Enabled", "Suspended"):
            for single in (True, False):
                with self.subTest(status=status, single=single):
                    s3 = self.service()
                    s3.get_bucket_versioning.return_value = {"Status": status}
                    s3.list_object_versions.side_effect = [
                        dict(IsTruncated=True, Versions=versions[:1], NextKeyMarker=key,
                             NextVersionIdMarker="v2"),
                        dict(self.empty, Versions=versions[1:], DeleteMarkers=[marker]),
                        dict(self.empty, DeleteMarkers=[marker]), self.empty, self.empty,
                    ]
                    with self.assertRaisesRegex(SystemExit, "still contains"):
                        self.run_helper("delete-prefix", s3, single=single)
                    self.assertEqual(s3.list_object_versions.call_args_list[1].kwargs["VersionIdMarker"], "v2")
                    self.run_helper("delete-prefix", s3, single=single)
                    if single:
                        objects = [dict(Key=c.kwargs["Key"], VersionId=c.kwargs["VersionId"])
                                   for c in s3.delete_object.call_args_list]
                    else:
                        objects = [obj for c in s3.delete_objects.call_args_list for obj in c.kwargs["Delete"]["Objects"]]
                    self.assertCountEqual(objects, versions + [marker])

    def test_bad_continuation_scope_keeps_the_confirmed_page_and_checks_other_prefixes(self):
        s3 = self.service()
        key = self.prefix + self.key
        first = {"Key": key, "UploadId": "first"}
        second = dict(first, UploadId="second")
        s3.list_multipart_uploads.side_effect = [
            dict(IsTruncated=True, Prefix=self.prefix, Uploads=[first], NextKeyMarker=key),
            dict(self.empty, Prefix="ci/other/", Uploads=[second]),
            dict(self.empty, Prefix=key),
        ]
        with self.assertRaisesRegex(SystemExit, "scope mismatch"):
            self.run_helper("abort-multipart-prefix", s3)
        s3.abort_multipart_upload.assert_called_once_with(Bucket="test", **first)
        self.assertEqual(s3.list_multipart_uploads.call_args.kwargs["Prefix"], key)

    def test_version_delete_failure_and_concurrent_publish_are_reconciled_on_retry(self):
        s3 = self.service()
        s3.get_bucket_versioning.return_value = {"Status": "Enabled"}
        key = self.prefix + self.key
        old, current, new = ({"Key": key, "VersionId": v} for v in ("old", "current", "new"))
        s3.list_object_versions.side_effect = [
            dict(self.empty, Versions=[current, old]),
            dict(self.empty, Versions=[new]),
            dict(self.empty, Versions=[new, current]),
            self.empty,
        ]
        s3.delete_object.side_effect = [ServiceError("denied"), {}, {}, {}]
        with self.assertRaisesRegex(SystemExit, "delete object.*still contains"):
            self.run_helper("delete-prefix", s3)
        self.run_helper("delete-prefix", s3)
        self.assertEqual([c.kwargs["VersionId"] for c in s3.delete_object.call_args_list],
                         ["current", "old", "new", "current"])

    def test_page_cursor_is_consumed_before_deleting_its_version(self):
        s3 = self.service()
        s3.get_bucket_versioning.return_value = {"Status": "Enabled"}
        key = self.prefix + self.key
        first = {"Key": key, "VersionId": "v2"}
        second = {"Key": key, "VersionId": "v1"}

        def versions(**kwargs):
            if "MaxKeys" in kwargs:
                return self.empty
            if "KeyMarker" in kwargs:
                self.assertFalse(s3.delete_object.called)
                return dict(self.empty, Versions=[second])
            return dict(IsTruncated=True, Versions=[first], NextKeyMarker=key, NextVersionIdMarker="v2")

        s3.list_object_versions.side_effect = versions
        self.run_helper("delete-prefix", s3)
        self.assertEqual([c.kwargs["VersionId"] for c in s3.delete_object.call_args_list], ["v2", "v1"])

    def test_version_scope_and_identity_are_checked_before_deleting_a_page(self):
        for item in ({"Key": self.prefix + "x"}, {"Key": "unrelated", "VersionId": "id"}):
            s3 = self.service()
            s3.get_bucket_versioning.return_value = {"Status": "Suspended"}
            s3.list_object_versions.side_effect = [
                dict(self.empty, Versions=[{"Key": self.prefix + self.key, "VersionId": "ok"}],
                     DeleteMarkers=[item]), self.empty,
            ]
            with self.assertRaises(SystemExit):
                self.run_helper("delete-prefix", s3)
            s3.delete_object.assert_not_called()

    def test_exact_key_finds_hidden_upload_and_reports_failed_cleanup(self):
        s3 = self.service()
        upload = {"Key": self.prefix + self.key, "UploadId": "unfinished"}
        s3.list_multipart_uploads.side_effect = lambda **args: (
            dict(self.empty, Uploads=[upload]) if args["Prefix"] == upload["Key"] else self.empty
        )
        self.run_helper("abort-multipart-prefix", s3)
        s3.abort_multipart_upload.assert_called_once_with(Bucket="test", **upload)
        with self.assertRaisesRegex(SystemExit, "still contains multipart uploads"):
            self.run_helper("delete-prefix", s3)

    def test_abort_failures_do_not_block_later_uploads_pages_or_hidden_keys(self):
        bad = {"Key": self.prefix + "source", "UploadId": "bad"}
        good = dict(bad, UploadId="good")
        hidden = {"Key": self.prefix + self.key, "UploadId": "hidden"}
        for failure in ("abort", "list", "both"):
            with self.subTest(failure=failure):
                s3 = self.service()
                s3.list_multipart_uploads.side_effect = [
                    {"Uploads": [bad, good], "IsTruncated": True,
                     "NextKeyMarker": good["Key"], "NextUploadIdMarker": "good"},
                    TimeoutError() if failure != "abort" else dict(self.empty, Uploads=[dict(good, UploadId="next")]),
                    dict(self.empty, Uploads=[hidden]),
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
        s3 = self.service()
        objects = [{"Key": self.prefix + key} for key in ("bad", "good")]
        s3.list_objects_v2.side_effect = [dict(self.empty, Contents=objects), dict(self.empty, Contents=objects[:1])]
        s3.delete_object.side_effect = [ServiceError("denied"), {}]
        s3.list_multipart_uploads.side_effect = [TimeoutError(), self.empty]
        with self.assertRaisesRegex(SystemExit, "failed"):
            self.run_helper("delete-prefix", s3)
        self.assertEqual([call.kwargs["Key"] for call in s3.delete_object.call_args_list],
                         [obj["Key"] for obj in objects])
        self.assertEqual([call.kwargs["Prefix"] for call in s3.list_multipart_uploads.call_args_list],
                         [self.prefix, self.prefix + self.key])

    def test_listing_page_budget_is_per_prefix_and_never_claims_partial_success(self):
        for pages in (1024, 1025):
            with self.subTest(pages=pages):
                s3 = self.service()
                hidden = {"Key": self.prefix + self.key, "UploadId": "hidden"}
                last = {"Key": self.prefix + "last", "UploadId": "last"}
                count = 0

                def listing(**request):
                    nonlocal count
                    if request["Prefix"] == hidden["Key"]:
                        return dict(self.empty, Uploads=[hidden])
                    count += 1
                    if count == pages:
                        return self.empty
                    return dict(IsTruncated=True, NextKeyMarker=self.prefix + str(count),
                                Uploads=[last] if count == 1024 else [])

                s3.list_multipart_uploads.side_effect = listing
                if pages == 1024:
                    self.run_helper("abort-multipart-prefix", s3)
                else:
                    with self.assertRaisesRegex(SystemExit, "page limit"):
                        self.run_helper("abort-multipart-prefix", s3)
                self.assertEqual(count, 1024)
                s3.abort_multipart_upload.assert_called_once_with(Bucket="test", **hidden)
                if pages > count:
                    s3.list_multipart_uploads.side_effect = [dict(self.empty, Uploads=[last]), self.empty]
                    self.run_helper("abort-multipart-prefix", s3)
                    s3.abort_multipart_upload.assert_called_with(Bucket="test", **last)

    def test_stuck_pagination_fails_without_blocking_the_next_prefix(self):
        s3 = self.service()
        stuck = {"IsTruncated": True, "NextKeyMarker": self.prefix + "same"}
        other = dict(stuck, NextKeyMarker=self.prefix + "another")
        hidden = {"Key": self.prefix + self.key, "UploadId": "hidden"}
        s3.list_multipart_uploads.side_effect = [stuck, other, stuck, dict(self.empty, Uploads=[hidden])]
        with self.assertRaisesRegex(SystemExit, "did not advance"):
            self.run_helper("abort-multipart-prefix", s3)
        s3.abort_multipart_upload.assert_called_once_with(Bucket="test", **hidden)

    def test_bulk_errors_do_not_hide_later_pages_or_allow_false_success(self):
        s3 = self.service()
        s3.list_objects_v2.side_effect = [
            {"Contents": [{"Key": self.prefix + "first"}], "IsTruncated": True, "NextContinuationToken": "next"},
            dict(self.empty, Contents=[{"Key": self.prefix + "second"}]), self.empty,
        ]
        s3.delete_objects.side_effect = [{"Errors": [{"Code": "AccessDenied"}]}, {}]
        with self.assertRaisesRegex(SystemExit, "bulk deletion reported object errors"):
            self.run_helper("delete-prefix", s3, single=False)
        self.assertEqual(s3.delete_objects.call_count, 2)

    def test_mixed_page_is_rejected_before_any_object_deletion(self):
        for single in (True, False):
            with self.subTest(single=single):
                s3 = self.service()
                s3.list_objects_v2.side_effect = [
                    {"IsTruncated": False, "Contents": [{"Key": self.prefix + self.key}, {"Key": f"ci/{RUN}-other/keep"}]},
                    self.empty,
                ]
                with self.assertRaisesRegex(SystemExit, "outside the requested scope"):
                    self.run_helper("delete-prefix", s3, single=single)
                s3.delete_object.assert_not_called()
                s3.delete_objects.assert_not_called()
                self.assertEqual(s3.list_objects_v2.call_count, 2)
                self.assertEqual(s3.list_multipart_uploads.call_count, 2 if single else 1)

    def test_reject_entire_mixed_upload_page_and_continue_independent_keys(self):
        owned = {"Key": self.prefix + "owned", "UploadId": "owned"}
        foreign = {"Key": f"ci/{RUN}-other/keep", "UploadId": "foreign"}
        hidden = {"Key": self.prefix + self.key, "UploadId": "hidden"}
        for items in ([owned, foreign], [foreign, owned], [foreign, foreign]):
            with self.subTest(items=items):
                s3 = self.service()
                s3.list_multipart_uploads.side_effect = [
                    dict(self.empty, Uploads=items), dict(self.empty, Uploads=[hidden]),
                ]
                with self.assertRaisesRegex(SystemExit, "outside the requested scope"):
                    self.run_helper("abort-multipart-prefix", s3)
                s3.abort_multipart_upload.assert_called_once_with(Bucket="test", **hidden)
                self.assertEqual(s3.list_multipart_uploads.call_args.kwargs["Prefix"], hidden["Key"])


if __name__ == "__main__":
    unittest.main()
