#!/usr/bin/env python3
"""Static safety and wiring contract for the real NFSv4.0 gate."""

import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class Nfs40ContractTest(unittest.TestCase):
    def test_retries_preserve_original_mount_receipt(self):
        with tempfile.TemporaryDirectory() as root:
            receipt = Path(root) / "nfs40.mount"
            for target, status in (("first", 0), ("first", 0), ("other", 1)):
                result = subprocess.run(
                    ["bash", "-ec", 'source tests/lab/common.sh; record_nfs40_mount "$1" "$2"',
                     "_", str(receipt), target], cwd=ROOT, capture_output=True, check=False,
                )
                self.assertEqual(result.returncode, status, result.stderr)
                self.assertEqual(receipt.read_text(), "first\n")
                self.assertEqual(list(Path(root).iterdir()), [receipt])

    def test_runner_selects_exact_v40_and_isolates_the_run(self):
        runner = (ROOT / "tests/lab/run-nfs40-contract.sh").read_text()
        self.assertIn("validate_run_id", runner)
        self.assertIn("version=4.0", runner)
        self.assertNotIn("version=4,", runner)
        self.assertIn('run_root="data-mover-ci/$run_id"', runner)
        self.assertIn("--dialect nfs40", runner)
        self.assertNotIn("--expect-setacl-unsupported", runner)

    def test_successful_acl_writes_require_read_back_on_both_seams(self):
        contract = (ROOT / "tests/lab/tools/nfs3_contract.rs").read_text()
        self.assertIn("assert_acl_round_trip(&acl, &read_back)?", contract)
        self.assertIn("let fresh = connect_nfs(source_url, false).await?", contract)
        self.assertIn(
            "assert_acl_round_trip(&acl_to_set, &read_fixture_acl(&fresh).await?)?",
            contract,
        )

    def test_endpoint_has_explicit_defaults(self):
        common = (ROOT / "tests/lab/common.sh").read_text()
        self.assertIn('LAB_NFS40_DATA="${LAB_NFS40_DATA:-10.128.135.141}"', common)
        self.assertIn('LAB_NFS40_EXPORT="${LAB_NFS40_EXPORT:-/labenv-nfs}"', common)

    def test_contract_exercises_acl_operations_and_typed_unsupported(self):
        contract = (ROOT / "tests/lab/tools/nfs3_contract.rs").read_text()
        self.assertIn("MetadataObservation::Value", contract)
        self.assertIn("ObservationMode::Required", contract)
        self.assertIn("MetadataMutation::Acl", contract)
        self.assertIn("FailureClass::Unsupported", contract)
        self.assertIn("Transience::Permanent", contract)
        self.assertIn("nfs_rs::NfsError::Unsupported", contract)
        self.assertIn("mount.getacl", contract)
        self.assertIn("mount.setacl", contract)

    def test_contract_exercises_real_cancellation_and_restart_upload(self):
        contract = (ROOT / "tests/lab/tools/nfs3_contract.rs").read_text()
        self.assertIn("validate_cancel_and_restart", contract)
        self.assertIn("failure.discard_stage().await?", contract)
        self.assertIn("TransferPolicy::Checkpointed", contract)
        self.assertIn("has_recoverable_stage", contract)
        self.assertIn("cancel.cancel()", contract)

    def test_contract_replaces_a_real_v40_file_handle(self):
        contract = (ROOT / "tests/lab/tools/nfs3_contract.rs").read_text()
        self.assertIn("validate_nfs4_stale_retry", contract)
        self.assertIn("stale fixture did not replace the file identity", contract)
        self.assertIn("MetadataMutation::NumericOwnership", contract)

    def test_nightly_runs_the_dedicated_gate(self):
        nightly = (ROOT / ".github/workflows/nightly.yml").read_text()
        self.assertIn("ArchitectureReady NFSv4.0 contract", nightly)
        self.assertIn('tests/lab/run-nfs40-contract.sh "$RUN_ID"', nightly)


if __name__ == "__main__":
    unittest.main()
