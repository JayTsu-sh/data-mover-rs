"""Check the maintenance observer's read-only NameNode state classification."""
from datetime import datetime, timezone
import unittest
from unittest.mock import patch

from hdfs_ha_gate import active_namenode
from hdfs_ha_evidence import gate_record
from validate_current_evidence_baseline import validate_record


class HaGateTests(unittest.TestCase):
    def test_active_requires_both_namenode_roles(self):
        for states, active in ((("active", "standby"), "nn1"), (("standby", "active"), "nn2")):
            with self.subTest(states=states), patch(
                "hdfs_ha_gate.jmx", side_effect=[{"tag.HAState": state} for state in states]
            ):
                self.assertEqual(active_namenode("ssh-config"), active)

    def test_observer_tries_next_gateway_and_rejects_non_ha_state(self):
        with patch("hdfs_ha_gate.jmx", side_effect=[
            TimeoutError(), {"tag.HAState": "active"}, {"tag.HAState": "active"},
        ]), self.assertRaisesRegex(ValueError, "active/standby"):
            active_namenode("ssh-config")


class MaintenanceEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.env = dict(
            GITHUB_REPOSITORY="owner/data-mover-rs", GITHUB_SERVER_URL="https://github.com",
            GITHUB_RUN_ID="123", GITHUB_RUN_ATTEMPT="2", RUN_ID="release-ha-123-2",
            CANDIDATE_COMMIT="a" * 40, TUNNEL_COMMIT="b" * 40, OBSERVATION="success", STEP_OUTCOME="success",
            ACTIVE_BEFORE="nn1", ACTIVE_AFTER="nn2", FINGERPRINT="hdfscluster/test-gateway",
            STARTED_AT="2025-01-01T00:00:00+00:00", CLEANUP="success", RECONCILIATION="skipped",
        )

    def test_gate_is_bound_to_attempt_dependencies_and_tunnel(self):
        record = gate_record(self.env, "c" * 40)
        self.assertEqual(validate_record(record, "hdfs", 0, datetime.now(timezone.utc)), "passed")
        self.assertEqual(record["gate_id"], "DM-HDFS-HA")
        self.assertEqual(record["run_id"], "release-ha-123-2")
        self.assertEqual(record["exact_commit"], "a" * 40)
        self.assertEqual(record["dependency_commits"], {"deepsync-rs": "b" * 40, "hdfs-native": "c" * 40})
        self.assertEqual(record["environment_fingerprint"], "hdfscluster/test-gateway")
        self.assertTrue(record["artifact_links"][0].endswith("/runs/123/attempts/2"))

    def test_cleanup_failure_does_not_change_verified_observation(self):
        record = gate_record(dict(self.env, STEP_OUTCOME="failure", CLEANUP="failure",
                                  RECONCILIATION="success"), "c" * 40)
        self.assertEqual(record["observation"], "success")
        self.assertEqual(record["cleanup"], "failure")
        self.assertEqual(record["outcome"], "failed")

    def test_dedicated_requires_verified_restoration_without_a_tunnel(self):
        env = dict(self.env, LAB_HDFS_MODE="dedicated", RUN_ID="nightly-123-2",
                   FINGERPRINT="hdfs-ha/301+304", RESTORATION="success")
        del env["TUNNEL_COMMIT"]
        record = gate_record(env, "c" * 40)
        self.assertEqual(validate_record(record, "hdfs", 0, datetime.now(timezone.utc)), "passed")
        self.assertEqual(record["mode"], "dedicated-failover")
        self.assertEqual(record["dependency_commits"], {"hdfs-native": "c" * 40})
        self.assertEqual(record["restoration"], "success")
        for overrides in (
            dict(RESTORATION="failure", CLEANUP="skipped", RECONCILIATION="success"),
            dict(RESTORATION=""), dict(RESTORATION="skipped"), dict(RECONCILIATION="success"),
            dict(CLEANUP="failure"), dict(OBSERVATION="failure"), dict(ACTIVE_AFTER="nn1"),
            dict(FINGERPRINT=""), dict(STARTED_AT=""), dict(STEP_OUTCOME="cancelled"),
        ):
            with self.subTest(overrides=overrides):
                failed = gate_record(dict(env, **overrides), "c" * 40)
                self.assertEqual(failed["outcome"], "failed")
                self.assertEqual(failed["reconciliation"], overrides.get("RECONCILIATION", "skipped"))

    def test_retry_or_incomplete_evidence_cannot_turn_into_a_pass(self):
        for overrides in (
            dict(OBSERVATION="failure", CLEANUP="failure", RECONCILIATION="success"),
            dict(OBSERVATION="cancelled", CLEANUP="", RECONCILIATION="failure"),
            dict(OBSERVATION=""), dict(STEP_OUTCOME="failure"),
            dict(OBSERVATION="skipped"), dict(ACTIVE_AFTER="nn1"), dict(FINGERPRINT=""),
            dict(CLEANUP="failure"), dict(CLEANUP=""), dict(CANDIDATE_COMMIT=""), dict(TUNNEL_COMMIT=""),
        ):
            with self.subTest(overrides=overrides):
                env = {**self.env, **overrides}
                record = gate_record(env, "c" * 40)
                self.assertEqual(record["outcome"], "failed")
                self.assertEqual(record["cleanup"], env["CLEANUP"] or "unknown")
                self.assertEqual(record["reconciliation"], env["RECONCILIATION"])


class ObserverOrderingTests(unittest.TestCase):
    def test_role_window_is_inside_live_observation(self):
        from pathlib import Path

        lab = Path(__file__).parent / "lab"
        script = (lab / "run-hdfs-ha-e2e.sh").read_text()
        self.assertIn("switch_window=360", script)
        self.assertIn("observer_budget=$((switch_window + 240))", script)
        self.assertIn('"${observer_budget}s" "$probe"', script)
        self.assertIn("deadline=$((SECONDS + switch_window))", script)
        self.assertLess(script.index("metadata observer did not start"), script.index('before="$(active_namenode)"'))
        self.assertLess(script.index('after="$node"'), script.index(': >"$stop"'))
        self.assertLess(script.rindex('wait "$observer_pid"'), script.rindex('[[ "$(active_namenode)" == "$after" ]]'))
        probe = (lab / "tools/hdfs_ha_probe.rs").read_text()
        final = probe.index("let final_probe = stop.try_exists()")
        self.assertLess(probe.index("stat(&path, false)", final), probe.index("if final_probe", final))


if __name__ == "__main__":
    unittest.main()
