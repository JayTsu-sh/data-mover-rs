"""Check the maintenance observer's read-only NameNode state classification."""
from datetime import datetime, timezone
import json
import subprocess
from threading import Barrier
import unittest
from unittest.mock import patch

from hdfs_ha_gate import GATEWAYS, active_namenode
from hdfs_ha_evidence import gate_record
from validate_current_evidence_baseline import validate_record


class HaGateTests(unittest.TestCase):
    def test_active_requires_both_namenode_roles(self):
        for roles, active in ((("active", "standby"), "nn1"), (("standby", "active"), "nn2")):
            states = dict(zip(("nn1", "nn2"), roles))

            def fetch(_, gateway, node, path, *, timeout):
                return json.dumps({"beans": [{"tag.HAState": states[node]}]})

            with self.subTest(states=states), patch("hdfs_ha_gate.fetch_ssh", side_effect=fetch):
                self.assertEqual(active_namenode("ssh-config"), active)

    def test_observer_does_not_combine_partial_or_inconsistent_pairs(self):
        for roles in (("active", "active"), ("standby", "standby"), ("unknown", "standby"), (None, "standby")):
            def sample(_, gateway, node, path, *, timeout):
                if gateway == GATEWAYS[0]:
                    if node == "nn2":
                        raise TimeoutError()
                    state = "active"
                else:
                    state = roles[0 if node == "nn1" else 1]
                return json.dumps({"beans": [{"tag.HAState": state}]})

            with self.subTest(roles=roles), patch("hdfs_ha_gate.fetch_ssh", side_effect=sample), \
                    self.assertRaisesRegex(ValueError, "active/standby"):
                active_namenode("ssh-config")

    def test_slow_partial_gateway_leaves_time_for_concurrent_fallback(self):
        barrier = Barrier(2, timeout=1)
        budgets = {}

        def fetch(_, gateway, node, path, *, timeout):
            budgets[gateway, node] = timeout
            barrier.wait()
            if gateway == GATEWAYS[0] and node == "nn2":
                raise subprocess.TimeoutExpired("ssh", budgets[gateway, node])
            state = "active" if node == "nn2" else "standby"
            return json.dumps({"beans": [{"tag.HAState": state}]})

        for window, elapsed, limits in ((20, 9, (9, 9)), (4, 1, (2, 3))):
            with self.subTest(window=window), patch("hdfs_ha_gate.fetch_ssh", side_effect=fetch), \
                    patch("hdfs_ha_gate.monotonic", side_effect=[0, 0, elapsed, window - 0.1]):
                budgets.clear()
                self.assertEqual(active_namenode("ssh-config", window), "nn2")
                self.assertEqual(budgets, {(gateway, node): limit for gateway, limit in zip(GATEWAYS, limits)
                                           for node in ("nn1", "nn2")})

    def test_late_complete_pair_is_rejected(self):
        def fetch(_, gateway, node, path, *, timeout):
            state = "active" if node == "nn1" else "standby"
            return json.dumps({"beans": [{"tag.HAState": state}]})

        with patch("hdfs_ha_gate.fetch_ssh", side_effect=fetch), \
                patch("hdfs_ha_gate.monotonic", side_effect=[0, 0, 4]), \
                self.assertRaisesRegex(ValueError, "active/standby"):
            active_namenode("ssh-config", 4)


class MaintenanceEvidenceTests(unittest.TestCase):
    dedicated = "hdfs-ha-kerberos/10.131.9.30+10.131.9.33"
    shared = "hdfscluster-kerberos/10.30.3.160+10.30.3.162/ssh-gateway-10.128.135.164"

    def setUp(self):
        self.env = dict(
            GITHUB_REPOSITORY="owner/data-mover-rs", GITHUB_SERVER_URL="https://github.com",
            GITHUB_RUN_ID="123", GITHUB_RUN_ATTEMPT="2", RUN_ID="release-ha-123-2",
            CANDIDATE_COMMIT="a" * 40, TUNNEL_COMMIT="b" * 40, OBSERVATION="success", STEP_OUTCOME="success",
            ACTIVE_BEFORE="nn1", ACTIVE_AFTER="nn2", FINGERPRINT=self.shared,
            STARTED_AT="2025-01-01T00:00:00+00:00", CLEANUP="success", RECONCILIATION="skipped",
        )

    def test_gate_is_bound_to_attempt_dependencies_and_tunnel(self):
        record = gate_record(self.env, "c" * 40)
        self.assertEqual(validate_record(record, "hdfs", 0, datetime.now(timezone.utc)), "passed")
        self.assertEqual(record["gate_id"], "DM-HDFS-HA")
        self.assertEqual(record["run_id"], "release-ha-123-2")
        self.assertEqual(record["exact_commit"], "a" * 40)
        self.assertEqual(record["dependency_commits"], {"deepsync-rs": "b" * 40, "hdfs-native": "c" * 40})
        self.assertEqual(record["environment_fingerprint"], self.shared)
        self.assertTrue(record["artifact_links"][0].endswith("/runs/123/attempts/2"))

    def test_report_and_ledger_reject_cross_attempt_evidence(self):
        for mode, prefix in (("shared", "release-ha"), ("dedicated", "nightly"), ("dedicated", "release")):
            env = dict(self.env, LAB_HDFS_MODE=mode, RUN_ID=f"{prefix}-123-2", RESTORATION="success",
                       FINGERPRINT=self.dedicated if mode == "dedicated" else self.shared)
            good = gate_record(env, "c" * 40)
            link = good["artifact_links"][0]
            now = datetime.now(timezone.utc)
            self.assertEqual(validate_record(good, "hdfs", 0, now), "passed")
            other = "nightly" if mode == "shared" else "release-ha"
            for run in (f"{prefix}-123-1", f"{prefix}-456-2", f"{prefix}-123-02", f"{other}-123-2"):
                with self.subTest(mode=mode, run=run):
                    failed = gate_record(dict(env, RUN_ID=run), "c" * 40)
                    self.assertEqual(failed["outcome"], "failed")
                    with self.assertRaisesRegex(ValueError, "attempt"):
                        validate_record(dict(good, run_id=run), "hdfs", 0, now)
            old = link.replace("attempts/2", "attempts/1")
            for links in ([old], [old, link], [link, old], [link, link], [link.replace("owner/", "other/")],
                          [link.replace("/123/", "/456/")], [link + "/extra"], ["artifact:attempts/2"]):
                with self.subTest(mode=mode, links=links), self.assertRaisesRegex(ValueError, "attempt"):
                    validate_record(dict(good, artifact_links=links), "hdfs", 0, now)
            for attempt in ("0", "02", "2x"):
                with self.subTest(mode=mode, attempt=attempt):
                    bad = dict(env, GITHUB_RUN_ATTEMPT=attempt, RUN_ID=f"{prefix}-123-{attempt}")
                    self.assertEqual(gate_record(bad, "c" * 40)["outcome"], "failed")

    def test_ledger_rechecks_switch_and_original_attempt_before_accepting_a_pass(self):
        for mode, prefix in (("shared", "release-ha"), ("dedicated", "nightly")):
            env = dict(self.env, LAB_HDFS_MODE=mode, RUN_ID=f"{prefix}-123-2",
                       RESTORATION="success", ACTIVE_BEFORE="nn2", ACTIVE_AFTER="nn1",
                       FINGERPRINT=self.dedicated if mode == "dedicated" else self.shared)
            good = gate_record(env, "c" * 40)
            self.assertEqual(validate_record(good, "hdfs", 0, datetime.now(timezone.utc)), "passed")
            for change in (
                dict(STEP_OUTCOME="cancelled"), dict(ACTIVE_AFTER="nn2"), dict(OBSERVATION="failure"),
                dict(CLEANUP="failure"), dict(RECONCILIATION="success"), dict(FINGERPRINT=""),
                dict(RESTORATION="failure", CLEANUP="skipped", RECONCILIATION="success"),
            ):
                with self.subTest(mode=mode, change=change):
                    failed = gate_record(dict(env, **change), "c" * 40)
                    now = datetime.now(timezone.utc)
                    self.assertEqual(validate_record(failed, "hdfs", 0, now), "failed")
                    with self.assertRaisesRegex(ValueError, "HA"):
                        validate_record(dict(failed, outcome="passed"), "hdfs", 0, now)
            for field in ("step_outcome", "active_before", "active_after", "observation", "restoration",
                          "cleanup", "reconciliation", *good["dependency_commits"]):
                bad = dict(good, dependency_commits=good["dependency_commits"].copy())
                if field in bad["dependency_commits"]:
                    del bad["dependency_commits"][field]
                else:
                    bad.pop(field, None)
                with self.subTest(mode=mode, field=field), self.assertRaisesRegex(ValueError, "HA"):
                    validate_record(bad, "hdfs", 0, datetime.now(timezone.utc))
            for change in (dict(restoration="success" if mode == "shared" else "operator-managed"),
                           dict(active_after=["nn1"]), dict(fixture_set="unrelated"),
                           dict(source_profile="local", destination_profile="local")):
                with self.subTest(mode=mode, change=change), self.assertRaisesRegex(ValueError, "HA"):
                    validate_record(dict(good, **change), change.get("source_profile", "hdfs"), 0,
                                    datetime.now(timezone.utc))

    def test_report_and_ledger_bind_fingerprint_to_ha_mode(self):
        dedicated = dict(self.env, LAB_HDFS_MODE="dedicated", RUN_ID="release-123-2", RESTORATION="success")
        for env, valid, invalid in (
            (self.env, (self.shared, self.shared.replace(".164", ".161")),
             (self.dedicated, self.shared.replace(".164", ".169"), self.shared.replace(".162/", ".163/"))),
            (dedicated, (self.dedicated,), (self.shared, self.dedicated.replace(".33", ".34"))),
        ):
            for fingerprint in valid:
                good = gate_record(dict(env, FINGERPRINT=fingerprint), "c" * 40)
                self.assertEqual(validate_record(good, "hdfs", 0, datetime.now(timezone.utc)), "passed")
            for fingerprint in (*invalid, valid[0] + " "):
                with self.subTest(fingerprint=fingerprint):
                    bad = gate_record(dict(env, FINGERPRINT=fingerprint), "c" * 40)
                    self.assertEqual(bad["outcome"], "failed")
                    with self.assertRaisesRegex(ValueError, "HA"):
                        validate_record(dict(bad, outcome="passed"), "hdfs", 0, datetime.now(timezone.utc))

    def test_report_requires_real_fingerprint_and_locked_revision(self):
        for fingerprint, revision in (("unavailable", "c" * 40), (" ", "c" * 40), (self.shared, "abc")):
            with self.subTest(fingerprint=fingerprint, revision=revision):
                self.assertEqual(gate_record(dict(self.env, FINGERPRINT=fingerprint), revision)["outcome"], "failed")

    def test_cleanup_failure_does_not_change_verified_observation(self):
        record = gate_record(dict(self.env, STEP_OUTCOME="failure", CLEANUP="failure",
                                  RECONCILIATION="success"), "c" * 40)
        self.assertEqual(record["observation"], "success")
        self.assertEqual(record["cleanup"], "failure")
        self.assertEqual(record["outcome"], "failed")

    def test_dedicated_requires_verified_restoration_without_a_tunnel(self):
        env = dict(self.env, LAB_HDFS_MODE="dedicated", RUN_ID="nightly-123-2",
                   FINGERPRINT=self.dedicated, RESTORATION="success")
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
        self.assertLess(script.rindex('wait "$observer_pid"'), script.rindex('confirm_active "$after"'))
        probe = (lab / "tools/hdfs_ha_probe.rs").read_text()
        final = probe.index("let final_probe = stop.try_exists()")
        self.assertLess(probe.index("stat(&path, false)", final), probe.index("if final_probe", final))


if __name__ == "__main__":
    unittest.main()
