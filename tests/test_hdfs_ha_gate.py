"""Check the maintenance observer's read-only NameNode state classification."""
import unittest
from unittest.mock import patch

from hdfs_ha_gate import active_namenode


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
