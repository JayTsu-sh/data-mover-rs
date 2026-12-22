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


if __name__ == "__main__":
    unittest.main()
