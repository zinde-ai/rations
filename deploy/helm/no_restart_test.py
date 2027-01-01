"""Budgets and NetworkPolicy restart no pod. Usage: python3 deploy/helm/no_restart_test.py"""

import unittest

from rendering import named, of_kind, render

# The controller makes its partitions from the template: another one would restart their pods.
VALUES = {"partitions": 2, "autoGrow": {"enabled": True, "maxPartitions": 3}}


def what_runs(docs):
    return of_kind(docs, "StatefulSet") + [named(docs, "ConfigMap", "rel-partition-template")]


class NoRestart(unittest.TestCase):
    def switch(self, kind, off, on):
        off, on = render({**VALUES, **off}), render({**VALUES, **on})
        self.assertEqual(of_kind(off, kind), [])
        self.assertNotEqual(of_kind(on, kind), [], "nothing was turned on")
        self.assertEqual(len(of_kind(off, "StatefulSet")), 2)
        self.assertEqual(what_runs(off), what_runs(on))

    def test_turning_the_budgets_on_or_off_changes_no_statefulset(self):
        self.switch(
            "PodDisruptionBudget",
            {"podDisruptionBudget": {"enabled": False}},
            {"podDisruptionBudget": {"enabled": True}},
        )

    def test_turning_the_network_policy_on_or_off_changes_no_statefulset(self):
        client = {"podSelector": {"matchLabels": {"app": "shop"}}}
        self.switch(
            "NetworkPolicy",
            {"networkPolicy": {"enabled": False}},
            {"networkPolicy": {"enabled": True, "allowFrom": [client]}},
        )


if __name__ == "__main__":
    unittest.main()
