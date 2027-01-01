"""The PodDisruptionBudgets of the chart. Usage: python3 deploy/helm/disruption_test.py"""

import unittest

from rendering import added_pod, data_pods, matches, named, of_kind, pod_labels, render

GROWS = {"enabled": True, "maxPartitions": 4}


def budgets(docs):
    return of_kind(docs, "PodDisruptionBudget")


def names(docs):
    """Sorted, so that a budget that is there twice shows."""
    return sorted(budget["metadata"]["name"] for budget in budgets(docs))


def covering(docs, labels):
    """The names of the budgets that match the pod."""
    return [b["metadata"]["name"] for b in budgets(docs) if matches(b["spec"]["selector"], labels)]


class Disruption(unittest.TestCase):
    def test_each_partition_has_a_budget_of_one_pod_that_covers_its_pods_only(self):
        # The labels of the user are on the pods of every partition.
        docs = render({"partitions": 3, "replicas": 2, "podLabels": {"team": "search"}})
        self.assertEqual(names(docs), ["rel-p0", "rel-p1", "rel-p2"])
        for budget in budgets(docs):
            self.assertEqual(budget["apiVersion"], "policy/v1")
            self.assertEqual(budget["metadata"]["namespace"], "ns")
            self.assertEqual(budget["spec"]["maxUnavailable"], 1)
            self.assertNotIn("minAvailable", budget["spec"])
        for name, labels in data_pods(docs).items():
            self.assertEqual(covering(docs, labels), [name])

    def test_the_defaults_have_a_budget(self):
        self.assertEqual(names(render()), ["rel-p0"])

    def test_a_budget_covers_no_pod_of_another_release(self):
        docs = render({"partitions": 2})
        others = data_pods(render({"partitions": 2}, release="other"))
        self.assertEqual(names(docs), ["rel-p0", "rel-p1"])
        for labels in others.values():
            self.assertEqual(covering(docs, labels), [])

    def test_the_names_follow_fullname_override(self):
        docs = render({"partitions": 2, "fullnameOverride": "x-y"})
        self.assertEqual(names(docs), ["x-y-p0", "x-y-p1"])
        for name, labels in data_pods(docs).items():
            self.assertEqual(covering(docs, labels), [name])

    def test_the_budgets_can_be_turned_off(self):
        self.assertEqual(names(render({"partitions": 2})), ["rel-p0", "rel-p1"])
        for grow in ({}, GROWS):
            off = {"partitions": 2, "autoGrow": grow, "podDisruptionBudget": {"enabled": False}}
            self.assertEqual(names(render(off)), [])

    def test_a_release_from_before_the_value_has_the_budgets(self):
        older = {"partitions": 2, "podDisruptionBudget": None, "networkPolicy": None}
        self.assertEqual(names(render(older)), ["rel-p0", "rel-p1"])
        self.assertEqual(names(render({**older, "autoGrow": None})), ["rel-p0", "rel-p1"])

    def test_one_replica_has_no_budget_so_that_a_drain_can_end(self):
        self.assertEqual(names(render({"partitions": 2, "replicas": 2})), ["rel-p0", "rel-p1"])
        one = {"partitions": 2, "replicas": 1}
        for more in ({}, {"podDisruptionBudget": {"enabled": True}}, {"podDisruptionBudget": None}, {"autoGrow": GROWS}):
            with self.subTest(more):
                self.assertEqual(names(render({**one, **more})), [])

    def test_partitions_that_the_controller_may_add_have_a_budget_too(self):
        docs = render({"partitions": 2, "autoGrow": GROWS})
        self.assertEqual(names(docs), ["rel-p0", "rel-p1", "rel-p2", "rel-p3"])
        for name, labels in data_pods(docs).items():
            self.assertEqual(covering(docs, labels), [name])
        for partition in (2, 3):
            self.assertEqual(covering(docs, added_pod(docs, partition)), ["rel-p%d" % partition])
        controller = named(docs, "Deployment", "rel-controller")
        (job,) = of_kind(docs, "Job")
        for doc in (controller, job):
            self.assertEqual(covering(docs, pod_labels(doc)), [])

    def test_a_cluster_at_its_maximum_has_each_budget_once(self):
        for count in (1, 4):
            docs = render({"partitions": count, "autoGrow": {"enabled": True, "maxPartitions": count}})
            self.assertEqual(names(docs), ["rel-p%d" % p for p in range(count)])

    def test_a_maximum_counts_only_while_the_cluster_grows_by_itself(self):
        docs = render({"partitions": 2, "autoGrow": {"enabled": False, "maxPartitions": 4}})
        self.assertEqual(names(docs), ["rel-p0", "rel-p1"])

    def test_the_controller_gets_no_new_rights_and_the_same_template(self):
        values = {"partitions": 2, "autoGrow": GROWS}
        on = render(values)
        off = render({**values, "podDisruptionBudget": {"enabled": False}})
        self.assertEqual((len(names(on)), len(names(off))), (4, 0))
        for kind, name in (("Role", "rel-controller"), ("ConfigMap", "rel-partition-template")):
            self.assertEqual(named(on, kind, name), named(off, kind, name))
        for role in of_kind(on, "Role"):
            for rule in role["rules"]:
                self.assertNotIn("policy", rule["apiGroups"])
        template = named(on, "ConfigMap", "rel-partition-template")["data"]
        self.assertNotIn("PodDisruptionBudget", str(template))


if __name__ == "__main__":
    unittest.main()
