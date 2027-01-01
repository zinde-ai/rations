"""The NetworkPolicy of the chart. Usage: python3 deploy/helm/network_policy_test.py"""

import unittest

from rendering import added_pod, data_pods, matches, named, notes, of_kind, pod_labels, render

GROWS = {"enabled": True, "maxPartitions": 4}
CLIENTS = [
    {"podSelector": {"matchLabels": {"app": "shop", "build": "08"}}},
    {
        "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "jobs"}},
        "podSelector": {"matchExpressions": [{"key": "role", "operator": "In", "values": ["import", "on"]}]},
    },
    {"namespaceSelector": {}},
    {"ipBlock": {"cidr": "10.0.0.0/8", "except": ["10.1.0.0/16"]}},
]


def admits(peers, labels):
    """Whether one of the peers is this pod, in the namespace of the release."""
    for peer in peers:
        assert set(peer) == {"podSelector"}, "a peer of the chart's own: %s" % peer
        if matches(peer["podSelector"], labels):
            return True
    return False


class NetworkPolicy(unittest.TestCase):
    def policy(self, docs):
        found = of_kind(docs, "NetworkPolicy")
        self.assertEqual(len(found), 1, "NetworkPolicies")
        self.assertEqual(found[0]["apiVersion"], "networking.k8s.io/v1")
        self.assertEqual(found[0]["metadata"]["namespace"], "ns")
        return found[0]["spec"]

    def peers(self, docs):
        """Everyone that the policy admits. A rule without `from` would admit all."""
        peers = []
        for rule in self.policy(docs)["ingress"]:
            self.assertTrue(rule.get("from"), "a rule that admits everyone: %s" % rule)
            peers += rule["from"]
        return peers

    def test_there_is_none_unless_it_is_turned_on(self):
        self.policy(render({"networkPolicy": {"enabled": True}}))
        for off in ({}, {"networkPolicy": None}, {"networkPolicy": {"allowFrom": CLIENTS}}):
            with self.subTest(off):
                self.assertEqual(of_kind(render(off), "NetworkPolicy"), [])

    def test_it_is_for_the_incoming_calls_of_the_data_pods_of_this_release(self):
        values = {"partitions": 2, "autoGrow": GROWS, "networkPolicy": {"enabled": True}}
        docs = render(values)
        spec = self.policy(docs)
        self.assertEqual(spec["policyTypes"], ["Ingress"])
        self.assertNotIn("egress", spec)
        for labels in [*data_pods(docs).values(), added_pod(docs, 3)]:
            self.assertTrue(matches(spec["podSelector"], labels), labels)
        (job,) = of_kind(docs, "Job")
        others = [pod_labels(named(docs, "Deployment", "rel-controller")), pod_labels(job)]
        others += data_pods(render(values, release="other")).values()
        for labels in others:
            self.assertFalse(matches(spec["podSelector"], labels), labels)

    def test_every_rule_opens_the_grpc_port_only(self):
        for port in (50051, 6000):
            docs = render({"port": port, "autoGrow": GROWS, "networkPolicy": {"enabled": True, "allowFrom": CLIENTS}})
            (container,) = of_kind(docs, "StatefulSet")[0]["spec"]["template"]["spec"]["containers"]
            by_name = {p["name"]: p["containerPort"] for p in container["ports"]}
            for rule in self.policy(docs)["ingress"]:
                (opened,) = rule["ports"]
                self.assertNotIn("endPort", opened)
                self.assertEqual(opened.get("protocol", "TCP"), "TCP")
                self.assertEqual(by_name.get(opened["port"], opened["port"]), port)

    def test_without_clients_it_admits_only_the_pods_of_the_cluster(self):
        for closed in ({"enabled": True}, {"enabled": True, "allowFrom": []}, {"enabled": True, "allowFrom": None}):
            for grow in ({}, GROWS):
                with self.subTest(closed=closed, grow=grow):
                    values = {"partitions": 2, "autoGrow": grow, "networkPolicy": closed}
                    docs = render(values)
                    peers = self.peers(docs)
                    for labels in data_pods(docs).values():
                        self.assertTrue(admits(peers, labels), labels)
                    if grow:
                        self.assertTrue(admits(peers, added_pod(docs, 3)))
                    strangers = [{}, {"app": "shop"}]
                    strangers += data_pods(render(values, release="other")).values()
                    for labels in strangers:
                        self.assertFalse(admits(peers, labels), labels)

    def test_it_admits_the_controller_of_the_release_only_with_auto_grow(self):
        on = {"enabled": True}
        grown = render({"autoGrow": GROWS, "networkPolicy": on})
        controller = pod_labels(named(grown, "Deployment", "rel-controller"))
        self.assertTrue(admits(self.peers(grown), controller))
        self.assertFalse(admits(self.peers(render({"networkPolicy": on})), controller))
        other = render({"autoGrow": GROWS}, release="other")
        other = pod_labels(named(other, "Deployment", "other-controller"))
        self.assertFalse(admits(self.peers(grown), other))

    def test_it_admits_the_clients_that_are_named_unchanged(self):
        closed = {"partitions": 2, "networkPolicy": {"enabled": True}}
        own = self.peers(render(closed))
        peers = self.peers(render({"partitions": 2, "networkPolicy": {"enabled": True, "allowFrom": CLIENTS}}))
        for peer in own + CLIENTS:
            self.assertIn(peer, peers)
        self.assertEqual(len(peers), len(own) + len(CLIENTS))

    def test_the_notes_warn_when_no_client_is_named(self):
        closed = notes({"networkPolicy": {"enabled": True}})
        self.assertIn("networkPolicy.allowFrom", closed)
        for fine in ({}, {"networkPolicy": {"enabled": True, "allowFrom": CLIENTS}}):
            self.assertNotIn("networkPolicy.allowFrom", notes(fine))


if __name__ == "__main__":
    unittest.main()
