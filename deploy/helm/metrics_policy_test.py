"""Who may reach the metrics port (`networkPolicy.allowMetricsFrom`).
Usage: python3 deploy/helm/metrics_policy_test.py

`make helm-test` runs it with the other tests next to it: its name belongs in the list in test.sh."""

import unittest

from rendering import data_pods, matches, notes, of_kind, render

NAME = "networkPolicy.allowMetricsFrom"
GROWS = {"enabled": True, "maxPartitions": 4}
CLIENTS = [{"podSelector": {"matchLabels": {"app": "shop"}}}]
SCRAPERS = [
    {
        "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "monitoring"}},
        "podSelector": {"matchLabels": {"app.kubernetes.io/name": "prometheus"}},
    },
    {"podSelector": {"matchLabels": {"app": "agent", "build": "08"}}},
]


def values(port=9464, grpc=50051, **policy):
    return {
        "port": grpc,
        "partitions": 2,
        "autoGrow": GROWS,
        "metrics": {"scrapePort": port},
        "networkPolicy": {"enabled": True, **policy},
    }


class MetricsPolicy(unittest.TestCase):
    def peers(self, docs):
        """The peers of each port that the policies open for the data pods."""
        ports = of_kind(docs, "StatefulSet")[0]["spec"]["template"]["spec"]["containers"][0]["ports"]
        by_name = {p["name"]: p["containerPort"] for p in ports}
        opened = {}
        for policy in of_kind(docs, "NetworkPolicy"):
            spec = policy["spec"]
            self.assertEqual(spec["policyTypes"], ["Ingress"])
            for labels in data_pods(docs).values():
                self.assertTrue(matches(spec["podSelector"], labels), labels)
            for rule in spec["ingress"]:
                # Without `ports` a rule opens all of them, and without `from` it admits everyone.
                self.assertTrue(rule.get("ports") and rule.get("from"), rule)
                for port in rule["ports"]:
                    self.assertNotIn("endPort", port)
                    self.assertEqual(port.get("protocol", "TCP"), "TCP")
                    number = by_name.get(port["port"], port["port"])
                    opened.setdefault(number, []).extend(rule["from"])
        return opened

    def test_only_the_peers_of_its_list_reach_the_metrics_port(self):
        for grpc in (50051, 6000):
            with self.subTest(grpc):
                before = self.peers(render(values(0, grpc, allowFrom=CLIENTS)))
                self.assertEqual(list(before), [grpc])
                after = self.peers(render(values(9464, grpc, allowFrom=CLIENTS, allowMetricsFrom=SCRAPERS)))
                # No more peers for the gRPC port, and neither its clients nor the pods for the other.
                self.assertEqual(after, {**before, 9464: SCRAPERS})

    def test_the_port_stays_closed_while_the_list_is_empty(self):
        for empty in ({}, {"allowMetricsFrom": []}, {"allowMetricsFrom": None}):
            with self.subTest(empty):
                docs = render(values(allowFrom=CLIENTS, **empty))
                self.assertEqual(of_kind(docs, "NetworkPolicy"), of_kind(render(values(0, allowFrom=CLIENTS)), "NetworkPolicy"))

    def test_the_list_opens_nothing_without_a_scrape_port(self):
        without = of_kind(render(values(0, allowFrom=CLIENTS)), "NetworkPolicy")
        for port in (0, "", None):
            with self.subTest(port):
                docs = render(values(port, allowFrom=CLIENTS, allowMetricsFrom=SCRAPERS))
                self.assertEqual(of_kind(docs, "NetworkPolicy"), without)

    def test_without_the_policy_there_is_none(self):
        docs = render(values(enabled=False, allowMetricsFrom=SCRAPERS))
        self.assertEqual(of_kind(docs, "NetworkPolicy"), [])

    def test_the_list_restarts_no_pod(self):
        sets = [of_kind(render(values(allowMetricsFrom=peers)), "StatefulSet") for peers in ([], SCRAPERS)]
        self.assertEqual(*sets)

    def test_the_notes_say_that_the_port_is_closed(self):
        for empty in ({}, {"allowMetricsFrom": []}, {"allowMetricsFrom": None}):
            with self.subTest(empty):
                self.assertIn(NAME, notes(values(allowFrom=CLIENTS, **empty)))
        for fine in (
            values(allowFrom=CLIENTS, allowMetricsFrom=SCRAPERS),
            values(0, allowFrom=CLIENTS),
            values(enabled=False),
            {},
        ):
            with self.subTest(fine):
                self.assertNotIn(NAME, notes(fine))


if __name__ == "__main__":
    unittest.main()
