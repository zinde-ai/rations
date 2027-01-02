"""The metrics port of the chart (`metrics.scrapePort`). Usage: python3 deploy/helm/scrape_port_test.py

`make helm-test` runs it with the other tests next to it: its name belongs in the list in test.sh."""

import json
import unittest

from rendering import named, of_kind, render

LISTEN = "RATIONS_METRICS_LISTEN"
GROWS = {"enabled": True, "maxPartitions": 4}


def added(docs):
    """The StatefulSet of a partition that the controller makes from its template."""
    text = named(docs, "ConfigMap", "rel-partition-template")["data"]["statefulset"]
    return json.loads(text.replace("__PARTITION__", "3"))


def container(doc):
    (found,) = doc["spec"]["template"]["spec"]["containers"]
    return found


def env(doc):
    """The variables of the pods; each may be there once only."""
    found = {e["name"]: e for e in container(doc)["env"]}
    assert len(found) == len(container(doc)["env"]), "a variable twice"
    return found


class ScrapePort(unittest.TestCase):
    def test_the_pods_of_every_partition_get_the_port_and_the_address(self):
        for port in (1, 9464, 65535):
            docs = render({"partitions": 2, "autoGrow": GROWS, "metrics": {"scrapePort": port}})
            sets = of_kind(docs, "StatefulSet")
            self.assertEqual(len(sets), 2)
            for doc in [*sets, added(docs)]:
                with self.subTest(port=port, name=doc["metadata"]["name"]):
                    ports = {p["name"]: p for p in container(doc)["ports"]}
                    self.assertEqual(sorted(ports), ["grpc", "metrics"])
                    self.assertEqual(ports["grpc"]["containerPort"], 50051)
                    self.assertEqual(ports["metrics"]["containerPort"], port)
                    self.assertEqual(ports["metrics"].get("protocol", "TCP"), "TCP")
                    self.assertEqual(env(doc)[LISTEN], {"name": LISTEN, "value": "0.0.0.0:%d" % port})

    def test_nothing_but_the_pods_of_the_partitions_changes(self):
        values = {"partitions": 2, "autoGrow": GROWS, "networkPolicy": {"enabled": True}}
        before, after = render(values), render({**values, "metrics": {"scrapePort": 9464}})

        def others(docs):
            left = [d for d in docs if d["kind"] != "StatefulSet"]
            return [d for d in left if d["metadata"]["name"] != "rel-partition-template"]

        self.assertEqual(others(before), others(after))
        self.assertGreater(len(of_kind(after, "Service")), 3)
        for service in of_kind(after, "Service"):
            self.assertEqual([p["name"] for p in service["spec"]["ports"]], ["grpc"])
        for doc in of_kind(before, "StatefulSet"):
            now = named(after, "StatefulSet", doc["metadata"]["name"])
            own = container(now)
            own["ports"] = [p for p in own["ports"] if p["name"] != "metrics"]
            own["env"] = [e for e in own["env"] if e["name"] != LISTEN]
            self.assertEqual(now, doc)

    def test_it_goes_alone_and_together_with_the_push(self):
        push = {"otlpEndpoint": "http://otel:4318/v1/metrics"}
        sending = {"RATIONS_METRICS_OTLP_ENDPOINT", "RATIONS_METRICS_INTERVAL_SECS", "OTEL_SERVICE_NAME"}
        for metrics, scraped, pushed in (
            ({"scrapePort": 9464}, True, False),
            ({"scrapePort": 9464, **push}, True, True),
            (push, False, True),
        ):
            with self.subTest(metrics):
                (doc,) = of_kind(render({"metrics": metrics}), "StatefulSet")
                self.assertEqual(LISTEN in env(doc), scraped)
                self.assertEqual(sending & set(env(doc)), sending if pushed else set())

    def test_without_a_port_the_statefulsets_are_as_before(self):
        values = {"partitions": 2, "autoGrow": GROWS}
        before = render(values)
        for doc in [*of_kind(before, "StatefulSet"), added(before)]:
            self.assertEqual(container(doc)["ports"], [{"name": "grpc", "containerPort": 50051}])
            self.assertNotIn(LISTEN, env(doc))
        # None: the value is missing, as with `helm upgrade --reuse-values` on an older release.
        for metrics in ({"scrapePort": 0}, {"scrapePort": ""}, {"scrapePort": None}, None):
            with self.subTest(metrics):
                self.assertEqual(render({**values, "metrics": metrics}), before)

    def test_a_port_that_cannot_be_is_refused(self):
        bad = [65536, 70000, 99999999999999999999, -1, 1.5, "9464x", "94 64", "off", "0x10", "http", True]
        for values in [{"metrics": {"scrapePort": port}} for port in bad] + [
            {"metrics": {"scrapePort": 50051}},
            {"metrics": {"scrapePort": 9464}, "port": 9464},
        ]:
            with self.subTest(values):
                with self.assertRaises(AssertionError) as refused:
                    render(values)
                self.assertIn("metrics.scrapePort", str(refused.exception))


if __name__ == "__main__":
    unittest.main()
