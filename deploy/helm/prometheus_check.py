"""What test.sh asks a Prometheus that scrapes the pods, and the config that it gives it.

Usage: prometheus_check.py config <namespace>
       prometheus_check.py up|rules|nearly_full|fires <url> <seconds> <what to expect...>

The second form waits until Prometheus says what is expected, and fails after the seconds."""

import json
import re
import sys
import textwrap
import time
import urllib.parse
import urllib.request
from pathlib import Path

import yaml

GUIDE = Path(__file__).resolve().parents[2] / "docs" / "OPERATIONS.md"
# Not through a proxy of this machine.
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def config(namespace):
    """The scrape config of the guide, for the pods of one namespace, which need no rights in others."""
    blocks = re.findall(r"^( *)```ya?ml\n(.*?)^\1```", GUIDE.read_text(encoding="utf-8"), re.M | re.S)
    found = [text for _, text in blocks if "scrape_configs" in text and "kubernetes_sd_configs" in text]
    if len(found) != 1:
        sys.exit("the guide has %d scrape configs for pods, not 1" % len(found))
    jobs = yaml.safe_load(textwrap.dedent(found[0]))["scrape_configs"]
    for job in jobs:
        for discovery in job["kubernetes_sd_configs"]:
            discovery["namespaces"] = {"names": [namespace]}
    every = {"scrape_interval": "2s", "scrape_timeout": "2s", "evaluation_interval": "2s"}
    # JSON is YAML too.
    return json.dumps({"global": every, "rule_files": ["/etc/prometheus/rations.yaml"], "scrape_configs": jobs})


def ask(url, path, **query):
    with OPENER.open("%s/api/v1/%s?%s" % (url, path, urllib.parse.urlencode(query)), timeout=10) as answer:
        return json.load(answer)["data"]


def up(url, job, *pods):
    """Every data pod is up, and nothing else is scraped."""
    found = ask(url, "query", query="up")["result"]
    found = sorted((s["metric"]["instance"], s["metric"]["job"], s["value"][1]) for s in found)
    return found == [(pod, job, "1") for pod in sorted(pods)], found


def rules(url, file):
    """Every rule of the file is evaluated without an error."""
    groups = yaml.safe_load(Path(file).read_text(encoding="utf-8"))["groups"]
    want = [(rule["alert"], "ok", "") for group in groups for rule in group["rules"]]
    loaded = [rule for group in ask(url, "rules")["groups"] for rule in group["rules"]]
    found = [(rule["name"], rule["health"], rule.get("lastError", "")) for rule in loaded]
    return found == want, found


def nearly_full(url, value):
    """The metric of partition 0 has the value, and with 0 no alert is there yet."""
    query = 'max(rations_partition_nearly_full{rations_partition="0"})'
    found = [s["value"][1] for s in ask(url, "query", query=query)["result"]]
    alerts = [a["labels"]["alertname"] for a in ask(url, "alerts")["alerts"]]
    return found == [value] and not (value == "0" and alerts), (found, alerts)


def fires(url, job):
    """The alert fires for partition 0."""
    found = [(a["labels"]["alertname"], a["labels"].get("rations_partition"), a["labels"]["job"], a["state"])
             for a in ask(url, "alerts")["alerts"]]
    return ("RationsPartitionNearlyFull", "0", job, "firing") in found, found


def main():
    what, *args = sys.argv[1:]
    if what == "config":
        print(config(*args))
        return
    url, seconds, *expected = args
    deadline = time.monotonic() + int(seconds)
    while True:
        try:
            good, found = {"up": up, "rules": rules, "nearly_full": nearly_full, "fires": fires}[what](url, *expected)
        except OSError as error:
            good, found = False, error
        if good:
            print("ok: %s: %s" % (what, found))
            return
        if time.monotonic() > deadline:
            sys.exit("timed out: %s: %s" % (what, found))
        time.sleep(1)


if __name__ == "__main__":
    main()
