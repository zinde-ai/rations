"""Renders the chart for the tests next to this file, with `helm` or, without it, the alpine/helm image."""

import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import yaml

CHART = Path(__file__).resolve().parent / "rations"


def template(chart, values, release):
    """The objects that `helm template` makes of the chart. A value of None counts as missing."""
    args = ["template", release, str(chart), "--namespace", "ns", "-f", "-"]
    if shutil.which("helm"):
        command = ["helm"]
    else:
        image = "alpine/helm:" + os.environ.get("HELM_IMAGE_TAG", "3.16.3")
        command = ["docker", "run", "--rm", "-i", "-v", "%s:%s:ro" % (chart, chart), image]
    done = subprocess.run(command + args, input=json.dumps(values or {}), capture_output=True, text=True)
    if done.returncode != 0:
        raise AssertionError("helm template failed: " + done.stderr)
    return [doc for doc in yaml.safe_load_all(done.stdout) if doc]


def render(values=None, release="rel"):
    return template(CHART, values, release)


def notes(values=None):
    """What NOTES.txt says. `helm template` leaves that out, so a copy of the chart has it in a ConfigMap."""
    with tempfile.TemporaryDirectory() as tmp:
        chart = Path(tmp) / "rations"
        shutil.copytree(CHART, chart)
        text = chart / "templates" / "NOTES.txt"
        (chart / "templates" / "notes.yaml").write_text(
            '{{- define "test.notes" }}%s{{ end }}\n' % text.read_text()
            + "kind: TestNotes\nmetadata: {name: notes}\n"
            + 'text: {{ include "test.notes" . | toJson }}\n'
        )
        (found,) = of_kind(template(chart, values, "rel"), "TestNotes")
        return found["text"]


def of_kind(docs, kind):
    return [doc for doc in docs if doc["kind"] == kind]


def named(docs, kind, name):
    (found,) = [doc for doc in of_kind(docs, kind) if doc["metadata"]["name"] == name]
    return found


def pod_labels(doc):
    """The labels of the pods of a StatefulSet, a Deployment or a Job."""
    return doc["spec"]["template"]["metadata"]["labels"]


def data_pods(docs):
    """The labels of the pods of each partition, by the name of its StatefulSet."""
    found = {doc["metadata"]["name"]: pod_labels(doc) for doc in of_kind(docs, "StatefulSet")}
    assert found, "no StatefulSet is rendered"
    return found


def added_pod(docs, partition):
    """The labels of the pods of a partition that the controller makes from its template."""
    (template,) = [d["data"] for d in of_kind(docs, "ConfigMap") if d["metadata"]["name"].endswith("-partition-template")]
    return pod_labels(json.loads(template["statefulset"].replace("__PARTITION__", str(partition))))


def matches(selector, labels):
    """Whether a label selector of Kubernetes selects a pod with these labels."""
    for key, value in selector.get("matchLabels", {}).items():
        if labels.get(key) != value:
            return False
    for rule in selector.get("matchExpressions", []):
        has = rule["key"] in labels
        holds = {
            "In": has and labels.get(rule["key"]) in rule.get("values", []),
            "NotIn": not has or labels[rule["key"]] not in rule.get("values", []),
            "Exists": has,
            "DoesNotExist": not has,
        }[rule["operator"]]
        if not holds:
            return False
    return True
