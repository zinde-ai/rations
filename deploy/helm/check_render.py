"""Checks the objects `helm template` renders for the rations chart.

Reads the rendered YAML on stdin; the argument names the scenario (see test.sh).
"""

import json
import re
import sys

import yaml


def fail(message):
    print("FAIL: " + message, file=sys.stderr)
    sys.exit(1)


def expect(condition, message):
    if not condition:
        fail(message)


def env_of(statefulset):
    containers = statefulset["spec"]["template"]["spec"]["containers"]
    expect(len(containers) == 1, "one container per pod")
    env = {e["name"]: e for e in containers[0]["env"]}
    expect(len(env) == len(containers[0]["env"]), "every variable once")
    return env


def statefulsets(docs):
    return {d["metadata"]["name"]: d for d in docs if d["kind"] == "StatefulSet"}


def check_grown(docs, before_file):
    """The render on stdin has more partitions than the one in `before_file`: the StatefulSets of
    both are the same, so nothing that runs is restarted."""
    with open(before_file) as f:
        before = statefulsets(d for d in yaml.safe_load_all(f) if d)
    after = statefulsets(docs)
    expect(len(before) >= 1 and len(after) > len(before), "partitions were added")
    for name, sts in before.items():
        expect(after.get(name) == sts, name + " changes when partitions are added")


def check_scaled(docs, before_file):
    """The render on stdin has other `replicas` than the one in `before_file`: the pod templates are
    the same."""
    with open(before_file) as f:
        before = statefulsets(d for d in yaml.safe_load_all(f) if d)
    after = statefulsets(docs)
    expect(sorted(before) == sorted(after) and before, "the same partitions")
    for name, sts in before.items():
        expect(after[name]["spec"]["replicas"] != sts["spec"]["replicas"], name + ": replicas")
        expect(
            after[name]["spec"]["template"] == sts["spec"]["template"],
            name + ": the pod template changes with replicas",
        )


def check_metrics(docs, service="rel", attributes="service.namespace=$(POD_NAMESPACE)"):
    """Every pod sends its metrics, and names the release and the namespace, or what `extraEnv` says."""
    sets = statefulsets(docs)
    expect(len(sets) == 2, "two partitions")
    for name, sts in sets.items():
        env = env_of(sts)
        for variable, value in {
            "RATIONS_METRICS_OTLP_ENDPOINT": "http://otel:4318/v1/metrics",
            "RATIONS_METRICS_INTERVAL_SECS": "30",
            "OTEL_SERVICE_NAME": service,
            "OTEL_RESOURCE_ATTRIBUTES": attributes,
        }.items():
            got = env.get(variable, {}).get("value")
            expect(got == value, "%s: %s is %s" % (name, variable, got))


def check_scrape(docs, port):
    """The pods of every partition have the port and listen on it, also those that the controller makes."""
    added = by_name(docs)[("ConfigMap", "rel-partition-template")]["data"]["statefulset"]
    for sts in [*statefulsets(docs).values(), json.loads(added)]:
        name = sts["metadata"]["name"]
        ports = {p["name"]: p["containerPort"] for p in sts["spec"]["template"]["spec"]["containers"][0]["ports"]}
        expect(ports == {"grpc": 50051, "metrics": int(port)}, "%s: ports %s" % (name, ports))
        listen = env_of(sts).get("RATIONS_METRICS_LISTEN", {}).get("value")
        expect(listen == "0.0.0.0:" + port, "%s: it listens on %s" % (name, listen))
    for service in (d for d in docs if d["kind"] == "Service"):
        expect([p["name"] for p in service["spec"]["ports"]] == ["grpc"], "a Service has the metrics port")


HOOK = "helm.sh/hook"


def by_name(docs):
    named = {(d["kind"], d["metadata"]["name"]): d for d in docs}
    expect(len(named) == len(docs), "every object once")
    return named


def uninstall_job(docs):
    """The Job of the uninstall. Its name changes with its pod, which nobody can change in a Job."""
    jobs = [d for d in docs if d["kind"] == "Job"]
    expect(len(jobs) == 1, "one Job")
    name = jobs[0]["metadata"]["name"]
    expect(re.fullmatch("rel-remove-[0-9a-f]{5}", name), "name of the Job: " + name)
    return jobs[0]


def check_no_rights_by_accident(role):
    """An empty list of names would mean all objects, and only `create` cannot be limited."""
    for rule in role["rules"]:
        names = rule.get("resourceNames")
        expect(names or (names is None and rule["verbs"] == ["create"]), "rule %s" % rule)


def names_for(role, resource, verb):
    rules = [r for r in role["rules"] if resource in r["resources"] and verb in r["verbs"]]
    return sorted(name for r in rules for name in r.get("resourceNames", ["*"]))


def of_controller(statefulset, layout):
    """The StatefulSet of the chart as the controller makes it: these two variables come from its own
    layout, and no other."""
    own = json.loads(json.dumps(statefulset))
    for env in own["spec"]["template"]["spec"]["containers"][0]["env"]:
        if env["name"] in ("RATIONS_PARTITIONS", "RATIONS_LAYOUT_PEERS"):
            ref = env["valueFrom"]["configMapKeyRef"]
            expect(ref["name"] == layout, env["name"] + " comes from the layout of the chart")
            ref["name"] = layout + "-added"
    return own


def check_autogrow(docs, without_file):
    """The render on stdin has autoGrow with a maximum of 4, the one in `without_file` has it off; both
    have 2 partitions. The controller is added and nothing else changes; the template that it gets is
    what the chart itself renders for a partition."""
    with open(without_file) as f:
        without = by_name([d for d in yaml.safe_load_all(f) if d])
    after = by_name(docs)
    for key, doc in without.items():
        expect(after.get(key) == doc, "%s changes with autoGrow" % (key,))
    hooks = {k: d for k, d in after.items() if HOOK in d["metadata"].get("annotations", {})}
    added = sorted(k for k in after if k not in without and k not in hooks)
    expect(
        added
        == sorted(
            [("ConfigMap", "rel-partition-template")]
            + [("PodDisruptionBudget", "rel-p2"), ("PodDisruptionBudget", "rel-p3")]
            + [(kind, "rel-controller") for kind in ("Deployment", "Role", "RoleBinding", "ServiceAccount")]
        ),
        "added %s" % added,
    )

    order = [d["metadata"]["name"] for d in docs if d["kind"] == "ConfigMap"]
    expect(order == ["rel-layout", "rel-partition-template"], "the layout is written first: %s" % order)

    data = after[("ConfigMap", "rel-partition-template")]["data"]
    fill = lambda key: data[key].replace("__PARTITION__", "1")
    expect(json.loads(fill("service")) == after[("Service", "rel-p1")], "the Service of the template")
    own = of_controller(after[("StatefulSet", "rel-p1")], "rel-layout")
    for doc in docs:
        if doc["kind"] == "StatefulSet" or "rations.io/partition" in doc["metadata"].get("labels", {}):
            made_from = doc["metadata"]["annotations"].get("rations.io/template-hash")
            expect(made_from == "", doc["metadata"]["name"] + " says that it was made from no template")
    expect(json.loads(fill("statefulset")) == own, "the StatefulSet of the template")
    pods = after[("ConfigMap", "rel-layout")]["data"]["pods"].split(";")
    expect(fill("pods") == pods[1], "the pods of the template")

    deployment = after[("Deployment", "rel-controller")]["spec"]
    expect(deployment["replicas"] == 1 and deployment["strategy"]["type"] == "Recreate", "one pod")
    pod = deployment["template"]
    data_pod = after[("StatefulSet", "rel-p0")]["spec"]["template"]["spec"]
    job = uninstall_job(docs)["spec"]
    expect(job["ttlSecondsAfterFinished"] > 300, "the log of a failed Job can be read")
    expect("--release=rel" in job["template"]["spec"]["containers"][0]["args"], "the Job knows its release")
    expect(job["activeDeadlineSeconds"] < 300, "the Job ends before Helm stops waiting")
    for labels in (pod["metadata"]["labels"], job["template"]["metadata"]["labels"]):
        for name in ("rel", "rel-headless"):
            selector = after[("Service", name)]["spec"]["selector"]
            expect(not selector.items() <= labels.items(), "Service %s selects the controller" % name)
    # That is for the volume, which only the data pods have.
    data_pod = {**data_pod, "securityContext": dict(data_pod["securityContext"])}
    data_pod["securityContext"].pop("fsGroup")
    for spec in (pod["spec"], job["template"]["spec"]):
        for key in ("securityContext", "nodeSelector", "tolerations", "imagePullSecrets"):
            expect(spec[key] == data_pod[key], key)
        expect("affinity" not in spec and "topologySpreadConstraints" not in spec, "no spreading")
        container = spec["containers"][0]
        for key in ("image", "imagePullPolicy", "securityContext"):
            expect(container[key] == data_pod["containers"][0][key], key)
        expect("env" not in container, "no extraEnv")
    args = pod["spec"]["containers"][0]["args"]
    for arg in ("--release=rel", "--namespace=ns", "--endpoint=http://rel:50051", "--max-partitions=4"):
        expect(arg in args, "%s in %s" % (arg, args))

    role = after[("Role", "rel-controller")]
    check_no_rights_by_accident(role)
    for resource in ("statefulsets", "services"):
        for verb in ("get", "patch"):
            expect(names_for(role, resource, verb) == ["rel-p2", "rel-p3"], "%s %s" % (verb, resource))
    expect(names_for(role, "configmaps", "update") == ["rel-layout-added"], "update of ConfigMaps")
    expect(not any("delete" in r["verbs"] for r in role["rules"]), "the controller deletes nothing")

    kinds = {"ServiceAccount": "-5", "Role": "-5", "RoleBinding": "-5", "Job": "0"}
    job_name = uninstall_job(docs)["metadata"]["name"]
    names = {kind: job_name if kind == "Job" else "rel-remove-added" for kind in kinds}
    expect(sorted(hooks) == sorted(names.items()), "hooks %s" % sorted(hooks))
    for (kind, _), doc in hooks.items():
        expect(
            doc["metadata"]["annotations"]
            == {
                HOOK: "post-delete",
                "helm.sh/hook-weight": kinds[kind],
                "helm.sh/hook-delete-policy": "before-hook-creation,hook-succeeded",
            },
            kind + ": hook",
        )
    role = hooks[("Role", "rel-remove-added")]
    check_no_rights_by_accident(role)
    for resource in ("statefulsets", "services"):
        expect(names_for(role, resource, "delete") == ["rel-p1", "rel-p2", "rel-p3"], "delete " + resource)
    # It looks whose they are first; partition 0 it only looks at.
    expect(names_for(role, "services", "get") == ["rel-p1", "rel-p2", "rel-p3"], "get services")
    expect(names_for(role, "statefulsets", "get") == ["rel-p0", "rel-p1", "rel-p2", "rel-p3"], "get statefulsets")
    expect(names_for(role, "configmaps", "delete") == ["rel-layout-added"], "delete of ConfigMaps")
    accounts = {
        "controller": pod["spec"]["serviceAccountName"],
        "remove-added": job["template"]["spec"]["serviceAccountName"],
    }
    for name, account in accounts.items():
        expect(account == "rel-" + name, "account " + account)
        subject = after[("RoleBinding", "rel-" + name)]["subjects"][0]
        expect(subject["name"] == account, "the binding names " + account)


def check_template(docs):
    """Whatever the values are, the template filled in for partition 1 is the partition 1 of the chart."""
    named = by_name(docs)
    layout = next(n for k, n in named if k == "ConfigMap" and n.endswith("-layout"))
    name = layout[: -len("-layout")]
    data = named[("ConfigMap", name + "-partition-template")]["data"]
    fill = lambda key: data[key].replace("__PARTITION__", "1")
    own = of_controller(named[("StatefulSet", name + "-p1")], layout)
    expect(json.loads(fill("statefulset")) == own, "the StatefulSet of the template")
    expect(json.loads(fill("service")) == named[("Service", name + "-p1")], "the Service of the template")
    release = named[("ConfigMap", layout)]["metadata"]["labels"]["app.kubernetes.io/instance"]
    for key in ("service", "statefulset"):
        # By these the controller knows its partitions.
        labels = json.loads(fill(key))["metadata"]["labels"]
        expect(labels.get("app.kubernetes.io/instance") == release, key + " of the template: the release")
        expect(labels.get("rations.io/partition") == "1", key + " of the template: the partition")
    expect(fill("pods") == named[("ConfigMap", layout)]["data"]["pods"].split(";")[1], "the pods of the template")


def check_controller_args(docs, *wanted):
    """Every flag has a value that the controller can read, and the `wanted` ones are there."""
    args = by_name(docs)[("Deployment", "rel-controller")]["spec"]["template"]["spec"]["containers"][0]["args"]
    for arg in wanted:
        expect(arg in args, "%s in %s" % (arg, args))
    for arg in args:
        flag, _, value = arg.partition("=")
        if flag in ("--max-partitions", "--threshold-percent", "--for-seconds"):
            expect(value.isdigit(), "the controller does not start with " + arg)


def check_repeated_env(docs):
    """Server-side apply refuses a variable that is there twice: in the template the last one counts, as
    in a pod, and those that others refer to stay first."""
    data = by_name(docs)[("ConfigMap", "rel-partition-template")]["data"]
    env = env_of(json.loads(data["statefulset"]))
    expect(list(env)[:2] == ["POD_NAME", "POD_NAMESPACE"], "pod vars come first")
    expect("valueFrom" in env["POD_NAME"], "POD_NAME is that of the chart")
    expect(env["RATIONS_SHARDS"]["value"] == "2", "the last RATIONS_SHARDS")
    expect(env["RATIONS_ELECTION"]["value"] == "kubernetes", "the others stay")


def check_number_accounts(docs):
    """Accounts whose names have digits only are text everywhere."""
    named = by_name(docs)
    accounts = [n for k, n in named if k == "ServiceAccount"]
    expect(sorted(accounts) == ["1000000", "2000000", "rel-remove-added"], "accounts %s" % accounts)
    for doc in docs:
        spec = doc.get("spec", {}).get("template", {}).get("spec", {})
        subjects = [s["name"] for s in doc.get("subjects", [])]
        for name in [spec.get("serviceAccountName", "rel-remove-added")] + subjects:
            expect(name in accounts, "account %r" % name)


def check_full_max(docs, partitions):
    """There is no partition left that the controller may add, and none that it added."""
    check_disruption(docs, partitions)
    for name in ("rel-controller", "rel-remove-added"):
        check_no_rights_by_accident(by_name(docs)[("Role", name)])


def check_disruption(docs, partitions):
    """There are budgets of one pod for so many partitions, and each pod is matched by that of its own only."""
    names = ["rel-p%d" % p for p in range(int(partitions))]
    budgets = [d for d in docs if d["kind"] == "PodDisruptionBudget"]
    expect(sorted(b["metadata"]["name"] for b in budgets) == names, "budgets, not for %s" % names)
    for budget in budgets:
        name = budget["metadata"]["name"]
        expect(budget["apiVersion"] == "policy/v1", name + ": version")
        labels = {
            "app.kubernetes.io/name": "rations",
            "app.kubernetes.io/instance": "rel",
            "rations.io/partition": name[len("rel-p") :],
        }
        want = {"maxUnavailable": 1, "selector": {"matchLabels": labels}}
        expect(budget["spec"] == want, "%s: %s" % (name, budget["spec"]))
    for doc in docs:
        if doc["kind"] in ("StatefulSet", "Deployment", "Job"):
            pod = doc["spec"]["template"]["metadata"]["labels"].items()
            found = [b["metadata"]["name"] for b in budgets if b["spec"]["selector"]["matchLabels"].items() <= pod]
            own = [doc["metadata"]["name"]] if budgets and doc["kind"] == "StatefulSet" else []
            expect(found == own, "%s is matched by the budgets %s" % (doc["metadata"]["name"], found))


def check_network_policy(docs, port="", controller="", clients="[]"):
    """There is no NetworkPolicy without a port. With one the policy opens only that port of the data pods, to
    themselves, to the controller if it is named, and to the clients."""
    policies = [d for d in docs if d["kind"] == "NetworkPolicy"]
    expect(len(policies) == (1 if port else 0), "%d NetworkPolicies" % len(policies))
    if not port:
        return
    data = {"app.kubernetes.io/name": "rations", "app.kubernetes.io/instance": "rel"}
    peers = [{"podSelector": {"matchLabels": data}}]
    if controller:
        pod = by_name(docs)[("Deployment", controller)]["spec"]["selector"]
        peers.append({"podSelector": pod})
    want = {
        "podSelector": {"matchLabels": data},
        "policyTypes": ["Ingress"],
        "ingress": [{"ports": [{"protocol": "TCP", "port": int(port)}], "from": peers + json.loads(clients)}],
    }
    expect(policies[0]["spec"] == want, "NetworkPolicy %s" % policies[0]["spec"])


def check_same_sets(docs, before_file):
    """The StatefulSets are those of the render in `before_file`, so no pod restarts."""
    with open(before_file) as f:
        before = statefulsets(d for d in yaml.safe_load_all(f) if d)
    expect(before and statefulsets(docs) == before, "a StatefulSet changes")


def check_own_account(docs):
    """The user makes the accounts and the Roles."""
    named = by_name(docs)
    kinds = {kind for kind, _ in named}
    expect(not kinds & {"ServiceAccount", "Role", "RoleBinding"}, "kinds %s" % sorted(kinds))
    pods = [named[("Deployment", "rel-controller")], uninstall_job(docs)]
    for doc in pods:
        expect(doc["spec"]["template"]["spec"]["serviceAccountName"] == "mine", doc["kind"])


def main():
    scenario = sys.argv[1]
    docs = [d for d in yaml.safe_load_all(sys.stdin) if d]
    checks = {
        "grown": check_grown,
        "scaled": check_scaled,
        "autogrow": check_autogrow,
        "template": check_template,
        "controller_args": check_controller_args,
        "repeated_env": check_repeated_env,
        "number_accounts": check_number_accounts,
        "full_max": check_full_max,
        "own_account": check_own_account,
        "disruption": check_disruption,
        "network_policy": check_network_policy,
        "same_sets": check_same_sets,
        "scrape": check_scrape,
    }
    if scenario in checks:
        checks[scenario](docs, *sys.argv[2:])
        print("ok: " + scenario)
        return
    if scenario == "metrics":
        check_metrics(docs, *sys.argv[2:])
        print("ok: metrics")
        return
    by_kind = {}
    for doc in docs:
        by_kind.setdefault(doc["kind"], []).append(doc)

    if scenario == "defaults":
        partitions, replicas, full = 1, 3, False
    else:
        partitions, replicas, full = 3, 2, True

    # P StatefulSets with R replicas each, named <release>-p<n>.
    sets = {s["metadata"]["name"]: s for s in by_kind.get("StatefulSet", [])}
    expect(
        sorted(sets) == sorted("rel-p%d" % p for p in range(partitions)),
        "StatefulSets %s" % sorted(sets),
    )
    for name, sts in sets.items():
        expect(sts["spec"]["replicas"] == replicas, name + ": replicas")
        expect(sts["spec"]["serviceName"] == name, name + ": serviceName")
        expect(sts["metadata"]["namespace"] == "ns", name + ": namespace")

    # Services: one headless per partition, one client Service over all pods.
    services = {s["metadata"]["name"]: s for s in by_kind.get("Service", [])}
    expect(
        sorted(services)
        == sorted(["rel", "rel-headless"] + ["rel-p%d" % p for p in range(partitions)]),
        "Services %s" % sorted(services),
    )
    for p in range(partitions):
        svc = services["rel-p%d" % p]["spec"]
        expect(svc["clusterIP"] == "None", "partition %d Service is headless" % p)
        expect(svc["publishNotReadyAddresses"] is True, "headless publishes not-ready pods")
        expect(svc["selector"]["rations.io/partition"] == str(p), "headless selector")
    client = services["rel"]["spec"]
    expect("clusterIP" not in client, "client Service is not headless")
    expect("rations.io/partition" not in client["selector"], "client Service spans partitions")
    expect(client["ports"][0]["port"] == 50051, "client port")
    # The headless client Service (T223): ready pods of every partition, for client-side balancing.
    headless = services["rel-headless"]["spec"]
    expect(headless["clusterIP"] == "None", "client headless Service is headless")
    expect("publishNotReadyAddresses" not in headless, "client headless Service lists ready pods only")
    expect("rations.io/partition" not in headless["selector"], "client headless Service spans partitions")
    expect(headless["selector"] == client["selector"], "client Services select the same pods")
    expect(headless["ports"][0]["port"] == 50051, "client headless port")

    # RBAC for Leases, bound to the pods' ServiceAccount.
    expect(len(by_kind.get("ServiceAccount", [])) == 1, "one ServiceAccount")
    account = by_kind["ServiceAccount"][0]
    role = by_kind["Role"][0]
    expect(
        any(
            "leases" in r["resources"] and "coordination.k8s.io" in r["apiGroups"]
            and {"get", "create", "update"} <= set(r["verbs"])
            for r in role["rules"]
        ),
        "Role grants get/create/update on leases",
    )
    # The slot table: only `create` goes beyond its name, because Kubernetes cannot limit it.
    on_configmaps = [r for r in role["rules"] if "configmaps" in r["resources"]]
    expect(
        sorted((r.get("resourceNames", []), sorted(r["verbs"])) for r in on_configmaps)
        == [([], ["create"]), (["rel-slots"], ["get", "update", "watch"])]
        and all(r["apiGroups"] == [""] for r in on_configmaps),
        "Role on ConfigMaps: %s" % on_configmaps,
    )
    binding = by_kind["RoleBinding"][0]
    expect(binding["roleRef"]["name"] == role["metadata"]["name"], "binding names the Role")
    expect(
        binding["subjects"][0]["name"] == account["metadata"]["name"]
        and binding["subjects"][0]["namespace"] == "ns",
        "binding names the ServiceAccount",
    )

    domain = "cluster.example" if full else "cluster.local"
    expected_peers = ";".join(
        ",".join(
            "rel-p%d-%d.rel-p%d.ns.svc.%s:50051" % (p, i, p, domain)
            for i in range(replicas)
        )
        for p in range(partitions)
    )

    # The chart makes the layout; the pods make the slot table.
    configs = {c["metadata"]["name"]: c for c in by_kind.get("ConfigMap", [])}
    expect(sorted(configs) == ["rel-layout"], "ConfigMaps %s" % sorted(configs))
    expect(
        configs["rel-layout"]["data"] == {"partitions": str(partitions), "pods": expected_peers},
        "layout %s" % configs["rel-layout"]["data"],
    )

    for p in range(partitions):
        sts = sets["rel-p%d" % p]
        pod = sts["spec"]["template"]["spec"]
        container = pod["containers"][0]
        env = env_of(sts)
        plain = {k: v.get("value") for k, v in env.items()}

        # Values reach the pod's configuration.
        expect(plain["RATIONS_ELECTION"] == "kubernetes", "election on")
        expect(plain["RATIONS_PARTITION"] == str(p), "partition number")
        for name, key in [("RATIONS_PARTITIONS", "partitions"), ("RATIONS_LAYOUT_PEERS", "pods")]:
            expect(
                env[name].get("valueFrom") == {"configMapKeyRef": {"name": "rel-layout", "key": key}},
                name + " comes from the layout",
            )
        expect("RATIONS_PARTITION_PEERS" not in env, "no pod addresses in the template")
        expect(plain["RATIONS_SLOT_TABLE_NAME"] == "rel-slots", "slot table name")
        expect(plain["RATIONS_LEASE_NAME"] == "rel-p%d-leader" % p, "lease name")
        expect(plain["RATIONS_LEASE_NAMESPACE"] == "$(POD_NAMESPACE)", "lease namespace")
        expect(plain["RATIONS_NODE_NAME"] == "$(POD_NAME)", "node name")
        expect(
            plain["RATIONS_ADVERTISE_ADDR"]
            == "$(POD_NAME).rel-p%d.$(POD_NAMESPACE).svc.%s:50051" % (p, domain),
            "advertise address",
        )
        names = [e["name"] for e in container["env"]]
        expect(names[:2] == ["POD_NAME", "POD_NAMESPACE"], "pod vars come first")
        expect(len(names) == len(set(names)), "no duplicate env names")
        expect(plain["RATIONS_LISTEN"] == "0.0.0.0:50051", "listen")
        expect(plain["RATIONS_LEASE_DURATION_MS"] == "2000", "lease duration")
        expect(plain["RATIONS_LEASE_RENEW_MS"] == "500", "lease renew")
        expect(plain["RATIONS_ORPHAN_RESTORE_MS"] == "60000", "orphan restore")
        expect(plain["RATIONS_EXPIRY_TICK_MS"] == "100", "expiry tick")

        if not full:
            expect(plain["RATIONS_DEFAULT_ACKS"] == "leader", "default acks")
            expect(plain["RATIONS_MIN_INSYNC_REPLICAS"] == "1", "min insync")
            expect(plain["RATIONS_REPLICA_LAG_MAX_MS"] == "10000", "lag max")
            expect(plain["RATIONS_ACK_TIMEOUT_MS"] == "30000", "ack timeout")
            expect("RATIONS_S3_BUCKET" not in plain, "no bucket, no sink")
            expect("envFrom" not in container, "no secret without a bucket")
            expect("RATIONS_SHARDS" not in plain, "shards left to the server")
            expect(plain["RATIONS_MEMORY_GUARD_PERCENT"] == "25", "memory guard")
            expect(plain["RATIONS_MEMORY_WARN_PERCENT"] == "70", "memory warning")
            expect(container["image"] == "rations-server:0.1.0", "image " + container["image"])
            expect(account["metadata"].get("annotations") is None, "no annotations")
        else:
            expect(plain["RATIONS_DEFAULT_ACKS"] == "all", "default acks")
            expect(plain["RATIONS_MIN_INSYNC_REPLICAS"] == "1", "min insync")
            expect(plain["RATIONS_REPLICA_LAG_MAX_MS"] == "5000", "lag max")
            expect(plain["RATIONS_S3_BUCKET"] == "my-bucket", "bucket")
            expect(plain["RATIONS_S3_PREFIX"] == "pre", "prefix")
            expect(plain["RATIONS_S3_REGION"] == "eu-west-1", "region")
            expect(plain["RATIONS_S3_ENDPOINT"] == "http://minio:9000", "endpoint")
            expect(plain["RATIONS_CLUSTER_NAME"] == "rel", "cluster name defaults to the release")
            expect(plain["RATIONS_SEGMENT_BYTES"] == "8388608", "segment bytes (no exponent)")
            expect(plain["RATIONS_SNAPSHOTS_KEPT"] == "5", "snapshots kept")
            expect(plain["RATIONS_SHARDS"] == "16", "shards")
            expect(plain["RATIONS_MEMORY_GUARD_PERCENT"] == "10", "memory guard")
            expect(plain["RATIONS_MEMORY_WARN_PERCENT"] == "60", "memory warning")
            expect(container["image"] == "reg/rations:v9", "image " + container["image"])
            expect(
                container["envFrom"] == [{"secretRef": {"name": "s3-creds"}}],
                "S3 credentials come from the Secret",
            )
            expect(
                account["metadata"]["annotations"]["eks.amazonaws.com/role-arn"]
                == "arn:aws:iam::1:role/r",
                "role annotation on the ServiceAccount",
            )
            expect(container["resources"]["limits"]["memory"] == "4Gi", "resources")

        # Probes and hardening.
        expect(container["readinessProbe"]["grpc"]["port"] == 50051, "readiness probe")
        expect("service" not in container["readinessProbe"]["grpc"], "readiness uses the overall status")
        expect(container["livenessProbe"]["grpc"]["service"] == "rations.v1.Replication", "liveness probe")
        expect("startupProbe" in container, "startup probe")
        expect(pod["serviceAccountName"] == account["metadata"]["name"], "pod uses the ServiceAccount")
        expect(pod["securityContext"]["runAsNonRoot"] is True, "non-root")
        expect(container["securityContext"]["readOnlyRootFilesystem"] is True, "read-only root")
        expect(sts["spec"]["podManagementPolicy"] == "Parallel", "parallel pod management")

    print("ok: " + scenario)


main()
