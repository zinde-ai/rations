#!/usr/bin/env bash
# A real Prometheus scrapes the pods of the chart on a `kind` cluster of its own, and the alerts run on what it gets.
#
# The chart has 2 partitions x 2 pods with `metrics.scrapePort` and a controller, which has no metrics. Prometheus
# finds the pods with the scrape config of docs/OPERATIONS.md: the YAML block of the guide with `scrape_configs` and
# `kubernetes_sd_configs`. It is used as it stands, for the release `shop` in the namespace `rations`. The rules are
# deploy/alerts/rations.yaml as it is. Each data pod has to be up, with its `job` and `instance`, each rule has to be
# evaluated without an error, and RationsPartitionNearlyFull has to fire for partition 0 once the pods are filled
# above a low `server.memoryWarnPercent`, not before.
#
# `test.sh` has a step like this for a cluster that you name. This one needs no helm and no cluster.
#
# Needs: bash, docker, kind, kubectl, curl, cargo, python3 with PyYAML, and either helm or docker (then the alpine/helm
# image renders the chart). Your own Kubernetes settings are not touched. Usage: deploy/helm/scrape_test.sh
#
# Environment (all optional):
#   IMAGE                 server image (default rations-server:scrape); built from the Dockerfile at the repository
#                         root unless SKIP_BUILD=1 (then it must exist locally)
#   CLUSTER               kind cluster name (default rations-scrape); one that is left from before is deleted
#   NODE_IMAGE            kind node image (default kindest/node:v1.32.2)
#   PROMETHEUS_IMAGE_TAG  tag of prom/prometheus (default v3.5.0)
#   HELM_IMAGE_TAG        alpine/helm tag used when helm is not installed (default 3.16.3)
set -euo pipefail

for tool in docker kind kubectl curl cargo python3; do
  command -v "$tool" >/dev/null 2>&1 || { echo "need $tool on the PATH" >&2; exit 2; }
done
python3 -c 'import yaml' 2>/dev/null || { echo "need python3 with PyYAML" >&2; exit 2; }

IMAGE="${IMAGE:-rations-server:scrape}"
CLUSTER="${CLUSTER:-rations-scrape}"
NODE_IMAGE="${NODE_IMAGE:-kindest/node:v1.32.2}"
PROMETHEUS="prom/prometheus:${PROMETHEUS_IMAGE_TAG:-v3.5.0}"
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../.." && pwd)"
NS=rations
RELEASE=shop

started_cluster=0
forwards=""
tmp="$(mktemp -d "${TMPDIR:-/tmp}/rations-scrape.XXXXXX")"
# Not the user's own file: kind writes the new cluster into it.
export KUBECONFIG="$tmp/kubeconfig"
k() { kubectl --context "kind-$CLUSTER" -n "$NS" "$@"; }
prometheus_k() { kubectl --context "kind-$CLUSTER" -n monitoring "$@"; }

cleanup() {
  local status=$? pid
  for pid in $forwards; do kill "$pid" 2>/dev/null || true; done
  [ "$started_cluster" = 0 ] || kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
  rm -rf "$tmp"
  exit "$status"
}
trap cleanup EXIT
fail() {
  echo "SCRAPE FAIL: $*" >&2
  if [ "$started_cluster" = 1 ]; then
    k get pods -o wide >&2 || true
    k logs --prefix --tail=10 -l app.kubernetes.io/name=rations >&2 || true
    prometheus_k logs --tail=20 deployment/prometheus >&2 || true
  fi
  exit 1
}

echo "== the scrape config of the guide"
python3 -I - "$root/docs/OPERATIONS.md" >"$tmp/prometheus.yml" <<'PY' ||
import json, re, sys, textwrap
import yaml
text = open(sys.argv[1], encoding="utf-8").read()
found = []
for _, block in re.findall(r"^( *)```ya?ml\n(.*?)^\1```", text, re.M | re.S):
    if "scrape_configs" in block and "kubernetes_sd_configs" in block:
        found.append(yaml.safe_load(textwrap.dedent(block)))
if len(found) != 1 or not isinstance(found[0], dict) or not found[0].get("scrape_configs"):
    sys.exit("docs/OPERATIONS.md has %d YAML blocks with `scrape_configs` and `kubernetes_sd_configs`, not 1" % len(found))
# JSON is YAML too. Only what is not about the pods is added.
json.dump({
    "global": {"scrape_interval": "2s", "scrape_timeout": "2s", "evaluation_interval": "2s"},
    "rule_files": ["/etc/prometheus/rations.yaml"],
    "scrape_configs": found[0]["scrape_configs"],
}, sys.stdout, indent=1)
PY
  fail "the guide has no scrape config for the pods"

echo "== the images and the tool that stores records"
if [ "${SKIP_BUILD:-0}" != 1 ]; then
  docker build -q -f "$root/Dockerfile" -t "$IMAGE" "$root" >/dev/null || fail "the server image is not built"
fi
docker image inspect "$PROMETHEUS" >/dev/null 2>&1 || docker pull -q "$PROMETHEUS" >/dev/null
records="$(cd "$root" && cargo build --locked -q -p rations-client --example records --message-format=json |
  python3 -I -c 'import json, sys
for line in sys.stdin:
    message = json.loads(line)
    if message.get("target", {}).get("name") == "records" and message.get("executable"):
        print(message["executable"])')"

echo "== the kind cluster $CLUSTER"
kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
started_cluster=1
kind create cluster -q --name "$CLUSTER" --image "$NODE_IMAGE" --wait 120s || fail "no cluster"
for image in "$IMAGE" "$PROMETHEUS"; do
  # `kind load` breaks with the containerd image store of recent Docker versions.
  docker save "$image" | docker exec -i "$CLUSTER-control-plane" ctr -n k8s.io images import - >/dev/null ||
    fail "cannot load the image $image"
done

echo "== the chart: 2 partitions x 2 pods with a scrape port"
# The guard closes at 64 MiB. The controller may add no partition.
values=(--no-hooks --namespace "$NS" --set metrics.scrapePort=9464 --set partitions=2 --set replicas=2
  --set "image.repository=${IMAGE%:*}" --set "image.tag=${IMAGE##*:}" --set image.pullPolicy=Never
  --set resources.requests.cpu=10m --set resources.requests.memory=32Mi --set resources.limits.memory=256Mi
  --set server.memoryWarnPercent=20 --set autoGrow.enabled=true --set autoGrow.maxPartitions=2)
if command -v helm >/dev/null 2>&1; then
  helm template "$RELEASE" "$here/rations" "${values[@]}" >"$tmp/chart.yaml"
else
  docker run --rm -v "$here:/work:ro" -w /work "alpine/helm:${HELM_IMAGE_TAG:-3.16.3}" \
    template "$RELEASE" rations "${values[@]}" >"$tmp/chart.yaml"
fi || fail "the chart is not rendered"
kubectl --context "kind-$CLUSTER" create namespace "$NS" >/dev/null
k apply -f "$tmp/chart.yaml" >/dev/null || fail "kubectl apply"

echo "== Prometheus, in a namespace of its own"
kubectl --context "kind-$CLUSTER" create namespace monitoring >/dev/null
prometheus_k create configmap prometheus --from-file="$tmp/prometheus.yml" \
  --from-file="$root/deploy/alerts/rations.yaml" >/dev/null
prometheus_k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: ServiceAccount
metadata: {name: prometheus}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata: {name: prometheus}
rules:
  - {apiGroups: [""], resources: [pods, nodes, namespaces, services, endpoints], verbs: [get, list, watch]}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata: {name: prometheus}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: prometheus}
subjects: [{kind: ServiceAccount, name: prometheus, namespace: monitoring}]
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: prometheus}
spec:
  selector: {matchLabels: {app: prometheus}}
  template:
    metadata: {labels: {app: prometheus}}
    spec:
      serviceAccountName: prometheus
      containers:
        - name: prometheus
          image: $PROMETHEUS
          imagePullPolicy: Never
          args: [--config.file=/etc/prometheus/prometheus.yml]
          readinessProbe: {httpGet: {path: /-/ready, port: 9090}}
          volumeMounts: [{name: config, mountPath: /etc/prometheus}]
      volumes: [{name: config, configMap: {name: prometheus}}]
YAML
for p in 0 1; do
  k rollout status "statefulset/$RELEASE-p$p" --timeout=180s >/dev/null || fail "partition $p is not ready"
done
prometheus_k rollout status deployment/prometheus --timeout=120s >/dev/null || fail "Prometheus is not ready"

# Sets `url` to an address on this machine that leads to the port.
forward() { # namespace, what, port
  local out="$tmp/forward.$3" port="" i
  kubectl --context "kind-$CLUSTER" -n "$1" port-forward "$2" ":$3" >"$out" 2>&1 &
  forwards="$forwards $!"
  for i in $(seq 100); do
    port="$(sed -n 's/^Forwarding from 127.0.0.1:\([0-9]*\) .*/\1/p' "$out")"
    [ -z "$port" ] || break
    sleep 0.1
  done
  [ -n "$port" ] || fail "no port-forward to $2: $(cat "$out")"
  url="http://127.0.0.1:$port"
}
forward monitoring deployment/prometheus 9090
prometheus="$url"
forward "$NS" "pod/$RELEASE-p0-0" 50051
ask() { curl -sSf --noproxy '*' --max-time 10 --get "$@"; }

# Runs the command until it succeeds; what it printed last is in `answer`.
answer=""
wait_for() { # seconds, what, command...
  local deadline=$((SECONDS + $1)) what=$2
  shift 2
  until answer="$("$@" 2>&1)"; do
    [ "$SECONDS" -lt "$deadline" ] || fail "timed out: $what (last answer: ${answer:-none})"
    sleep 1
  done
}

all_up() {
  ask "$prometheus/api/v1/query" --data-urlencode 'query=up' | python3 -I -c 'import json, sys
job, pods = sys.argv[1], sorted(sys.argv[2:])
found = sorted((s["metric"]["instance"], s["metric"]["job"], s["value"][1]) for s in json.load(sys.stdin)["data"]["result"])
print("up:", found)
sys.exit(found != [(pod, job, "1") for pod in pods])' "$NS/$RELEASE" "$RELEASE"-p{0,1}-{0,1}
}
# Every rule of the file has been evaluated, and none with an error.
rules_work() {
  ask "$prometheus/api/v1/rules" | python3 -I -c 'import json, sys
import yaml
want = [r["alert"] for g in yaml.safe_load(open(sys.argv[1]))["groups"] for r in g["rules"]]
found = [r for g in json.load(sys.stdin)["data"]["groups"] for r in g["rules"]]
print([(r["name"], r["health"], r.get("lastError", "")) for r in found])
ok = all(r["health"] == "ok" and not r.get("lastError") for r in found)
sys.exit(not ok or [r["name"] for r in found] != want)' "$root/deploy/alerts/rations.yaml"
}
# The value of the metric for partition 0, from its master.
nearly_full() {
  ask "$prometheus/api/v1/query" \
    --data-urlencode 'query=max(rations_partition_nearly_full{rations_partition="0"})' |
    python3 -I -c 'import json, sys
found = [s["value"][1] for s in json.load(sys.stdin)["data"]["result"]]
print(*found)
sys.exit(found != [sys.argv[1]])' "$1"
}
# The state of the alert for partition 0 of this release, with the alerts of others as an error.
fires() {
  ask "$prometheus/api/v1/alerts" | python3 -I -c 'import json, sys
found = [a for a in json.load(sys.stdin)["data"]["alerts"] if a["labels"]["alertname"] == "RationsPartitionNearlyFull"]
print([(a["state"], a["labels"]) for a in found])
own = [a for a in found if a["labels"]["rations_partition"] == "0" and a["labels"]["job"] == sys.argv[1]]
sys.exit([a["state"] for a in own] != ["firing"])' "$NS/$RELEASE"
}

echo "== every data pod is up, and nothing else is scraped"
wait_for 90 "up is 1 for every data pod" all_up
echo "$answer"
wait_for 60 "every rule is evaluated without an error" rules_work
wait_for 60 "partition 0 is not nearly full at first" nearly_full 0
if answer="$(fires)"; then fail "the alert fires before the pod is filled: $answer"; fi

echo "== the pods are filled, and the alert fires"
stored=0
until nearly_full 1 >/dev/null 2>&1; do
  [ "$stored" -lt 200000 ] || fail "partition 0 is not nearly full with $stored records"
  stored=$((stored + 20000))
  "$records" load "$url" "$stored" >/dev/null || fail "the records are not stored"
  # Until the metrics of now are there.
  sleep 5
done
echo "$stored records"
wait_for 150 "RationsPartitionNearlyFull fires for partition 0" fires
echo "$answer"
answer="$(all_up)" || fail "a pod is not up any more: $answer"
answer="$(rules_work)" || fail "a rule has an error: $answer"
echo "OK"
