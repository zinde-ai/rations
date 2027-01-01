#!/usr/bin/env bash
# Drains the nodes of a local `kind` cluster of its own one after another, and checks that no partition loses its
# data: one control-plane node, three workers and the chart with 2 partitions x 3 pods, without volumes.
#
# All pods start on one worker, where a drain without the budgets of the chart would take whole partitions at once.
# Then every worker is drained in turn. The next drain begins as soon as the worker before can be used again. In
# every sample taken meanwhile each partition must have a ready pod that is not being deleted. After each drain all
# records must be there, and at the end each partition must have a master and two replicas in sync.
#
# Last, the NetworkPolicy of the chart is turned on with one client label: a pod that is deleted gets in sync again,
# a client with the label gets an answer, and one without it cannot connect.
#
# Needs: bash, docker, kind (0.24 or later, whose network enforces NetworkPolicies), kubectl, python3, cargo and
# either helm or docker (then the alpine/helm image renders the chart). Your own Kubernetes settings are not touched.
# Usage: deploy/helm/drain.sh
#
# Exit status: 0 when all of this holds; 1 with "DRAIN FAIL: <what>" on stderr when it does not (the states of the
# pods and the ends of their logs follow); 2 when a tool is missing or a setting is wrong. A cluster left behind by
# an earlier run with the same name is deleted first.
#
# Environment (all optional):
#   RECORDS        records stored before the first drain (default 10000)
#   IMAGE          server image (default rations-server:drain); built from the Dockerfile at the
#                  repository root unless SKIP_BUILD=1 (then it must exist locally)
#   CLUSTER        kind cluster name (default rations-drain)
#   KEEP_CLUSTER   1 leaves the cluster and its kubeconfig file in place afterwards
#   NODE_IMAGE     kind node image (default kindest/node:v1.32.2)
#   GRPCURL_IMAGE  grpcurl image, which asks for the status (default fullstorydev/grpcurl:v1.9.3)
#   HELM_IMAGE_TAG alpine/helm tag used when helm is not installed (default 3.16.3)
set -Eeuo pipefail

for tool in docker kind kubectl python3 cargo; do
  command -v "$tool" >/dev/null 2>&1 || { echo "need $tool on the PATH" >&2; exit 2; }
done

RECORDS="${RECORDS:-10000}"
[[ "$RECORDS" =~ ^0*[1-9][0-9]*$ ]] ||
  { echo "RECORDS must be a whole number of at least 1, not '$RECORDS'" >&2; exit 2; }
RECORDS=$((10#$RECORDS))
IMAGE="${IMAGE:-rations-server:drain}"
CLUSTER="${CLUSTER:-rations-drain}"
NODE_IMAGE="${NODE_IMAGE:-kindest/node:v1.32.2}"
GRPCURL_IMAGE="${GRPCURL_IMAGE:-fullstorydev/grpcurl:v1.9.3}"

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../.." && pwd)"
NS=rations-drain
RELEASE=rations
PARTITIONS=2
REPLICAS=3
NODE_PORT=30051
TIMEOUT_WHOLE=240 # seconds until all pods are ready and in sync
TIMEOUT_DRAIN=400 # for one worker, whose pods go one by one
TIMEOUT_CHECK=120 # until all records are found, while masters change

started_cluster=0
# The processes that are to end with this one.
background=""
tmp="$(mktemp -d "${TMPDIR:-/tmp}/rations-drain.XXXXXX")"
# Not the user's own file: kind writes the new cluster into it.
export KUBECONFIG="$tmp/kubeconfig"

log() { printf '\n== %s\n' "$*"; }
note() { printf '   %s\n' "$*"; }
k() { kubectl --context "kind-$CLUSTER" -n "$NS" "$@"; }

fail() {
  trap - ERR
  echo "DRAIN FAIL: $*" >&2
  if [ "$started_cluster" = 1 ]; then
    k get pods -o wide >&2 || true
    k logs --prefix --tail=30 -l app.kubernetes.io/name=rations >&2 || true
  fi
  exit 1
}

cleanup() {
  local status=$? pid
  trap - ERR
  for pid in $background; do kill "$pid" 2>/dev/null || true; done
  if [ "$started_cluster" = 1 ] && [ "${KEEP_CLUSTER:-0}" = 1 ]; then
    echo "left: the kind cluster $CLUSTER; KUBECONFIG=$KUBECONFIG" >&2
    exit "$status"
  fi
  if [ "$started_cluster" = 1 ] && ! kind delete cluster --name "$CLUSTER" >"$tmp/delete" 2>&1; then
    echo "DRAIN FAIL: the kind cluster $CLUSTER is not deleted: $(cat "$tmp/delete")" >&2
    [ "$status" -ne 0 ] || status=1
  fi
  rm -rf "$tmp"
  exit "$status"
}
trap cleanup EXIT
# Any command that fails without its own check ends the run with a message and the pod states.
trap 'fail "command failed (line $LINENO): $BASH_COMMAND"' ERR

# Runs the command until it succeeds; what it printed last is in `answer`.
answer=""
wait_for() { # seconds, what, command...
  local deadline=$((SECONDS + $1)) what=$2
  shift 2
  until answer="$("$@" 2>&1)"; do
    [ "$SECONDS" -lt "$deadline" ] || fail "timed out: $what (last answer: ${answer:-none})"
    sleep 0.5
  done
}

# ClusterStatus, through any ready pod.
status() {
  docker run --rm --network kind -v "$root/crates/rations-proto/proto:/proto:ro" "$GRPCURL_IMAGE" \
    -plaintext -max-time 5 -import-path /proto -proto rations/v1/rations.proto \
    -d '{}' "$node_ip:$NODE_PORT" rations.v1.Admin/ClusterStatus
}

# Reads ClusterStatus, and names each partition that has no master or too few replicas in sync.
in_sync() {
  python3 -I -c '
import json, sys
partitions, replicas = map(int, sys.argv[1:])
found = {p.get("partition", 0): p for p in json.load(sys.stdin)["partitions"]}
bad = []
for number in range(partitions):
    p = found.get(number, {})
    count = sum(r.get("inSync", False) for r in p.get("replicas", []))
    if not p.get("master") or count != replicas:
        bad.append("partition %d: master %s, %d replicas in sync" % (number, p.get("master") or "-", count))
if bad:
    sys.exit("; ".join(bad))' "$PARTITIONS" $((REPLICAS - 1))
}

# Counts the pods of each partition that are ready and not being deleted, and names a partition with too few.
pods_ready() { # at least
  k get pods -l "app.kubernetes.io/name=rations,app.kubernetes.io/instance=$RELEASE" -o json | python3 -I -c '
import json, sys
partitions, least = map(int, sys.argv[1:])
ready = [0] * partitions
for p in json.load(sys.stdin)["items"]:
    conditions = p["status"].get("conditions", [])
    if "deletionTimestamp" not in p["metadata"] and any(
            c["type"] == "Ready" and c["status"] == "True" for c in conditions):
        ready[int(p["metadata"]["labels"]["rations.io/partition"])] += 1
print(*ready)
bad = ["partition %d has %d ready pods" % (n, count) for n, count in enumerate(ready) if count < least]
if bad:
    sys.exit("; ".join(bad))' "$PARTITIONS" "$1"
}

is_whole() {
  pods_ready "$REPLICAS" && status | in_sync
}

# How many records a partition holds, by one of its ready pods.
held() { # partition
  local pod out="$tmp/forward-$1" port="" pid i count=""
  pod="$(k get pods -l "rations.io/partition=$1" -o json | python3 -I -c '
import json, sys
for p in json.load(sys.stdin)["items"]:
    if "deletionTimestamp" not in p["metadata"] and any(
            c["type"] == "Ready" and c["status"] == "True" for c in p["status"].get("conditions", [])):
        print(p["metadata"]["name"])
        break')"
  [ -n "$pod" ] || return 1
  # Not by `k`: `$!` would be the shell that runs it, and kubectl would outlive that one.
  kubectl --context "kind-$CLUSTER" -n "$NS" port-forward "pod/$pod" :50051 >"$out" 2>&1 &
  pid=$!
  for i in $(seq 100); do
    port="$(sed -n 's/^Forwarding from 127.0.0.1:\([0-9]*\) .*/\1/p' "$out")"
    [ -z "$port" ] || break
    sleep 0.1
  done
  [ -z "$port" ] || count="$("$records" held "http://127.0.0.1:$port" 2>/dev/null)" || true
  kill "$pid" 2>/dev/null || true
  [ -n "$count" ] || return 1
  echo "$count"
}

# Names the partitions that hold another number of records than at the start.
lost() {
  local p now said=""
  for p in $(seq 0 $((PARTITIONS - 1))); do
    now="$(held "$p")" || now="an unknown number of"
    [ "$now" = "${stored[$p]}" ] || said="$said partition $p holds $now records, not ${stored[$p]};"
  done
  echo "${said:- every partition holds as many as before}"
}

# Checks the records until they are all there: a call can fail while a master changes. A record that was lost does
# not come back, so a check that passes late says the same.
check_records() {
  local deadline=$((SECONDS + TIMEOUT_CHECK))
  until "$records" check "$url" "$RECORDS"; do
    [ "$SECONDS" -lt "$deadline" ] || return 1
    sleep 0.5
  done
}

# Samples the ready pods until `$tmp/stop` is there. Ends with 1 at the first sample that is not good.
sample() {
  local count=0 said
  while [ ! -e "$tmp/stop" ]; do
    said="$(pods_ready 1 2>&1)" || { echo "$said"; return 1; }
    count=$((count + 1))
    echo "$count" >"$tmp/samples"
    sleep 0.2
  done
}

# A pod that asks for ClusterStatus through the Service and prints the answer; fails if it gets none.
client() { # name, labels as JSON
  local phase="" i
  k delete pod "$1" --ignore-not-found >/dev/null
  k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: $1
  labels: $2
spec:
  restartPolicy: Never
  containers:
    - name: grpcurl
      image: $GRPCURL_IMAGE
      imagePullPolicy: Never
      args: [-plaintext, -connect-timeout, "5", -max-time, "10", -import-path, /proto, -proto, rations.proto,
        -d, "{}", "$RELEASE:50051", rations.v1.Admin/ClusterStatus]
      volumeMounts: [{name: proto, mountPath: /proto}]
  volumes: [{name: proto, configMap: {name: rations-proto}}]
YAML
  for i in $(seq 120); do
    phase="$(k get pod "$1" -o 'jsonpath={.status.phase}')"
    case "$phase" in Succeeded | Failed) break ;; esac
    sleep 0.5
  done
  k logs "$1" || true
  [ "$phase" = Succeeded ]
}
ALLOWED='{"rations-client": "yes"}'
OTHER='{"rations-client": "no"}'
allowed_sees_all_in_sync() { client allowed "$ALLOWED" | in_sync; }

# ---------------------------------------------------------------- the cluster

log "server image and the tool that checks records"
if [ "${SKIP_BUILD:-0}" != 1 ]; then
  docker build -f "$root/Dockerfile" -t "$IMAGE" "$root"
fi
docker image inspect "$IMAGE" >/dev/null 2>&1 ||
  { echo "image $IMAGE does not exist (build it or unset SKIP_BUILD)" >&2; exit 2; }
docker image inspect "$GRPCURL_IMAGE" >/dev/null 2>&1 || docker pull "$GRPCURL_IMAGE"
records="$(cd "$root" && cargo build --locked -q -p rations-client --example records --message-format=json |
  python3 -I -c 'import json, sys
for line in sys.stdin:
    message = json.loads(line)
    if message.get("target", {}).get("name") == "records" and message.get("executable"):
        print(message["executable"])')"

log "kind cluster $CLUSTER"
kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
started_cluster=1
# The mapped port leads from this machine to the NodePort Service below. For restrict_oom_score_adj see
# deploy/e2e/run.sh.
cat >"$tmp/kind.yaml" <<YAML
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
containerdConfigPatches:
  - |-
    [plugins."io.containerd.cri.v1.runtime"]
      restrict_oom_score_adj = true
nodes:
  - role: control-plane
    extraPortMappings:
      - { containerPort: $NODE_PORT, hostPort: 0, listenAddress: 127.0.0.1 }
  - role: worker
  - role: worker
  - role: worker
YAML
kind create cluster --name "$CLUSTER" --image "$NODE_IMAGE" --config "$tmp/kind.yaml" --wait 120s
control="$CLUSTER-control-plane"
node_ip="$(docker inspect -f '{{(index .NetworkSettings.Networks "kind").IPAddress}}' "$control")"
url="http://$(docker port "$control" "$NODE_PORT/tcp" | head -n 1)"
workers=()
for node in $(kind get nodes --name "$CLUSTER" | sort); do
  [ "$node" != "$control" ] || continue
  workers+=("$node")
  # As in deploy/e2e/run.sh: `kind load` breaks with the containerd image store of recent Docker versions.
  for image in "$IMAGE" "$GRPCURL_IMAGE"; do
    docker save "$image" | docker exec -i "$node" ctr -n k8s.io images import - >/dev/null ||
      fail "cannot load image $image into $node"
  done
done
[ "${#workers[@]}" = 3 ] || fail "the cluster has ${#workers[@]} workers, not 3"

log "chart: $PARTITIONS partitions x $REPLICAS pods without volumes, all on ${workers[0]}"
values=(
  --set "image.repository=${IMAGE%:*}" --set "image.tag=${IMAGE##*:}" --set image.pullPolicy=Never
  --set "partitions=$PARTITIONS" --set "replicas=$REPLICAS"
  --set resources.requests.cpu=100m --set resources.requests.memory=256Mi
)
render_chart() { # more helm args...
  if command -v helm >/dev/null 2>&1; then
    helm template "$RELEASE" "$here/rations" --namespace "$NS" "${values[@]}" "$@"
  else
    docker run --rm -v "$here:/work:ro" -w /work "alpine/helm:${HELM_IMAGE_TAG:-3.16.3}" \
      template "$RELEASE" rations --namespace "$NS" "${values[@]}" "$@"
  fi
}
kubectl --context "kind-$CLUSTER" create namespace "$NS" >/dev/null
k cordon "${workers[@]:1}" >/dev/null
render_chart | k apply -f - >/dev/null
# Clients reach any ready pod through one address.
k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Service
metadata:
  name: rations-drain-client
spec:
  type: NodePort
  selector:
    app.kubernetes.io/name: rations
    app.kubernetes.io/instance: $RELEASE
  ports:
    - { port: 50051, targetPort: grpc, nodePort: $NODE_PORT }
YAML
wait_for "$TIMEOUT_WHOLE" "all pods are ready and in sync" is_whole
on="$(k get pods -l app.kubernetes.io/name=rations -o 'jsonpath={range .items[*]}{.spec.nodeName}{"\n"}{end}' | sort -u)"
[ "$on" = "${workers[0]}" ] || fail "the pods do not all start on ${workers[0]}, but on: $on"
k uncordon "${workers[@]:1}" >/dev/null
"$records" load "$url" "$RECORDS" || fail "the records are not stored"
"$records" check "$url" "$RECORDS" || fail "the records are not there before the first drain"
stored=()
for p in $(seq 0 $((PARTITIONS - 1))); do
  wait_for 30 "partition $p says how many records it holds" held "$p"
  stored+=("$answer")
done
note "$RECORDS records are stored, per partition: ${stored[*]}"

# ---------------------------------------------------------------- the drains

log "every worker is drained in turn"
# What ends with 1 here is told below, not by the trap.
(trap - ERR; sample) >"$tmp/sampled" 2>&1 &
sampler=$!
background="$sampler"
checks=()
for node in "${workers[@]}"; do
  began=$SECONDS
  k drain "$node" --ignore-daemonsets --delete-emptydir-data --timeout="${TIMEOUT_DRAIN}s" >"$tmp/drain" 2>&1 ||
    fail "cannot drain $node: $(cat "$tmp/drain"); $(pods_ready "$REPLICAS" 2>&1 || true)"
  kill -0 "$sampler" 2>/dev/null || fail "during the drain of $node: $(cat "$tmp/sampled")"
  # Beside the next drain, which does not wait for it.
  (trap - ERR; check_records) >"$tmp/check-$node" 2>&1 &
  checks+=($!)
  background="$background $!"
  k uncordon "$node" >/dev/null
  note "$node is drained, after $((SECONDS - began)) s"
done
touch "$tmp/stop"
wait "$sampler" || fail "during the drains: $(cat "$tmp/sampled")"
note "each partition had a ready pod in all $(cat "$tmp/samples") samples"
for i in "${!checks[@]}"; do
  wait "${checks[$i]}" ||
    fail "after the drain of ${workers[$i]} records are missing:$(lost) ($(tail -n 1 "$tmp/check-${workers[$i]}"))"
done
wait_for "$TIMEOUT_WHOLE" "each partition has a master and $((REPLICAS - 1)) replicas in sync after the drains" is_whole
"$records" check "$url" "$RECORDS" || fail "at the end records are missing:$(lost)"
background=""
note "all $RECORDS records are there, and each partition has a master and $((REPLICAS - 1)) replicas in sync"

# ---------------------------------------------------------------- the NetworkPolicy

log "the NetworkPolicy admits the pods of the cluster and the client that is named"
k create configmap rations-proto --from-file="$root/crates/rations-proto/proto/rations/v1/rations.proto" >/dev/null
# Without this, a client that fails for another reason would count as kept out.
wait_for 60 "a client gets an answer without the policy" client other "$OTHER"
render_chart --set networkPolicy.enabled=true \
  --set-json "networkPolicy.allowFrom=[{\"podSelector\":{\"matchLabels\":$ALLOWED}}]" | k apply -f - >/dev/null
k delete pod "$RELEASE-p0-0" >/dev/null
wait_for "$TIMEOUT_WHOLE" "the deleted pod of partition 0 is ready again with the policy" pods_ready "$REPLICAS"
wait_for 120 "the client with the label sees every partition in sync" allowed_sees_all_in_sync
note "a deleted pod is in sync again, and the client with the label gets an answer"
if said="$(client other "$OTHER" 2>&1)"; then fail "a client without the label gets an answer"; fi
grep -q "Failed to dial" <<<"$said" || fail "the client without the label fails for another reason: $said"
note "the client without the label cannot connect"

log "OK"
