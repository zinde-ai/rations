#!/usr/bin/env bash
# Measures how long a partition cannot be written and read when its master goes away, on a local `kind` cluster
# of its own: one control-plane node, three workers and the chart with its defaults (1 partition, 3 pods), one pod
# per worker. Each round breaks the master in four ways while a probe writes and reads (`records outage`):
#
#   kill    SIGKILL to the server process; the container restarts in the same pod
#   delete  `kubectl delete pod`, with the grace period of the pod
#   drain   `kubectl drain` of the node of the master; `kubectl uncordon` once there is a new master
#   freeze  `docker pause` for the node of the master: the pod goes silent and closes no connection. Once there is a
#           new master and some more seconds have passed, `docker unpause`; the old master must come back as a replica
#
# It prints a line per failure, and last a table with the lowest, median and highest time of each case until the
# first good write and the first good read.
#
# Needs: bash, docker, kind, kubectl, python3, cargo and either helm or docker (then the alpine/helm image renders
# the chart). Your own Kubernetes settings are not touched. Usage: deploy/failover/run.sh
#
# Exit status: 0 when every failure was measured, however long it took; 1 with "FAILOVER FAIL: <what>" on stderr
# when one was not (the states of the pods and the ends of their logs follow); 2 when a tool is missing or a
# setting is wrong. A cluster left behind by an earlier run with the same name is deleted first.
#
# Environment (all optional):
#   RUNS           how often each case is measured (default 5)
#   RECORDS        records stored before the first failure (default 10000)
#   IMAGE          server image (default rations-server:failover); built from the Dockerfile at the
#                  repository root unless SKIP_BUILD=1 (then it must exist locally)
#   CLUSTER        kind cluster name (default rations-failover)
#   KEEP_CLUSTER   1 leaves the cluster and its kubeconfig file in place afterwards
#   NODE_IMAGE     kind node image (default kindest/node:v1.32.2)
#   GRPCURL_IMAGE  grpcurl image, which asks for the status (default fullstorydev/grpcurl:v1.9.3)
#   HELM_IMAGE_TAG alpine/helm tag used when helm is not installed (default 3.16.3)
set -Eeuo pipefail

for tool in docker kind kubectl python3 cargo; do
  command -v "$tool" >/dev/null 2>&1 || { echo "need $tool on the PATH" >&2; exit 2; }
done

RUNS="${RUNS:-5}"
RECORDS="${RECORDS:-10000}"
for setting in RUNS RECORDS; do
  [[ "${!setting}" =~ ^0*[1-9][0-9]*$ ]] ||
    { echo "$setting must be a whole number of at least 1, not '${!setting}'" >&2; exit 2; }
done
RUNS=$((10#$RUNS))
RECORDS=$((10#$RECORDS))
IMAGE="${IMAGE:-rations-server:failover}"
CLUSTER="${CLUSTER:-rations-failover}"
NODE_IMAGE="${NODE_IMAGE:-kindest/node:v1.32.2}"
GRPCURL_IMAGE="${GRPCURL_IMAGE:-fullstorydev/grpcurl:v1.9.3}"

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../.." && pwd)"
NS=rations-failover
RELEASE=rations
REPLICAS=3
NODE_PORT=30051
CASES="kill delete drain freeze"
TIMEOUT_READY=240 # seconds until the new cluster is whole
TIMEOUT_MASTER=120 # until there is a new master
FROZEN_AFTER=5 # how long the node stays paused once there is a new master
TIMEOUT_WHOLE=400 # until the cluster is whole again: a container that was killed often waits up to 300 s

started_cluster=0
probe=""
paused="" # the node that is paused now
tmp="$(mktemp -d "${TMPDIR:-/tmp}/rations-failover.XXXXXX")"
# Not the user's own file: kind writes the new cluster into it.
export KUBECONFIG="$tmp/kubeconfig"

log() { printf '\n== %s\n' "$*"; }
note() { printf '   %s\n' "$*"; }
k() { kubectl --context "kind-$CLUSTER" -n "$NS" "$@"; }

fail() {
  trap - ERR
  echo "FAILOVER FAIL: $*" >&2
  if [ "$started_cluster" = 1 ]; then
    k get pods -o wide >&2 || true
    k logs --prefix --tail=30 -l app.kubernetes.io/name=rations >&2 || true
  fi
  exit 1
}

cleanup() {
  local status=$?
  trap - ERR
  if [ -n "$probe" ]; then kill "$probe" 2>/dev/null || true; fi
  if [ -n "$paused" ]; then docker unpause "$paused" >/dev/null 2>&1 || true; fi
  if [ "$started_cluster" = 1 ] && [ "${KEEP_CLUSTER:-0}" = 1 ]; then
    echo "left: the kind cluster $CLUSTER; KUBECONFIG=$KUBECONFIG" >&2
    exit "$status"
  fi
  if [ "$started_cluster" = 1 ] && ! kind delete cluster --name "$CLUSTER" >"$tmp/delete" 2>&1; then
    echo "FAILOVER FAIL: the kind cluster $CLUSTER is not deleted: $(cat "$tmp/delete")" >&2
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

# Prints the master and the generation, if that is higher than the given one and enough replicas are in sync.
leads() { # generation, replicas in sync
  docker run --rm --network kind -v "$root/crates/rations-proto/proto:/proto:ro" "$GRPCURL_IMAGE" \
    -plaintext -max-time 5 -import-path /proto -proto rations/v1/rations.proto \
    -d '{}' "$node_ip:$NODE_PORT" rations.v1.Admin/ClusterStatus | python3 -I -c '
import json, sys
(p,) = json.load(sys.stdin)["partitions"]
generation = int(p.get("generation", 0))
in_sync = sum(r.get("inSync", False) for r in p.get("replicas", []))
if not p.get("master") or generation <= int(sys.argv[1]) or in_sync < int(sys.argv[2]):
    sys.exit("generation %d, master %s, %d in sync" % (generation, p.get("master") or "-", in_sync))
print(p["master"], generation)' "$1" "$2"
}

# The same, if all pods are ready too and both replicas are in sync.
is_whole() { # generation
  k get pods -l app.kubernetes.io/name=rations -o json | python3 -I -c '
import json, sys
pods = json.load(sys.stdin)["items"]
ready = [p for p in pods if "deletionTimestamp" not in p["metadata"]
         and any(c["type"] == "Ready" and c["status"] == "True" for c in p["status"].get("conditions", []))]
if not len(pods) == len(ready) == int(sys.argv[1]):
    sys.exit("%d of %d pods are ready" % (len(ready), len(pods)))' "$REPLICAS" || return 1
  leads "$1" $((REPLICAS - 1))
}

# ---------------------------------------------------------------- the cluster

log "server image and probe"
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
# As in deploy/e2e/run.sh: `kind load` breaks with the containerd image store of recent Docker versions.
for node in $(kind get nodes --name "$CLUSTER"); do
  [ "$node" != "$control" ] || continue
  docker save "$IMAGE" | docker exec -i "$node" ctr -n k8s.io images import - >/dev/null ||
    fail "cannot load image $IMAGE into $node"
done

log "chart with its defaults: 1 partition x $REPLICAS pods, one per worker"
# Strict, so that a pod whose node is drained waits for that node. Elsewhere it would share a node, and the next
# drain could take two pods.
values=(
  --set "image.repository=${IMAGE%:*}" --set "image.tag=${IMAGE##*:}" --set image.pullPolicy=Never
  --set resources.requests.cpu=100m --set resources.requests.memory=256Mi
  --set-json 'topologySpreadConstraints=[{"maxSkew":1,"topologyKey":"kubernetes.io/hostname","whenUnsatisfiable":"DoNotSchedule","labelSelector":{"matchLabels":{"app.kubernetes.io/name":"rations"}}}]'
)
render_chart() {
  if command -v helm >/dev/null 2>&1; then
    helm template "$RELEASE" "$root/deploy/helm/rations" --namespace "$NS" "${values[@]}"
  else
    docker run --rm -v "$root/deploy/helm:/work:ro" -w /work "alpine/helm:${HELM_IMAGE_TAG:-3.16.3}" \
      template "$RELEASE" rations --namespace "$NS" "${values[@]}"
  fi
}
kubectl --context "kind-$CLUSTER" create namespace "$NS" >/dev/null
render_chart | k apply -f - >/dev/null
# Clients reach any ready pod through one address.
k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Service
metadata:
  name: rations-failover-client
spec:
  type: NodePort
  selector:
    app.kubernetes.io/name: rations
    app.kubernetes.io/instance: $RELEASE
  ports:
    - { port: 50051, targetPort: grpc, nodePort: $NODE_PORT }
YAML
wait_for "$TIMEOUT_READY" "all pods are ready and in sync" is_whole 0
"$records" load "$url" "$RECORDS" || fail "the records are not stored"
note "$RECORDS records are stored"

# ---------------------------------------------------------------- the failures

# Breaks the master, and sends `now` to the probe right before.
break_master() { # case, master, its node, generation
  local container pid
  case "$1" in
    kill)
      # The image has no shell, so the signal comes from the node.
      container="$(k get pod "$2" -o 'jsonpath={.status.containerStatuses[0].containerID}')"
      pid="$(docker exec "$3" crictl inspect --output go-template --template '{{.info.pid}}' "${container#*://}")"
      echo now >&9
      docker exec "$3" kill -9 "$pid"
      ;;
    delete)
      echo now >&9
      k delete pod "$2" >/dev/null
      ;;
    drain)
      echo now >&9
      k drain "$3" --ignore-daemonsets --delete-emptydir-data --timeout="${TIMEOUT_MASTER}s" >"$tmp/drain" 2>&1 ||
        fail "cannot drain $3: $(cat "$tmp/drain")"
      wait_for "$TIMEOUT_MASTER" "there is a new master after the drain" leads "$4" 0
      k uncordon "$3" >/dev/null
      ;;
    freeze)
      paused="$3"
      echo now >&9
      docker pause "$3" >/dev/null
      wait_for "$TIMEOUT_MASTER" "there is a new master while the node is paused" leads "$4" 0
      sleep "$FROZEN_AFTER"
      docker unpause "$3" >/dev/null
      paused=""
      ;;
  esac
}

is_ready() { # the probe
  grep -qx ready "$tmp/probe"
}

measure() { # case, run
  local master generation node
  wait_for "$TIMEOUT_WHOLE" "all pods are ready and in sync before a failure" is_whole 0
  read -r master generation <<<"$answer"
  node="$(k get pod "$master" -o 'jsonpath={.spec.nodeName}')"

  rm -f "$tmp/input"
  mkfifo "$tmp/input"
  "$records" outage "$url" <"$tmp/input" >"$tmp/probe" 2>"$tmp/probe.err" &
  probe=$!
  exec 9>"$tmp/input"
  wait_for 30 "the probe is ready" is_ready

  break_master "$1" "$master" "$node" "$generation"
  wait_for "$TIMEOUT_WHOLE" "all pods are ready and in sync, with a new master, after: $1" is_whole "$generation"
  # Both replicas are in sync, so the old master is one of them unless it leads again.
  [ "$1" != freeze ] || [ "${answer%% *}" != "$master" ] || fail "freeze, run $2: $master leads again"
  exec 9>&-
  wait "$probe" || fail "$1, run $2: $(cat "$tmp/probe.err")"
  probe=""
  python3 -I -c '
import re, sys
case, run, runs, master, new, out, results = sys.argv[1:]
times = {}
for kind, good, failed in re.findall(r"^(\w+) first_good_ms=(\d+) last_failed_ms=(\d+)$", open(out).read(), re.M):
    times[kind] = int(good), int(failed)
says = ["%s good after %.2f s (last failed %.2f s)" % (kind, times[kind][0] / 1000, times[kind][1] / 1000)
        for kind in ("write", "read")]
print("   %-6s %s/%s: %s; master %s -> %s" % (case, run, runs, ", ".join(says), master, new), flush=True)
with open(results, "a") as file:
    print(case, times["write"][0], times["read"][0], file=file)' \
    "$1" "$2" "$RUNS" "$master" "${answer%% *}" "$tmp/probe" "$tmp/results"
}

log "$RUNS runs of each case: $CASES"
# In turn, so that a container that was killed is mostly in a new pod, without a restart delay, the next time.
for run in $(seq "$RUNS"); do
  for case in $CASES; do measure "$case" "$run"; done
done

log "seconds from the failure to the first good call, $RUNS runs per case"
python3 -I -c '
import statistics, sys
path, runs, *cases = sys.argv[1:]
rows = [line.split() for line in open(path)]
line = "%-8s" + " %12s" * 6
print(line % ("case", "write lowest", "median", "highest", "read lowest", "median", "highest"))
for case in cases:
    cells = []
    for column in (1, 2):
        times = [int(row[column]) / 1000 for row in rows if row[0] == case]
        if len(times) != int(runs):
            sys.exit("%d runs of %s are measured, not %s" % (len(times), case, runs))
        cells += ["%.2f" % t for t in (min(times), statistics.median(times), max(times))]
    print(line % (case, *cells))' "$tmp/results" "$RUNS" $CASES
