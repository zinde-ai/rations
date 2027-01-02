#!/usr/bin/env bash
# What `test.sh` and `grow.sh` share for a real cluster: each release is called `split` and has a namespace of its
# own. Source it; it sets `tmp`, a file for the caller, and deletes `$tmp`, `$tmp.*` and the namespace at the end.
#
#   KUBE_CONTEXT  the kubectl context of the cluster
#   KEEP          1 leaves the namespace and the files, to look into a failure

tmp="$(mktemp -t rations-helm.XXXXXX)"
namespace=""
# The processes that are to end with this one.
forwards=""
cleanup() {
  local status=$?
  drop_forwards
  if [ "${KEEP:-0}" = 1 ]; then
    echo "left: ${namespace:-no namespace} and $tmp.*" >&2
    return "$status"
  fi
  rm -f "$tmp" "$tmp".*
  if [ -n "$namespace" ]; then
    kubectl --context "$KUBE_CONTEXT" delete namespace "$namespace" --wait=false >/dev/null || true
  fi
  return "$status"
}
trap cleanup EXIT

# Checks that the tools are there, and builds the one that stores and checks records.
cluster_tools() {
  local tool
  for tool in helm kubectl cargo; do
    type -P "$tool" >/dev/null || { echo "need $tool for the step with a cluster" >&2; exit 2; }
  done
  # Built once: each later call would wait for any other cargo command.
  records="$(cd "$here/../.." && cargo build --locked -q -p rations-client --example records --message-format=json |
    python3 -I -c 'import json, sys
for line in sys.stdin:
    message = json.loads(line)
    if message.get("target", {}).get("name") == "records" and message.get("executable"):
        print(message["executable"])')"
}
records() { "$records" "$@"; }

k() { kubectl --context "$KUBE_CONTEXT" -n "$namespace" "$@"; }

fail() {
  echo "FAIL: $*" >&2
  k get pods >&2 || true
  k logs --prefix --tail=20 -l 'app.kubernetes.io/name in (rations, rations-controller)' >&2 || true
  exit 1
}

# Sets `url` to an address on this machine that leads to the pod.
forward() { # pod, port (default: gRPC)
  local out="$tmp.$1" port="" i
  # Not by `k`: `$!` would be the shell that runs it, and kubectl would outlive that one.
  kubectl --context "$KUBE_CONTEXT" -n "$namespace" port-forward "pod/$1" ":${2:-50051}" >"$out" 2>&1 &
  forwards="$forwards $!"
  for i in $(seq 100); do
    port="$(sed -n 's/^Forwarding from 127.0.0.1:\([0-9]*\) .*/\1/p' "$out")"
    [ -z "$port" ] || break
    sleep 0.1
  done
  [ -n "$port" ] || fail "no port-forward to $1: $(cat "$out")"
  url="http://127.0.0.1:$port"
}

drop_forwards() {
  local pid
  for pid in $forwards; do kill "$pid" 2>/dev/null || true; done
  forwards=""
}

drop() {
  drop_forwards
  kubectl --context "$KUBE_CONTEXT" delete namespace "$namespace" >/dev/null
  namespace=""
}

# One entry of the slot table.
table() { k get configmap split-slots -o "go-template={{index .data \"$1\"}}"; }

# The objects of the kinds, with their UIDs, and how often each pod has restarted.
objects() { # kinds, more kubectl args...
  k get "$@" --sort-by=.metadata.uid \
    -o 'jsonpath={range .items[*]}{.kind} {.metadata.name} {.metadata.uid} {.status.containerStatuses[0].restartCount}{"\n"}{end}'
}
