#!/usr/bin/env bash
# Lets a cluster grow by itself on a real cluster while it is written to and while pods die, and prints how
# long that takes. Takes about 15 minutes.
#
# 1. New pods that find no node: one partition waits, no other one is added, and the cluster goes on.
# 2. From 2 to 5 partitions, with the defaults of `autoGrow`. The first two fill together, at a steady rate; this
#    gives the times. Then all four fill as fast as the client writes, until they refuse writes before the split is
#    over, and the script deletes the controller, the master of the partition that splits and a pod of the new one
#    while the keys move. At the maximum nothing more is added.
#    No acknowledged write may be lost, no record may be there twice, and no other pod may restart.
#
# Needs: bash, python3, helm, kubectl and cargo. Usage: deploy/helm/grow.sh
#
#   KUBE_CONTEXT  the kubectl context of the cluster (required)
#   IMAGE         repository:tag of a server image that the cluster has or can pull (required); see test.sh
#   LIMIT_MI      the memory limit of a data pod in MiB (default 512). There are 10 at the end, each on its own share
#   BYTES         the size of a record (default 500). Larger ones fill large partitions faster
#   RATE          records per second in the steady part (default 400)
#   FAST          the same, to fill the partitions (default 5000)
#   KEEP          1 leaves the namespace and the files of the looks, to look into a failure
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
chart="$here/rations"
: "${KUBE_CONTEXT:?names the kubectl context of the cluster}" "${IMAGE:?names the server image}"
LIMIT_MI="${LIMIT_MI:-512}"
RATE="${RATE:-400}"
FAST="${FAST:-5000}"
export BYTES="${BYTES:-500}"
. "$here/cluster.sh"
cluster_tools

say() { printf '%s %s\n' "$(date +%H:%M:%S)" "$*"; }

# Waits until a command succeeds.
until_true() { # seconds, what, command...
  local deadline=$((SECONDS + $1)) what=$2
  shift 2
  until "$@"; do
    [ "$SECONDS" -lt "$deadline" ] || fail "timed out: $what"
    sleep 0.5
  done
}

release() { # memory limit in MiB, more helm args...
  local limit=$1
  shift
  helm upgrade --install split "$chart" --kube-context "$KUBE_CONTEXT" -n "$namespace" --create-namespace \
    --timeout=3m --set replicas=2 --set image.repository="${IMAGE%:*}" --set image.tag="${IMAGE##*:}" \
    --set resources.requests.cpu=10m --set resources.requests.memory=32Mi \
    --set resources.limits.memory="${limit}Mi" "$@" >/dev/null || fail "helm with $*"
}

controller_says() { k logs deployment/split-controller 2>/dev/null | grep -q "$1"; }
wanted() { k get configmap split-layout-added -o 'jsonpath={.data.partitions}' 2>/dev/null || true; }
statefulsets() { k get statefulsets -o name | wc -l | tr -d ' '; }

# ------------------------------------------------------------ 1. no node for the new pods

echo "== new pods that find no node: one partition waits, no other one is added, and the cluster goes on"
namespace="rations-no-node-$$"
release 256 --wait --set partitions=1
# The request below is for the added partition only: the pods that run keep theirs.
k patch statefulset split-p0 --type=merge -p '{"spec":{"updateStrategy":{"type":"OnDelete","rollingUpdate":null}}}' >/dev/null
there="$(objects pods -l app.kubernetes.io/name=rations)"
release 256 --set partitions=1 --set resources.requests.cpu=100000 --set autoGrow.enabled=true \
  --set autoGrow.maxPartitions=5 --set autoGrow.thresholdPercent=20 --set autoGrow.forSeconds=5
k rollout status deployment/split-controller --timeout=60s >/dev/null || fail "the controller does not start"
forward split-p0-0
records load "$url" 20000 || fail "the records are not stored"
no_node() {
  [ "$(k get pods -l rations.io/partition=1 -o 'jsonpath={.items[*].status.conditions[?(@.type=="PodScheduled")].reason}')" = "Unschedulable Unschedulable" ]
}
until_true 60 "the pods of partition 1 are made and find no node" no_node
until_true 30 "the controller says what it waits for" controller_says "waits for partition 1"
# Long enough for many more, at 5 s for each.
for i in $(seq 6); do
  records check "$url" 20000 || fail "the cluster does not go on while a partition waits"
  records load "$url" 20000 || fail "the cluster takes no records while a partition waits"
  sleep 5
done
[ "$(wanted) $(statefulsets)" = "2 2" ] || fail "$(wanted) partitions are wanted and $(statefulsets) made, not 2"
no_node || fail "the pods of partition 1 have found a node"
[ "$(objects pods -l rations.io/partition=0)" = "$there" ] || fail "a pod of partition 0 was replaced or restarted"
say "after a minute: 1 partition waits, 20000 records are read and written"
drop

# ------------------------------------------------------------ 2. from 2 to 5 under load

echo "== from 2 to 5 partitions under load, with a memory limit of $LIMIT_MI MiB and records of $BYTES bytes"
namespace="rations-grow-$$"
release "$LIMIT_MI" --wait --set partitions=2 --set autoGrow.enabled=true --set autoGrow.maxPartitions=5
urls=""
for pod in split-p0-0 split-p0-1 split-p1-0 split-p1-1; do
  forward "$pod"
  urls="$urls${urls:+,}$url"
done
looks="$tmp.looks"
ready="$tmp.ready"
log="$tmp.controller"
"$records" watch "$urls" >"$looks" 2>"$tmp.watch" &
forwards="$forwards $!"
# The StatefulSets and how many of their pods are ready, each with the time.
kubectl --context "$KUBE_CONTEXT" -n "$namespace" get statefulsets -w \
  -o 'jsonpath={.metadata.name} {.spec.replicas} {.status.readyReplicas}{"\n"}' > >(python3 -I -c 'import sys, time
for line in sys.stdin:
    print(int(time.time() * 1000), line, end="", flush=True)' >"$ready") 2>/dev/null &
forwards="$forwards $!"
mkfifo "$tmp.rate"
"$records" write "$urls" <"$tmp.rate" >"$tmp.write" 2>&1 &
writer=$!
forwards="$forwards $writer"
exec 9>"$tmp.rate"

# As `until_true`, and the records must be written meanwhile.
while_writing() { # seconds, what, command...
  local what=$2
  is_met() {
    kill -0 "$writer" 2>/dev/null || fail "writing has ended: $(tail -n 1 "$tmp.write")"
    "$@"
  }
  until_true "$1" "$what" is_met "${@:3}"
}
# The latest look at each partition that has slots.
latest() { tail -n 30 "$looks" | awk '$5 > 0 {look[$2] = $0} END {for (p in look) print look[p]}'; }
are_full() { # partitions, percent
  latest | awk -v all="$1" -v want="$2" '$3 * 100 >= $4 * want {full++} END {exit full != all}'
}
wants() { [ "$(wanted)" = "$1" ]; }
# The partitions have their slots, no split is under way and all memory is free.
rests() { # partitions
  [ "$(table slots | tr ',' '\n' | sort -u | wc -l | tr -d ' ')" = "$1" ] &&
    [ -z "$(k get configmap split-slots -o 'jsonpath={.data.split}')" ] &&
    [ "$(latest | awk '$6 == "-" && $8 == 0' | wc -l | tr -d ' ')" = "$1" ]
}
data_pods() { objects pods -l app.kubernetes.io/name=rations | sort; }
save_log() { k logs --timestamps deployment/split-controller >>"$log" || fail "the controller has no log"; }

first="$(data_pods)"
say "$FAST records a second until both partitions are at 60% of the guard's threshold"
echo "$FAST" >&9
while_writing 600 "both partitions are at 60%" are_full 2 60
say "$RATE records a second from here on"
echo "$RATE" >&9
while_writing 900 "partition 2 is added" wants 3
say "partition 2 is added"
while_writing 300 "partition 3 is added, right after the split before" wants 4
say "partition 3 is added"
while_writing 300 "there are 4 partitions at rest" rests 4
[ -z "$(comm -23 <(echo "$first") <(data_pods))" ] || fail "a pod was replaced or restarted: before: $first"

# Their data is down again, so nothing is a reason for another one.
for i in $(seq 20); do
  [ "$(wanted)" = 4 ] || fail "partition 4 is added right after the splits, which made room"
  sleep 1
done

# From here on only the pods that the script deletes may be new ones.
rested="$(data_pods)"
say "4 partitions; $FAST records a second from here on, until the partitions refuse them"
echo "$FAST" >&9
while_writing 600 "partition 4 is added" wants 5
save_log
k delete pod -l app.kubernetes.io/name=rations-controller --wait=false >/dev/null
say "partition 4 is added; the controller is deleted"
k wait configmap/split-slots --for=jsonpath='{.data.split}' --timeout=300s >/dev/null || fail "no split begins"
split="$(table split)"
from="${split%%>*}"
master="$(latest | awk -v from="$from" '$2 == from {print $9}')"
[ -n "$master" ] || fail "partition $from has no master"
before="$(data_pods)"
k delete pod "$master" split-p4-1 --wait=false >/dev/null
deleted="$(date +%s%3N)"
# Read after the pods were deleted. grow_times.py compares the times too.
[ "$(table split)" = "$split" ] || fail "the split $split was over before the pods were deleted"
[ -z "$(comm -23 <(echo "$rested") <(echo "$before"))" ] ||
  fail "a pod was replaced or restarted: with 4 partitions: $rested; before the split: $before"
say "partition $from is being split; its master $master and split-p4-1 are deleted"
while_writing 600 "there are 5 partitions at rest" rests 5
say "5 partitions"
while_writing 600 "the controller says that this is the maximum" controller_says "there are 5 partitions and the maximum is 5"
say "all are full and the controller stops at the maximum; one more minute of writes"
sleep 60
echo end >&9
wait "$writer" || fail "the records are not as they were written: $(cat "$tmp.write")"
tail -n 2 "$tmp.write"
[ "$(wanted) $(statefulsets)" = "5 5" ] || fail "$(wanted) partitions are wanted and $(statefulsets) made, not 5"
for p in 0 1 2 3 4; do
  k rollout status "statefulset/split-p$p" --timeout=120s >/dev/null || fail "partition $p is not ready"
done
after="$(data_pods)"
new="$(comm -13 <(echo "$before") <(echo "$after") | awk '{print $2}' | paste -sd ' ' -)"
[ "$new" = "$(printf '%s\n' "$master" split-p4-1 | sort | paste -sd ' ' -)" ] || fail "these pods are new or restarted: $new"
if grep -v ' 0$' <<<"$after"; then fail "a container was restarted"; fi
say "no pod was replaced or restarted but $new"
save_log
if grep 'did not help' "$log" || [ -n "$(k get configmap split-layout-added -o 'jsonpath={.data.verdicts}')" ]; then
  fail "a split of ordinary records is taken for one that did not help"
fi
held=""
for p in 0 1 2 3 4; do
  forward "split-p$p-0"
  held="$held $(records held "$url")" || fail "partition $p does not say what it holds"
done
echo "records per partition:$held"
python3 -I "$here/grow_times.py" "$looks" "$ready" "$log" "$held" "$tmp.write" "$deleted" || fail "a time is missing"
drop
echo "OK"
