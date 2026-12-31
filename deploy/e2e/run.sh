#!/usr/bin/env bash
# End-to-end test of the whole v2 story on a local `kind` cluster with MinIO:
# deploy the chart (P = 2, R = 3) on three kind nodes, load data, assert search and aggregation results across both partitions, kill one master (failover), kill
# every rations pod (restore from MinIO) and check the data is back; then redeploy with a
# volume per pod and no S3, kill every pod again and check the partitions come back from the
# pods' local snapshots, with a new generation (T067).
#
# Needs: bash, docker, kind, kubectl, python3 and either helm or docker (then the alpine/helm
# image renders the chart). The gRPC client is the fullstorydev/grpcurl image, run on the kind
# network, so nothing else is installed. Usage: deploy/e2e/run.sh
#
# Exit status: 0 when every check passed; 1 with "E2E FAIL: <what>" on stderr at the first
# failed check (pod states and the tail of every rations pod's log follow); 2 when a tool is
# missing. A cluster left behind by an earlier run with the same name is deleted first.
#
# Environment (all optional):
#   IMAGE          server image (default rations-server:e2e); built from the Dockerfile at the
#                  repository root unless SKIP_BUILD=1 (then it must exist locally)
#   CLUSTER        kind cluster name (default rations-e2e)
#   KEEP_CLUSTER   1 leaves the cluster and the images in place afterwards
#   RECORDS        records loaded before the failure checks (default 100000, a multiple of 10)
#   TAIL_RECORDS   records written right before every pod is deleted (default 200)
#   NODE_IMAGE     kind node image (default kindest/node:v1.32.2)
#   MINIO_IMAGE    MinIO image (default bitnamilegacy/minio:2025.4.22)
#   GRPCURL_IMAGE  grpcurl image (default fullstorydev/grpcurl:v1.9.3, as docker-smoke.sh)
#   HELM_IMAGE_TAG alpine/helm tag used when helm is not installed (default 3.16.3)
#   RESULT_FILE    where to write the timings as KEY=VALUE lines (default: not written)
set -Eeuo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="$(cd "$here/../.." && pwd)"
proto_dir="$root/crates/rations-proto/proto"

IMAGE="${IMAGE:-rations-server:e2e}"
CLUSTER="${CLUSTER:-rations-e2e}"
RECORDS="${RECORDS:-100000}"
TAIL_RECORDS="${TAIL_RECORDS:-200}"
NODE_IMAGE="${NODE_IMAGE:-kindest/node:v1.32.2}"
MINIO_IMAGE="${MINIO_IMAGE:-bitnamilegacy/minio:2025.4.22}"
GRPCURL_IMAGE="${GRPCURL_IMAGE:-fullstorydev/grpcurl:v1.9.3}"

NS=rations-e2e
RELEASE=rations
BUCKET=rations-e2e
PREFIX=e2e
PARTITIONS=2
REPLICAS=3
NODE_PORT=30051
COLLECTION=items
S3_USER=rations-e2e
S3_PASSWORD=rations-e2e-secret
BATCH=500
TIMEOUT_READY=240    # seconds to wait for the whole cluster to be ready
TIMEOUT_FAILOVER=120
TIMEOUT_RESTORE=300

ctx="kind-$CLUSTER"
started_cluster=0

log() { printf '\n== %s\n' "$*"; }
note() { printf '   %s\n' "$*"; }
now_ms() { python3 -I -c 'import time; print(int(time.time() * 1000))'; }
secs() { python3 -I -c 'import sys; print("%.1f" % (int(sys.argv[1]) / 1000))' "$1"; }

dump_state() {
  echo "--- pods" >&2
  kubectl --context "$ctx" -n "$NS" get pods -o wide >&2 || true
  for pod in $(kubectl --context "$ctx" -n "$NS" get pods -l app.kubernetes.io/name=rations -o name 2>/dev/null); do
    echo "--- log tail of $pod" >&2
    kubectl --context "$ctx" -n "$NS" logs --tail=30 "$pod" >&2 || true
  done
}

fail() {
  echo "E2E FAIL: $*" >&2
  if [ "$started_cluster" = 1 ]; then dump_state; fi
  exit 1
}

cleanup() {
  local status=$?
  if [ "$started_cluster" = 1 ] && [ "${KEEP_CLUSTER:-0}" != 1 ]; then
    kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
  fi
  if [ -n "${kind_config:-}" ]; then rm -f "$kind_config"; fi
  return "$status"
}
trap cleanup EXIT
# Any command that fails without its own check ends the run with a message and the pod states.
trap 'fail "command failed (line $LINENO): $BASH_COMMAND"' ERR

for tool in docker kind kubectl python3; do
  command -v "$tool" >/dev/null 2>&1 || { echo "need $tool on the PATH" >&2; exit 2; }
done
if [ $((RECORDS % 10)) -ne 0 ] || [ "$RECORDS" -lt 1000 ]; then
  echo "RECORDS must be a multiple of 10 and at least 1000" >&2
  exit 2
fi

k() { kubectl --context "$ctx" -n "$NS" "$@"; }

# JSON helper: `jq_py '<python expression over d>'` reads JSON on stdin.
jq_py() { python3 -I -c 'import json,sys; d=json.load(sys.stdin); print(eval(sys.argv[1]))' "$1"; }
b64() { printf '%s' "$1" | base64 | tr -d '\n'; }

# grpc <method> <json>: one unary call through the NodePort Service (any ready pod routes).
grpc() {
  docker run --rm --network kind -v "$proto_dir:/proto:ro" "$GRPCURL_IMAGE" \
    -plaintext -max-time 20 -import-path /proto -proto rations/v1/rations.proto \
    -d "$2" "$node_ip:$NODE_PORT" "rations.v1.$1"
}

# retry <seconds> <description> <command...>: run until it succeeds or the time is up.
retry() {
  local limit=$1 what=$2 deadline last=""
  shift 2
  deadline=$(($(date +%s) + limit))
  until last="$("$@" 2>&1)"; do
    if [ "$(date +%s)" -ge "$deadline" ]; then fail "timed out after ${limit}s: $what (last attempt: ${last:-no output})"; fi
    sleep 0.5
  done
}

expect_eq() { # description, actual, expected
  if [ "$2" != "$3" ]; then fail "$1: got '$2', expected '$3'"; fi
  note "ok: $1 = $3"
}

# ---------------------------------------------------------------- queries

count_json() { # filter-json read-preference
  grpc Data/Count "{\"collection\":\"$COLLECTION\",\"filter\":$1,\"readPreference\":\"$2\"}" | jq_py 'int(d.get("count", 0))'
}
filter_range_n() { echo "{\"range\":{\"field\":\"n\",\"min\":{\"inclusive\":$1},\"max\":{\"exclusive\":$2}}}"; }
filter_all='{"matchAll":true}'

# The base records are n in [0, RECORDS); tail records have n >= RECORDS and cat "tail".
base_count() { count_json "$(filter_range_n 0 "$RECORDS")" "$1"; }

check_queries() { # label
  local label=$1 pref cat expect_cat=$((RECORDS / 10)) out
  log "queries ($label)"
  for pref in READ_PREFERENCE_MASTER READ_PREFERENCE_REPLICA_OK; do
    expect_eq "$label: records n in [0,$RECORDS) ($pref)" "$(base_count "$pref")" "$RECORDS"
  done
  for n in $(seq 0 9); do
    cat="c$n"
    expect_eq "$label: records with cat=$cat" \
      "$(count_json "{\"eq\":{\"field\":\"cat\",\"value\":\"$(b64 "$cat")\"}}" READ_PREFERENCE_MASTER)" "$expect_cat"
  done
  expect_eq "$label: records with n in [100,200)" "$(count_json "$(filter_range_n 100 200)" READ_PREFERENCE_MASTER)" 100
  out="$(grpc Data/Query "{\"collection\":\"$COLLECTION\",\"filter\":$(filter_range_n 0 "$RECORDS"),\"groupBy\":[\"cat\"],\"reducers\":[{\"kind\":\"KIND_COUNT\"}]}")"
  expect_eq "$label: groups by cat" "$(jq_py 'int(d["total"])' <<<"$out")" 10
  expect_eq "$label: smallest group size" "$(jq_py 'min(int(g["reduced"][0]["count"]) for g in d["groups"])' <<<"$out")" "$expect_cat"
  expect_eq "$label: largest group size" "$(jq_py 'max(int(g["reduced"][0]["count"]) for g in d["groups"])' <<<"$out")" "$expect_cat"
  expect_eq "$label: grouped records across all shards" "$(jq_py 'sum(int(g["reduced"][0]["count"]) for g in d["groups"])' <<<"$out")" "$RECORDS"
  # Filter first, then aggregate: each category contributes ten rows from [100,200),
  # even when those records are distributed across different partitions.
  out="$(grpc Data/Query "{\"collection\":\"$COLLECTION\",\"filter\":$(filter_range_n 100 200),\"groupBy\":[\"cat\"],\"reducers\":[{\"kind\":\"KIND_COUNT\"}]}")"
  expect_eq "$label: filtered aggregation group count" "$(jq_py 'int(d["total"])' <<<"$out")" 10
  expect_eq "$label: filtered aggregation smallest group" "$(jq_py 'min(int(g["reduced"][0]["count"]) for g in d["groups"])' <<<"$out")" 10
  expect_eq "$label: filtered aggregation largest group" "$(jq_py 'max(int(g["reduced"][0]["count"]) for g in d["groups"])' <<<"$out")" 10
  out="$(grpc Data/Query "{\"collection\":\"$COLLECTION\",\"filter\":$(filter_range_n 0 "$RECORDS"),\"reducers\":[{\"kind\":\"KIND_SUM\",\"field\":\"n\"}]}")"
  expect_eq "$label: sum of n" "$(jq_py 'int(d["groups"][0]["reduced"][0]["number"])' <<<"$out")" $((RECORDS * (RECORDS - 1) / 2))
  out="$(grpc Data/Get "{\"collection\":\"$COLLECTION\",\"key\":\"k42\",\"readPreference\":\"READ_PREFERENCE_MASTER\"}")"
  expect_eq "$label: get k42" "$(jq_py '",".join(sorted(f["name"] + "=" + __import__("base64").b64decode(f["value"]).decode() for f in d["fields"]))' <<<"$out")" "cat=c2,n=42,name=item-42"
}

# ---------------------------------------------------------------- cluster status

status_json() { grpc Admin/ClusterStatus '{}'; }
# partition_field <status json> <partition> <python expression over p>
partition_field() {
  jq_py "[p for p in d['partitions'] if int(p.get('partition', 0)) == $2][0].get('$3', '')" <<<"$1"
}

uploads_caught_up() {
  local out p
  out="$(status_json)" || return 1
  python3 -I -c '
import json, sys
d = json.load(sys.stdin)
ps = d["partitions"]
ok = len(ps) == int(sys.argv[1]) and all(
    int(p.get("lastUploadedLsn", 0)) > 0 and int(p.get("lastUploadedLsn", 0)) >= int(p.get("masterLsn", 0))
    and not p.get("restoring", False)
    for p in ps)
sys.exit(0 if ok else 1)' "$PARTITIONS" <<<"$out"
}

# A key that the cluster routes to partition <n>.
key_of_partition() {
  python3 -I -c '
import sys, zlib
n, p = int(sys.argv[1]), int(sys.argv[2])
print(next("probe-%d" % i for i in range(1000) if zlib.crc32(("probe-%d" % i).encode()) % 5040 % p == n))' "$1" "$PARTITIONS"
}

# ---------------------------------------------------------------- data loading

# batches <first n> <count> <cat or empty>: WriteBatch messages as JSON lines on stdout.
batches() {
  python3 -I -c '
import base64, json, sys
first, count, batch, cat, coll = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), sys.argv[4], sys.argv[5]
b = lambda s: base64.b64encode(s.encode()).decode()
for lo in range(first, first + count, batch):
    recs = []
    for n in range(lo, min(lo + batch, first + count)):
        recs.append({"key": "k%d" % n, "fields": [
            {"name": "name", "value": b("item-%d" % n)},
            {"name": "cat", "value": b(cat or "c%d" % (n % 10))},
            {"name": "n", "value": b(str(n))}]})
    print(json.dumps({"collection": coll, "records": recs, "acks": "ACKS_ALL"}))' \
    "$1" "$2" "$BATCH" "${3:-}" "$COLLECTION"
}

load() { # first count cat
  batches "$1" "$2" "${3:-}" | docker run --rm -i --network kind -v "$proto_dir:/proto:ro" "$GRPCURL_IMAGE" \
    -plaintext -max-time 600 -import-path /proto -proto rations/v1/rations.proto \
    -d @ "$node_ip:$NODE_PORT" rations.v1.Data/WriteBatch
}

# ---------------------------------------------------------------- 1. cluster and images

log "kind cluster $CLUSTER"
if [ "${SKIP_BUILD:-0}" != 1 ]; then
  docker build -f "$root/Dockerfile" -t "$IMAGE" "$root"
fi
docker image inspect "$IMAGE" >/dev/null 2>&1 || { echo "image $IMAGE does not exist (build it or unset SKIP_BUILD)" >&2; exit 2; }
for img in "$MINIO_IMAGE" "$GRPCURL_IMAGE"; do
  docker image inspect "$img" >/dev/null 2>&1 || docker pull "$img"
done

kind delete cluster --name "$CLUSTER" >/dev/null 2>&1 || true
started_cluster=1
# restrict_oom_score_adj: where the Docker daemon itself runs in a restricted sandbox, runc in the
# node cannot lower a container's oom_score_adj ("failed to update /proc/self/oom_score_adj:
# Permission denied", shown as "can't get final child's PID from pipe") and no pod starts.
# With the setting, containerd clamps the value to its own instead. Harmless elsewhere.
kind_config="$(mktemp -t rations-kind.XXXXXX)"
cat >"$kind_config" <<'YAML'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
containerdConfigPatches:
  - |-
    [plugins."io.containerd.cri.v1.runtime"]
      restrict_oom_score_adj = true
nodes:
  - role: control-plane
  - role: worker
  - role: worker
YAML
kind create cluster --name "$CLUSTER" --image "$NODE_IMAGE" --config "$kind_config" --wait 120s
rm -f "$kind_config"
node="$CLUSTER-control-plane"
node_ip="$(docker inspect -f '{{(index .NetworkSettings.Networks "kind").IPAddress}}' "$node")"
[ -n "$node_ip" ] || fail "cannot find the IP of $node on the kind network"

# `kind load docker-image` breaks with the containerd image store of recent Docker versions,
# so pipe the images (only the host platform: the other blobs of a multi-platform image are not exported) into the node's containerd directly.
for img in "$IMAGE" "$MINIO_IMAGE"; do
  docker save "$img" | docker exec -i "$node" ctr -n k8s.io images import - >/dev/null \
    || fail "cannot load image $img into the kind node"
done
kubectl --context "$ctx" create namespace "$NS" >/dev/null

# ---------------------------------------------------------------- 2. MinIO

log "MinIO"
k apply -f - <<EOF
apiVersion: v1
kind: Secret
metadata:
  name: s3-creds
stringData:
  AWS_ACCESS_KEY_ID: $S3_USER
  AWS_SECRET_ACCESS_KEY: $S3_PASSWORD
  AWS_REGION: us-east-1
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: minio
spec:
  replicas: 1
  strategy: { type: Recreate }
  selector:
    matchLabels: { app: minio }
  template:
    metadata:
      labels: { app: minio }
    spec:
      containers:
        - name: minio
          image: $MINIO_IMAGE
          imagePullPolicy: Never
          env:
            - { name: MINIO_ROOT_USER, value: $S3_USER }
            - { name: MINIO_ROOT_PASSWORD, value: $S3_PASSWORD }
            - { name: MINIO_DEFAULT_BUCKETS, value: $BUCKET }
          ports:
            - containerPort: 9000
          readinessProbe:
            httpGet: { path: /minio/health/ready, port: 9000 }
            periodSeconds: 2
          volumeMounts:
            - { name: data, mountPath: /bitnami/minio/data }
      volumes:
        - name: data
          emptyDir: {}
---
apiVersion: v1
kind: Service
metadata:
  name: minio
spec:
  selector: { app: minio }
  ports:
    - { port: 9000, targetPort: 9000 }
EOF
k rollout status deployment/minio --timeout=180s || fail "MinIO did not become ready"
# The bitnami image creates the bucket (MINIO_DEFAULT_BUCKETS) after the server starts.
mc() { k exec deploy/minio -- mc --config-dir /tmp/mc "$@"; }
retry 60 "MinIO alias" mc alias set local http://localhost:9000 "$S3_USER" "$S3_PASSWORD"
retry 60 "bucket $BUCKET" mc ls "local/$BUCKET"

# ---------------------------------------------------------------- 3. chart

log "chart: $PARTITIONS partitions x $REPLICAS replicas"
values=(
  --set "image.repository=${IMAGE%:*}" --set "image.tag=${IMAGE##*:}" --set image.pullPolicy=Never
  --set "partitions=$PARTITIONS" --set "replicas=$REPLICAS"
  --set defaultAcks=all --set minInsyncReplicas=1
  --set "s3.bucket=$BUCKET" --set "s3.prefix=$PREFIX" --set s3.region=us-east-1
  --set "s3.endpoint=http://minio.$NS.svc.cluster.local:9000" --set s3.existingSecret=s3-creds
  --set s3.segmentIntervalMs=1000 --set s3.snapshotIntervalSecs=60
  --set resources.requests.cpu=100m --set resources.requests.memory=256Mi --set resources.limits.memory=1Gi
)
# Render and apply (the objects are what `helm install` would create). Like
# deploy/helm/test.sh, the alpine/helm image renders when helm is not installed.
render_with() { # chart values...
  if command -v helm >/dev/null 2>&1; then
    helm template "$RELEASE" "$root/deploy/helm/rations" --namespace "$NS" "$@"
  else
    docker run --rm -v "$root/deploy/helm:/work:ro" -w /work "alpine/helm:${HELM_IMAGE_TAG:-3.16.3}" \
      template "$RELEASE" rations --namespace "$NS" "$@"
  fi
}
render_chart() { render_with "${values[@]}"; }
render_chart | k apply -f - >/dev/null
# Clients reach "any pod" through a NodePort Service on the kind node (only ready pods).
k apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Service
metadata:
  name: rations-e2e-client
spec:
  type: NodePort
  selector:
    app.kubernetes.io/name: rations
    app.kubernetes.io/instance: $RELEASE
  ports:
    - { port: 50051, targetPort: grpc, nodePort: $NODE_PORT }
EOF

t_deploy=$(now_ms)
for p in $(seq 0 $((PARTITIONS - 1))); do
  k rollout status "statefulset/$RELEASE-p$p" --timeout="${TIMEOUT_READY}s" || fail "partition $p did not become ready (all $REPLICAS pods)"
done
note "all $((PARTITIONS * REPLICAS)) pods ready in $(secs $(($(now_ms) - t_deploy))) s"

masters_named() {
  [ "$(status_json | jq_py "sum(1 for p in d['partitions'] if p.get('master'))")" = "$PARTITIONS" ]
}
retry 60 "ClusterStatus names a master for every partition" masters_named
status="$(status_json)"
for p in $(seq 0 $((PARTITIONS - 1))); do
  note "partition $p: master $(partition_field "$status" "$p" master), generation $(partition_field "$status" "$p" generation)"
  expect_eq "partition $p replicas listed" "$(jq_py "len([p for p in d['partitions'] if int(p.get('partition', 0)) == $p][0].get('replicas', []))" <<<"$status")" $((REPLICAS - 1))
done

# Three kind nodes make this a real multi-node test, not merely multiple pods on one node.
pod_placement="$(k get pods -l app.kubernetes.io/name=rations -o json)"
for p in $(seq 0 $((PARTITIONS - 1))); do
  nodes="$(jq_py "len(set(x['spec'].get('nodeName','') for x in d['items'] if x['metadata']['name'].startswith('$RELEASE-p$p-')))" <<<"$pod_placement")"
  [ "$nodes" -ge 2 ] || fail "partition $p replicas are not spread across nodes (found $nodes)"
  note "partition $p replicas span $nodes Kubernetes nodes"
done

# ---------------------------------------------------------------- 4. load and query

log "load $RECORDS records (acks=ALL)"
grpc Admin/CreateCollection "{\"name\":\"$COLLECTION\",\"schema\":[{\"name\":\"name\",\"type\":\"FIELD_TYPE_TEXT\"},{\"name\":\"cat\",\"type\":\"FIELD_TYPE_TEXT\"},{\"name\":\"n\",\"type\":\"FIELD_TYPE_NUMERIC\"}]}" >/dev/null \
  || fail "CreateCollection failed"
t_load=$(now_ms)
out="$(load 0 "$RECORDS")" || fail "WriteBatch failed: $out"
expect_eq "records written" "$(jq_py 'int(d["written"])' <<<"$out")" "$RECORDS"
expect_eq "records rejected" "$(jq_py 'len(d.get("rejected", []))' <<<"$out")" 0
note "loaded in $(secs $(($(now_ms) - t_load))) s"
check_queries "after load"

log "data reaches MinIO"
retry 120 "every partition uploaded everything (lastUploadedLsn >= masterLsn)" uploads_caught_up
for p in $(seq 0 $((PARTITIONS - 1))); do
  listing="$(mc ls --recursive "local/$BUCKET/$PREFIX/")"
  grep -q "/p$p/e[0-9]\{20\}/log/.*\.seg" <<<"$listing" || fail "no log segment for partition $p in MinIO"
  grep -q "/p$p/e[0-9]\{20\}/snap/.*\.snap" <<<"$listing" || fail "no snapshot for partition $p in MinIO"
done
note "log segments and snapshots exist for every partition"

# ---------------------------------------------------------------- 5. failover

log "failover: delete the master of partition 0"
status="$(status_json)"
old_master="$(partition_field "$status" 0 master)"
old_gen="$(partition_field "$status" 0 generation)"
[ -n "$old_master" ] || fail "partition 0 has no master"
probe_key="$(key_of_partition 0)"
probe_write() {
  grpc Data/Insert "{\"collection\":\"$COLLECTION\",\"key\":\"$probe_key\",\"fields\":[{\"name\":\"name\",\"value\":\"$(b64 probe)\"},{\"name\":\"cat\",\"value\":\"$(b64 probe)\"},{\"name\":\"n\",\"value\":\"$(b64 -1)\"}],\"acks\":\"ACKS_LEADER\"}"
}
probe_write >/dev/null || fail "probe write before the failover failed"
note "master of partition 0 is $old_master (generation $old_gen); deleting it"
t0=$(now_ms)
k delete pod "$old_master" --grace-period=1 >/dev/null
# Done when a write succeeds and the status names another master with a newer generation (a
# write through the old master while it shuts down must not count).
failed_over() {
  probe_write >/dev/null || return 1
  local st
  st="$(status_json)" || return 1
  [ "$(partition_field "$st" 0 master)" != "$old_master" ] && [ "$(partition_field "$st" 0 generation)" -gt "$old_gen" ]
}
retry "$TIMEOUT_FAILOVER" "partition 0 has a new master and takes writes" failed_over
t_failover=$(($(now_ms) - t0))
new_status="$(status_json)"
new_master="$(partition_field "$new_status" 0 master)"
new_gen="$(partition_field "$new_status" 0 generation)"
note "first successful write to partition 0 after $(secs "$t_failover") s"
[ "$new_master" != "$old_master" ] || fail "partition 0 master did not change ($new_master)"
[ "$new_gen" -gt "$old_gen" ] || fail "partition 0 generation did not increase ($old_gen -> $new_gen)"
expect_eq "partition 0 change reason" "$(partition_field "$new_status" 0 lastChangeReason)" failover
note "new master $new_master, generation $new_gen"
for p in $(seq 0 $((PARTITIONS - 1))); do
  k rollout status "statefulset/$RELEASE-p$p" --timeout="${TIMEOUT_READY}s" || fail "partition $p not ready after the failover"
done
t_rejoin=$(($(now_ms) - t0))
note "replacement pod ready again $(secs "$t_rejoin") s after the delete"
retry 60 "queries answer" count_json "$filter_all" READ_PREFERENCE_MASTER
# The probe record has n = -1, outside the base range, so the base checks stay exact. Nothing
# was acknowledged only by the dead master (acks=ALL), so nothing may be missing.
check_queries "after failover"

# ---------------------------------------------------------------- 6. total loss and restore

log "restore: delete every rations pod"
retry 120 "every partition uploaded everything again after the failover" uploads_caught_up
note "writing $TAIL_RECORDS more records, then deleting every pod at once"
load "$RECORDS" "$TAIL_RECORDS" tail >/dev/null || fail "tail write failed"
status="$(status_json)"
gen_before=$(partition_field "$status" 0 generation)
gen_before_1=$(partition_field "$status" 1 generation)
t0=$(now_ms)
k delete pods -l app.kubernetes.io/name=rations --grace-period=0 --force --wait=false >/dev/null 2>&1
# Done when the data is served again and both partitions show a restore (a new generation):
# a query answered by a pod that was not killed yet must not count.
restored() {
  local st
  [ "$(count_json "$filter_all" READ_PREFERENCE_MASTER)" -ge "$RECORDS" ] || return 1
  st="$(status_json)" || return 1
  [ "$(partition_field "$st" 0 generation)" -gt "$gen_before" ] && [ "$(partition_field "$st" 1 generation)" -gt "$gen_before_1" ]
}
retry "$TIMEOUT_RESTORE" "the cluster serves the restored data" restored
t_restore=$(($(now_ms) - t0))
note "first successful query over all partitions $(secs "$t_restore") s after deleting every pod"
for p in $(seq 0 $((PARTITIONS - 1))); do
  k rollout status "statefulset/$RELEASE-p$p" --timeout="${TIMEOUT_READY}s" || fail "partition $p not ready after the restore"
done
t_all_ready=$(($(now_ms) - t0))
note "all pods ready again $(secs "$t_all_ready") s after the delete"
check_queries "after restore"

total="$(count_json "$filter_all" READ_PREFERENCE_MASTER)"
# Written in all: the base records, the failover probe record and the tail.
written=$((RECORDS + 1 + TAIL_RECORDS))
lost=$((written - total))
[ "$total" -le "$written" ] || fail "more records after the restore ($total) than ever written"
note "records after restore: $total of $written written; lost in the loss window: $lost (all from the last ~second of writes)"
[ "$total" -ge $((RECORDS + 1)) ] || fail "records uploaded before the loss are missing ($total)"
[ "$lost" -le "$TAIL_RECORDS" ] || fail "lost more than the tail"
status="$(status_json)"
for p in $(seq 0 $((PARTITIONS - 1))); do
  expect_eq "partition $p change reason" "$(partition_field "$status" "$p" lastChangeReason)" restore
done
gen_after=$(partition_field "$status" 0 generation)
[ "$gen_after" -gt "$gen_before" ] || fail "partition 0 generation did not increase on restore ($gen_before -> $gen_after)"
note "partition 0 generation $gen_before -> $gen_after; last LSN recovered $(partition_field "$status" 0 lastChangeLsn)"

# ---------------------------------------------------------------- 7. total loss, local snapshots

log "local snapshots: a volume per pod, no S3"
values_local=(
  --set "image.repository=${IMAGE%:*}" --set "image.tag=${IMAGE##*:}" --set image.pullPolicy=Never
  --set "partitions=$PARTITIONS" --set "replicas=$REPLICAS"
  --set defaultAcks=all --set minInsyncReplicas=1
  --set persistence.enabled=true --set persistence.size=1Gi --set persistence.snapshotIntervalSecs=5
  --set orphanRestoreMs=10000
  --set resources.requests.cpu=100m --set resources.requests.memory=256Mi --set resources.limits.memory=1Gi
)
# A fresh deployment: volumes can only be added when the StatefulSets are created, and the
# election starts over without the leases of the S3 deployment.
k delete statefulset -l app.kubernetes.io/name=rations --wait=true >/dev/null
k delete lease --all >/dev/null
render_with "${values_local[@]}" | k apply -f - >/dev/null
for p in $(seq 0 $((PARTITIONS - 1))); do
  k rollout status "statefulset/$RELEASE-p$p" --timeout="${TIMEOUT_READY}s" || fail "partition $p did not become ready with volumes"
done
retry 60 "ClusterStatus names a master for every partition (volumes)" masters_named
grpc Admin/CreateCollection "{\"name\":\"$COLLECTION\",\"schema\":[{\"name\":\"name\",\"type\":\"FIELD_TYPE_TEXT\"},{\"name\":\"cat\",\"type\":\"FIELD_TYPE_TEXT\"},{\"name\":\"n\",\"type\":\"FIELD_TYPE_NUMERIC\"}]}" >/dev/null \
  || fail "CreateCollection failed (volumes)"
out="$(load 0 "$RECORDS")" || fail "WriteBatch failed (volumes): $out"
expect_eq "records written (volumes)" "$(jq_py 'int(d["written"])' <<<"$out")" "$RECORDS"
check_queries "volumes: after load"
note "waiting for every pod to write a snapshot (every 5 s)"
sleep 12

status="$(status_json)"
gen_before=$(partition_field "$status" 0 generation)
gen_before_1=$(partition_field "$status" 1 generation)
log "local snapshots: delete every rations pod"
t0=$(now_ms)
k delete pods -l app.kubernetes.io/name=rations --grace-period=0 --force --wait=false >/dev/null 2>&1
recovered_locally() {
  local st
  [ "$(count_json "$filter_all" READ_PREFERENCE_MASTER)" -ge "$RECORDS" ] || return 1
  st="$(status_json)" || return 1
  [ "$(partition_field "$st" 0 generation)" -gt "$gen_before" ] && [ "$(partition_field "$st" 1 generation)" -gt "$gen_before_1" ]
}
retry "$TIMEOUT_RESTORE" "the cluster serves the data of the local snapshots" recovered_locally
t_local=$(($(now_ms) - t0))
note "first successful query over all partitions $(secs "$t_local") s after deleting every pod"
for p in $(seq 0 $((PARTITIONS - 1))); do
  k rollout status "statefulset/$RELEASE-p$p" --timeout="${TIMEOUT_READY}s" || fail "partition $p not ready after the recovery"
done
check_queries "after recovery from local snapshots"
status="$(status_json)"
for p in $(seq 0 $((PARTITIONS - 1))); do
  expect_eq "partition $p change reason (local snapshots)" "$(partition_field "$status" "$p" lastChangeReason)" restore
done
gen_after=$(partition_field "$status" 0 generation)
[ "$gen_after" -gt "$gen_before" ] || fail "partition 0 generation did not increase on recovery ($gen_before -> $gen_after)"
note "partition 0 generation $gen_before -> $gen_after"

log "OK"
note "TIMINGS failover_first_write_s=$(secs "$t_failover") failover_pod_rejoined_s=$(secs "$t_rejoin") restore_first_query_s=$(secs "$t_restore") restore_all_ready_s=$(secs "$t_all_ready") local_first_query_s=$(secs "$t_local") records=$RECORDS lost_tail=$lost"
if [ -n "${RESULT_FILE:-}" ]; then
  {
    echo "failover_first_write_s=$(secs "$t_failover")"
    echo "failover_pod_rejoined_s=$(secs "$t_rejoin")"
    echo "restore_first_query_s=$(secs "$t_restore")"
    echo "restore_all_ready_s=$(secs "$t_all_ready")"
    echo "local_first_query_s=$(secs "$t_local")"
    echo "records=$RECORDS"
    echo "lost_tail=$lost"
  } >"$RESULT_FILE"
fi
