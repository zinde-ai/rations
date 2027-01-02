#!/usr/bin/env bash
# Lints the chart and checks what `helm template` renders (T034).
#
# Needs: bash, python3 with PyYAML, and either `helm` on the PATH or `docker` (then the
# alpine/helm image runs helm). Usage: deploy/helm/test.sh
#
# The last steps need a cluster: they raise `partitions` from 2 to 3 and from 2 to 4 while records are
# read, let a cluster grow by itself, upgrade it, and uninstall it, and let a Prometheus scrape it, in namespaces of
# their own that they delete. They are skipped unless both of these are set, and need helm, kubectl and cargo:
#   KUBE_CONTEXT  the kubectl context of the cluster
#   IMAGE         repository:tag of a server image that the cluster has or can pull; with kind:
#                 docker build -t rations-server:test . && kind load docker-image rations-server:test
#   RECORDS       how many records to store (default 20000, about 500 bytes each)
#   PROMETHEUS_IMAGE_TAG  tag of prom/prometheus, which the cluster has or can pull (default v3.5.0)
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
chart="$here/rations"
. "$here/cluster.sh"
before="$tmp"

python3 -c 'import yaml' 2>/dev/null || { echo "need python3 with PyYAML (pip3 install pyyaml)" >&2; exit 2; }

if command -v helm >/dev/null 2>&1; then
  helm() { command helm "$@"; }
elif command -v docker >/dev/null 2>&1; then
  helm() { docker run --rm -i -v "$here:/work:ro" -w /work "alpine/helm:${HELM_IMAGE_TAG:-3.16.3}" "$@"; }
  chart="rations"
else
  echo "need helm or docker" >&2
  exit 2
fi

echo "== helm lint"
helm lint "$chart"
helm lint "$chart" --set partitions=3 --set replicas=2 --set s3.bucket=b

render() { helm template "$@"; }

echo "== the S3 sink is deprecated (T066): the StatefulSets say so only with a bucket"
# Captured first: `grep -q` exiting early would SIGPIPE helm under pipefail.
with_bucket="$(render rel "$chart" --set s3.bucket=b)"
without_bucket="$(render rel "$chart")"
grep -q "rations.io/deprecated: \"The S3 sink" <<<"$with_bucket"
if grep -q "rations.io/deprecated" <<<"$without_bucket"; then
  echo "unexpected deprecation annotation without s3.bucket" >&2
  exit 1
fi
check() { python3 "$here/check_render.py" "$@"; }

echo "== gRPC is the only protocol: no Redis port or listen setting is rendered (T191)"
if grep -q 'RATIONS_REDIS_LISTEN\|targetPort: redis\|name: redis' <<<"$without_bucket"; then
  echo "unexpected Redis endpoint" >&2
  exit 1
fi

echo "== local snapshots on a volume per pod (T067) are off by default and on with persistence.enabled"
with_volumes="$(render rel "$chart" --set persistence.enabled=true --set persistence.size=5Gi --set persistence.storageClass=fast --set persistence.snapshotIntervalSecs=60)"
grep -q 'RATIONS_SNAPSHOT_DIR' <<<"$with_volumes"
grep -q 'value: /data/snapshots' <<<"$with_volumes"
grep -q 'RATIONS_SNAPSHOT_INTERVAL_SECS' <<<"$with_volumes"
grep -q 'value: "60"' <<<"$with_volumes"
grep -q 'volumeClaimTemplates' <<<"$with_volumes"
grep -q 'storage: "5Gi"' <<<"$with_volumes"
grep -q 'storageClassName: "fast"' <<<"$with_volumes"
grep -q 'mountPath: /data' <<<"$with_volumes"
grep -q 'fsGroup: 65532' <<<"$with_volumes"
# One claim template per StatefulSet, one StatefulSet per partition.
test "$(grep -c 'volumeClaimTemplates' <<<"$(render rel "$chart" --set persistence.enabled=true --set partitions=3)")" = 3
if grep -q 'RATIONS_SNAPSHOT_DIR\|volumeClaimTemplates\|fsGroup' <<<"$without_bucket"; then
  echo "unexpected volumes by default" >&2
  exit 1
fi

echo "== the dictionaries: a volume of the user, read-only, with and without persistence.enabled; none by default"
claim=(--set dictionaries.volume.persistentVolumeClaim.claimName=words --set partitions=2)
for persistence in true false; do
  render rel "$chart" "${claim[@]}" --set persistence.enabled="$persistence" | python3 -c '
import sys, yaml
data = sys.argv[1] == "true"
sets = [d for d in yaml.safe_load_all(sys.stdin) if d and d["kind"] == "StatefulSet"]
assert len(sets) == 2, len(sets)
for made in sets:
    pod = made["spec"]["template"]["spec"]
    assert pod["volumes"] == [{"name": "dictionaries", "persistentVolumeClaim": {"claimName": "words"}}], pod["volumes"]
    server = pod["containers"][0]
    mounts = [{"name": "data", "mountPath": "/data"}] if data else []
    mounts.append({"name": "dictionaries", "mountPath": "/dictionaries", "readOnly": True})
    assert server["volumeMounts"] == mounts, server["volumeMounts"]
    env = {e["name"]: e.get("value") for e in server["env"]}
    assert env["RATIONS_DICTIONARY_DIR"] == "/dictionaries", env
' "$persistence"
done
# Values of a release from before there were dictionaries (`helm upgrade --reuse-values`).
none="$(render rel "$chart" --set persistence.enabled=true --set dictionaries=null)"
for rendered in "$without_bucket" "$with_volumes" "$none"; do
  if grep -qi 'dictionar\|^ *volumes:' <<<"$rendered"; then
    echo "unexpected dictionaries by default" >&2
    exit 1
  fi
done

echo "== the memory guard and its warning: 0 turns them off, and a value that is not set is left to the server"
for name in memoryGuardPercent:RATIONS_MEMORY_GUARD_PERCENT memoryWarnPercent:RATIONS_MEMORY_WARN_PERCENT; do
  variable="${name#*:}"
  name="server.${name%:*}"
  off="$(render rel "$chart" --set "$name=0")"
  grep -A1 "$variable" <<<"$off" | grep -q 'value: "0"'
  for unset in null ''; do
    not_set="$(render rel "$chart" --set "$name=$unset")"
    if grep -q "$variable" <<<"$not_set"; then
      echo "unexpected $variable without a value" >&2
      exit 1
    fi
  done
done

echo "== the limits of calls, cursors and replies: 0 turns them off, and a value that is not set is left to the server"
for name in maxCalls:RATIONS_MAX_CALLS maxCursorBytes:RATIONS_MAX_CURSOR_BYTES maxReplyBytes:RATIONS_MAX_REPLY_BYTES; do
  variable="${name#*:}"
  name="${name%:*}"
  if grep -q "$variable" <<<"$without_bucket"; then
    echo "unexpected $variable by default" >&2
    exit 1
  fi
  for unset in null ''; do
    not_set="$(render rel "$chart" --set "server.$name=$unset")"
    if grep -q "$variable" <<<"$not_set"; then
      echo "unexpected $variable without a value" >&2
      exit 1
    fi
  done
  for number in 0 1073741824; do
    given="$(render rel "$chart" --set "server.$name=$number")"
    grep -A1 "$variable" <<<"$given" | grep -q "value: \"$number\""
    # From a file it is another kind of number.
    given="$(render rel "$chart" -f - <<<"server: {$name: $number}")"
    grep -A1 "$variable" <<<"$given" | grep -q "value: \"$number\""
  done
done

echo "== metrics: every StatefulSet has the variables with an endpoint, and none has one without"
render rel "$chart" --namespace ns --set partitions=2 --set metrics.intervalSecs=30 \
  --set metrics.otlpEndpoint=http://otel:4318/v1/metrics | check metrics
if grep -q 'RATIONS_METRICS\|OTEL_' <<<"$without_bucket"; then
  echo "unexpected metrics variables without an endpoint" >&2
  exit 1
fi

echo "== metrics: a name that extraEnv sets is there once, with the value of extraEnv"
metrics=(--namespace ns --set partitions=2 --set metrics.intervalSecs=30
  --set metrics.otlpEndpoint=http://otel:4318/v1/metrics)
render rel "$chart" "${metrics[@]}" \
  --set 'extraEnv[0].name=OTEL_SERVICE_NAME' --set 'extraEnv[0].value=mine' | check metrics mine
render rel "$chart" "${metrics[@]}" \
  --set 'extraEnv[0].name=OTEL_SERVICE_NAME' --set 'extraEnv[0].value=mine' \
  --set 'extraEnv[1].name=OTEL_RESOURCE_ATTRIBUTES' --set 'extraEnv[1].value=team=a' | check metrics mine team=a

echo "== metrics: a scrape port for the pods of every partition, in no Service; none without one"
render rel "$chart" --set partitions=2 --set autoGrow.enabled=true --set autoGrow.maxPartitions=4 \
  --set metrics.scrapePort=9464 | check scrape 9464
render rel "$chart" >"$before"
for unset in 0 null ''; do
  render rel "$chart" --set "metrics.scrapePort=$unset" | check same_sets "$before"
done

echo "== defaults (1 partition, 3 replicas, no bucket)"
render rel "$chart" --namespace ns | check defaults

echo "== 3 partitions x 2 replicas, S3, secret, role annotation, overrides"
render rel "$chart" --namespace ns \
  --set partitions=3 --set replicas=2 \
  --set defaultAcks=all --set minInsyncReplicas=1 --set replicaLagMaxMs=5000 \
  --set s3.bucket=my-bucket --set s3.prefix=pre --set s3.region=eu-west-1 \
  --set s3.endpoint=http://minio:9000 --set s3.existingSecret=s3-creds \
  --set s3.segmentBytes=8388608 --set s3.snapshotsKept=5 \
  --set 'serviceAccount.annotations.eks\.amazonaws\.com/role-arn=arn:aws:iam::1:role/r' \
  --set image.repository=reg/rations --set image.tag=v9 \
  --set server.shards=16 --set server.memoryGuardPercent=10 --set server.memoryWarnPercent=60 --set resources.limits.memory=4Gi \
  --set clusterDomain=cluster.example \
  | check full

echo "== more partitions or replicas change no pod template, so no running pod is restarted"
render rel "$chart" --namespace ns --set partitions=3 >"$before"
render rel "$chart" --namespace ns --set partitions=4 | check grown "$before"
render rel "$chart" --namespace ns --set partitions=3 --set replicas=5 | check scaled "$before"

echo "== autoGrow is off by default; on, it adds the controller and changes nothing else"
if grep -q 'controller\|remove-added\|partition-template' <<<"$without_bucket"; then
  echo "unexpected controller without autoGrow" >&2
  exit 1
fi
own=(--namespace ns --set partitions=2 --set persistence.enabled=true --set nodeSelector.disk=ssd
  --set 'tolerations[0].operator=Exists' --set 'imagePullSecrets[0].name=pull' --set podLabels.a=b
  --set podAnnotations.a=b --set 'extraEnv[0].name=A' --set 'extraEnv[0].value=b'
  --set 'topologySpreadConstraints[0].maxSkew=1' --set affinity.podAntiAffinity.a=b)
grows=(--set autoGrow.enabled=true --set autoGrow.maxPartitions=4)
render rel "$chart" "${own[@]}" >"$before"
render rel "$chart" "${own[@]}" "${grows[@]}" | check autogrow "$before"
render rel "$chart" --set partitions=1 --set autoGrow.enabled=true --set autoGrow.maxPartitions=1 | check full_max 1
render rel "$chart" --set partitions=4 "${grows[@]}" | check full_max 4
render rel "$chart" "${grows[@]}" --set rbac.create=false --set serviceAccount.create=false \
  --set autoGrow.serviceAccountName=mine | check own_account
no_hooks="$(render rel "$chart" --no-hooks "${grows[@]}")"
grep -q 'name: rel-controller' <<<"$no_hooks"
if grep -q 'remove-added\|kind: Job' <<<"$no_hooks"; then
  echo "unexpected objects of the uninstall without hooks" >&2
  exit 1
fi

echo "== a PodDisruptionBudget per partition, unless it is turned off or there is one replica"
two=(--namespace ns --set partitions=2)
render rel "$chart" "${two[@]}" >"$before"
check disruption 2 <"$before"
# A release of an older chart has no such value (`helm upgrade --reuse-values`).
render rel "$chart" "${two[@]}" --set podDisruptionBudget=null | check disruption 2
render rel "$chart" "${two[@]}" "${grows[@]}" | check disruption 4
no_budgets="$(render rel "$chart" "${two[@]}" --set podDisruptionBudget.enabled=false)"
check disruption 0 <<<"$no_budgets"
for more in podDisruptionBudget.enabled=true autoGrow.enabled=true,autoGrow.maxPartitions=4; do
  render rel "$chart" "${two[@]}" --set replicas=1 --set "$more" | check disruption 0
done

echo "== the NetworkPolicy is off by default; on, it admits the cluster and the clients that are named"
clients='[{"podSelector":{"matchLabels":{"app":"shop"}}},{"namespaceSelector":{}},{"ipBlock":{"cidr":"10.0.0.0/8"}}]'
check network_policy <"$before"
render rel "$chart" "${two[@]}" --set networkPolicy=null | check network_policy
render rel "$chart" "${two[@]}" --set networkPolicy.enabled=true | check network_policy 50051
with_policy="$(render rel "$chart" "${two[@]}" --set networkPolicy.enabled=true --set-json "networkPolicy.allowFrom=$clients")"
check network_policy 50051 "" "$clients" <<<"$with_policy"
render rel "$chart" "${two[@]}" "${grows[@]}" --set port=6000 --set networkPolicy.enabled=true |
  check network_policy 6000 rel-controller

echo "== neither the budgets nor the NetworkPolicy change a StatefulSet, so no pod restarts"
check same_sets "$before" <<<"$no_budgets"
check same_sets "$before" <<<"$with_policy"

echo "== the tests of both with more kinds of values, and of the notes"
tests=()
for name in disruption network_policy no_restart scrape_port metrics_policy; do
  python3 -B "$here/${name}_test.py" &
  tests+=($!)
done
for test in "${tests[@]}"; do wait "$test"; done

echo "== the template for the controller is what the chart renders, with every kind of value"
cat >"$before.values" <<'VALUES'
partitions: 2
replicas: 2
fullnameOverride: x-y
clusterDomain: cluster.example
autoGrow: {enabled: true, maxPartitions: 12}
persistence: {enabled: true, size: 10737418240, storageClass: fast, snapshotIntervalSecs: 1000000}
s3: {bucket: b, prefix: "<a>&\"b\"", existingSecret: s, segmentBytes: 8388608000}
metrics: {otlpEndpoint: "http://o:4318/v1/metrics?a=b&c=d", scrapePort: 9464}
server: {logBufferBytes: 1099511627776}
podLabels: {a.b/c: "on", d: "08", e: "1e3"}
podAnnotations: {text: "l1\nl2 # \u2603 {{ x }}: 'q' \\n", empty: "", number: "1.10", date: "2024-01-01"}
extraEnv:
  - {name: A, value: "$(POD_NAME) <&> null"}
  - {name: B, valueFrom: {fieldRef: {fieldPath: spec.nodeName}}}
affinity: {podAntiAffinity: {requiredDuringSchedulingIgnoredDuringExecution: [{topologyKey: zone}]}}
resources: {requests: {cpu: 0.5, memory: 1073741824}, limits: {memory: 1Gi}}
VALUES
render rel "$chart" --namespace ns -f - <"$before.values" | check template
render "$(printf 'a%.0s' $(seq 45))" "$chart" --namespace ns -f - <"$before.values" | check template

echo "== invalid values are refused"
refused() { # name, message, helm args...
  local out
  if out="$(render rel "$chart" "${@:3}" 2>&1)"; then
    echo "$1 was accepted" >&2
    exit 1
  fi
  case "$out" in
    *"$2"*) ;;
    *) echo "$1 failed for another reason: $out" >&2; exit 1 ;;
  esac
}
refused partitions=0 "partitions must be at least 1" --set partitions=0
refused replicas=0 "replicas must be at least 1" --set replicas=0
for guard in 25% 2.5 -1 off; do
  refused "server.memoryGuardPercent=$guard" "server.memoryGuardPercent must be a whole number" \
    --set server.memoryGuardPercent="$guard"
done
refused server.memoryWarnPercent=70% "server.memoryWarnPercent must be a whole number" \
  --set server.memoryWarnPercent=70%
for name in maxCalls maxCursorBytes maxReplyBytes; do
  for number in 1.5 -1 256Mi off; do
    refused "server.$name=$number" "server.$name must be a whole number" --set "server.$name=$number"
  done
done
for port in 65536 1.5 -1 off 50051; do
  refused "metrics.scrapePort=$port" "metrics.scrapePort must" --set metrics.scrapePort="$port"
done
# The server keeps it in 32 bits.
render rel "$chart" --set server.maxCalls=4294967295 | grep -A1 RATIONS_MAX_CALLS | grep 'value: "4294967295"' >/dev/null
for number in 4294967296 99999999999999999999; do
  refused "server.maxCalls=$number" "server.maxCalls must be at most 4294967295" --set server.maxCalls="$number"
done

refused "autoGrow without a maximum" "autoGrow.enabled needs autoGrow.maxPartitions" --set autoGrow.enabled=true
refused "autoGrow with a maximum of 4x" "autoGrow.enabled needs autoGrow.maxPartitions" \
  --set autoGrow.enabled=true --set autoGrow.maxPartitions=4x
for number in 0 04 5041 1.5 -1; do
  refused "autoGrow.maxPartitions=$number" "autoGrow.maxPartitions, a whole number from 1 to 5040, not \"$number\"" \
    --set autoGrow.enabled=true --set autoGrow.maxPartitions="$number"
done
for number in 0 101 70% 7.5 -1; do
  refused "autoGrow.thresholdPercent=$number" "autoGrow.thresholdPercent must be a whole number from 1 to 100" \
    "${grows[@]}" --set autoGrow.thresholdPercent="$number"
done
for number in 0 60s 1.5 -1; do
  refused "autoGrow.forSeconds=$number" "autoGrow.forSeconds must be a whole number from 1" \
    "${grows[@]}" --set autoGrow.forSeconds="$number"
done
refused "a maximum below partitions" "autoGrow.maxPartitions (4) must not be below partitions (5)" \
  "${grows[@]}" --set partitions=5
refused "autoGrow without the guard" "autoGrow.enabled needs the memory guard" \
  "${grows[@]}" --set server.memoryGuardPercent=0
refused "autoGrow without an account" "autoGrow.serviceAccountName must name an account" \
  "${grows[@]}" --set serviceAccount.create=false
refused "autoGrow with the account of the data pods" "must not be the account of the data pods" \
  "${grows[@]}" --set serviceAccount.create=false --set serviceAccount.name=data --set autoGrow.serviceAccountName=data
refused "autoGrow with the default account of the data pods" "must not be the account of the data pods" \
  "${grows[@]}" --set serviceAccount.create=false --set autoGrow.serviceAccountName=default

echo "== autoGrow with --reuse-values on a release of an older chart, which had no values for it"
# Helm then knows only what is set, and none of the other defaults. The guide gives this command.
render rel "$chart" "${grows[@]}" --set autoGrow.thresholdPercent=null --set autoGrow.forSeconds=null \
  --set autoGrow.resources=null | check controller_args
render rel "$chart" "${grows[@]}" --set autoGrow.thresholdPercent= --set autoGrow.forSeconds= | check controller_args

echo "== autoGrow: numbers and names of digits from a file, and a variable that extraEnv repeats"
cat >"$before.numbers" <<'VALUES'
autoGrow: {enabled: true, maxPartitions: 5040, thresholdPercent: 100, forSeconds: 1000000, serviceAccountName: 1000000}
serviceAccount: {name: 2000000}
VALUES
render rel "$chart" -f - <"$before.numbers" |
  check controller_args --max-partitions=5040 --threshold-percent=100 --for-seconds=1000000
render rel "$chart" -f - <"$before.numbers" | check number_accounts
render rel "$chart" "${grows[@]}" --set server.shards=1 --set 'extraEnv[0].name=RATIONS_SHARDS' \
  --set-string 'extraEnv[0].value=2' --set 'extraEnv[1].name=POD_NAME' --set 'extraEnv[1].value=x' | check repeated_env

echo "== another image makes another Job of the uninstall, because nobody can change the pod of one"
job() { render rel "$chart" "${grows[@]}" "$@" | sed -n 's/^  name: \(rel-remove-[0-9a-f]*\)$/\1/p' | grep -v added; }
[ "$(job)" = "$(job)" ] || { echo "the name of the Job is not stable" >&2; exit 1; }
[ "$(job)" != "$(job --set image.tag=v9)" ] || { echo "the Job keeps its name with another image" >&2; exit 1; }

echo "== the pods of every partition that autoGrow may add can be made"
# Kubernetes gives each pod the label <StatefulSet>-<up to 10 characters>, and a label has at most 63.
long="$(printf 'a%.0s' $(seq 49))"
if out="$(render "$long" "$chart" --set autoGrow.enabled=true --set autoGrow.maxPartitions=11 2>/dev/null)" &&
  grep -Eq '[a-z]{49}-p10"' <<<"$out"; then
  echo "partition 10 of a release with a name of 49 characters gets no pods, and the chart takes the maximum" >&2
  exit 1
fi
refused "partition 10 of a name of 49 characters" "-p10, whose name has 53 characters" \
  --set fullnameOverride="$long" --set autoGrow.enabled=true --set autoGrow.maxPartitions=11
render "$long" "$chart" --set autoGrow.enabled=true --set autoGrow.maxPartitions=10 >/dev/null

if [ -z "${KUBE_CONTEXT:-}" ] || [ -z "${IMAGE:-}" ]; then
  echo "== SKIPPED: raising partitions and growing by itself on a real cluster (set KUBE_CONTEXT and IMAGE to run it)"
  echo "OK"
  exit 0
fi

cluster_tools
RECORDS="${RECORDS:-20000}"

# The identity of the pods of the first two partitions, and how often each has restarted.
running() {
  k get pods -l 'rations.io/partition in (0,1)' --sort-by=.metadata.name \
    -o 'jsonpath={range .items[*]}{.metadata.name} {.metadata.uid} {.status.containerStatuses[0].restartCount}{"\n"}{end}'
}

install() { # partitions
  helm upgrade --install split "$chart" --kube-context "$KUBE_CONTEXT" -n "$namespace" --create-namespace \
    --wait --timeout=3m --set partitions="$1" --set replicas=2 \
    --set image.repository="${IMAGE%:*}" --set image.tag="${IMAGE##*:}" \
    --set resources.requests.cpu=10m --set resources.requests.memory=32Mi \
    || fail "helm with partitions=$1"
}

# Raises `partitions` from 2 while the records are read.
grow() { # partitions, then the share of the records of each partition in percent, largest first
  local to=$1 main pods notes p held="" deadline
  shift
  echo "== a real cluster grows from 2 to $to partitions"
  namespace="rations-split-$to-$$"
  install 2 >/dev/null
  forward split-p0-0
  main="$url"
  records load "$main" "$RECORDS" || fail "the records are not stored"
  records check "$main" "$RECORDS" || fail "the records are not there before the split"
  pods="$(running)"
  # The notes say what is about to happen.
  notes="$(install "$to")"
  grep -q "Partitions are added: 2 -> $to" <<<"$notes" || fail "NOTES.txt does not tell of the new partitions"
  deadline=$((SECONDS + 180))
  until [ "$(table slots | tr ',' '\n' | sort -u | wc -l | tr -d ' ')" = "$to" ]; do
    [ "$SECONDS" -lt "$deadline" ] || fail "the new partitions get no slots"
    records check "$main" "$RECORDS" || fail "a record is missing during the split"
  done
  records check "$main" "$RECORDS" || fail "a record is missing after the split"
  [ "$(running)" = "$pods" ] || fail "a pod was replaced or restarted: before: $pods, now: $(running)"
  for p in $(seq 0 $((to - 1))); do
    forward "split-p$p-0"
    held="$held $(records held "$url")" || fail "partition $p does not say what it holds"
  done
  python3 -I - "$RECORDS" "$held" "$*" <<'PY' || fail "the partitions are not of the expected size"
import sys
records, held, shares = int(sys.argv[1]), sys.argv[2].split(), sys.argv[3].split()
held = sorted(map(int, held), reverse=True)
want = [records * int(share) / 100 for share in shares]
print("records per partition:", held, "expected:", want)
near = all(abs(h - w) <= w / 5 for h, w in zip(held, want))
sys.exit(0 if sum(held) == records and len(held) == len(want) and near else 1)
PY
}

grow 3 50 25 25
echo "== lowering partitions again is answered with a warning, and the missing partition is named"
notes="$(install 2)"
grep -q "WARNING: this release has 2 partition(s), but the cluster was grown to 3" <<<"$notes" \
  || fail "NOTES.txt does not warn"
k wait --for=delete pod/split-p2-0 --timeout=60s >/dev/null || fail "partition 2 is still there"
forward split-p0-0
if out="$(records check "$url" "$RECORDS" 2>&1)"; then fail "the records of a missing partition are not missed"; fi
grep -q "partition 2" <<<"$out" || fail "partition 2 is not named: $out"
drop
grow 4 25 25 25 25
drop

echo "== helm template | kubectl apply, and again with another version of the image"
namespace="rations-apply-$$"
kubectl --context "$KUBE_CONTEXT" create namespace "$namespace" >/dev/null
for policy in IfNotPresent Never; do
  # The policy stands for the tag: both change the pod of the Job of the uninstall.
  helm template split "$chart" -n "$namespace" --set replicas=1 --set image.repository="${IMAGE%:*}" \
    --set image.tag="${IMAGE##*:}" --set image.pullPolicy="$policy" --set resources.requests.cpu=10m \
    --set autoGrow.enabled=true --set autoGrow.maxPartitions=2 | k apply -f - >/dev/null ||
    fail "kubectl apply with pullPolicy $policy"
done
drop

echo "== Prometheus scrapes the pods and the alerts run on it"
namespace="rations-scrape-$$"
prometheus_check() { python3 -B "$here/prometheus_check.py" "$@"; }
# A guard at 64 MiB, and a warning from 20% of it on.
helm upgrade --install split "$chart" --kube-context "$KUBE_CONTEXT" -n "$namespace" --create-namespace \
  --wait --timeout=3m --set partitions=2 --set replicas=2 --set metrics.scrapePort=9464 \
  --set server.memoryWarnPercent=20 --set resources.limits.memory=256Mi \
  --set image.repository="${IMAGE%:*}" --set image.tag="${IMAGE##*:}" \
  --set resources.requests.cpu=10m --set resources.requests.memory=32Mi >/dev/null || fail "helm with a scrape port"
prometheus_check config "$namespace" >"$tmp.prometheus.yml" || fail "the guide has no scrape config for the pods"
k create configmap prometheus --from-file=prometheus.yml="$tmp.prometheus.yml" \
  --from-file="$here/../alerts/rations.yaml" >/dev/null
k apply -f - >/dev/null <<YAML
apiVersion: v1
kind: ServiceAccount
metadata: {name: prometheus}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: prometheus}
rules: [{apiGroups: [""], resources: [pods], verbs: [get, list, watch]}]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata: {name: prometheus}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: prometheus}
subjects: [{kind: ServiceAccount, name: prometheus, namespace: $namespace}]
---
apiVersion: v1
kind: Pod
metadata: {name: prometheus}
spec:
  serviceAccountName: prometheus
  containers:
    - name: prometheus
      image: prom/prometheus:${PROMETHEUS_IMAGE_TAG:-v3.5.0}
      args: [--config.file=/etc/prometheus/prometheus.yml]
      readinessProbe: {httpGet: {path: /-/ready, port: 9090}}
      volumeMounts: [{name: config, mountPath: /etc/prometheus}]
  volumes: [{name: config, configMap: {name: prometheus}}]
YAML
k wait --for=condition=Ready pod/prometheus --timeout=180s >/dev/null || fail "Prometheus is not ready"
forward prometheus 9090
prometheus="$url"
forward split-p0-0
job="$namespace/split"
prometheus_check up "$prometheus" 90 "$job" split-p0-0 split-p0-1 split-p1-0 split-p1-1 || fail "up is not 1 for every pod"
prometheus_check rules "$prometheus" 60 "$here/../alerts/rations.yaml" || fail "a rule is not evaluated"
prometheus_check nearly_full "$prometheus" 60 0 || fail "partition 0 is nearly full at first"
stored=0
until prometheus_check nearly_full "$prometheus" 5 1 2>/dev/null; do
  [ "$stored" -lt 200000 ] || fail "partition 0 is not nearly full with $stored records"
  stored=$((stored + 20000))
  records load "$url" "$stored" || fail "the records are not stored"
done
prometheus_check fires "$prometheus" 150 "$job" || fail "RationsPartitionNearlyFull does not fire for partition 0"
prometheus_check rules "$prometheus" 10 "$here/../alerts/rations.yaml" || fail "a rule has an error"
drop

# One partition, nearly full from about 10 MiB of data on, that may become two.
auto_values=(--set replicas=2 --set image.repository="${IMAGE%:*}" --set image.tag="${IMAGE##*:}"
  --set resources.requests.cpu=10m --set resources.requests.memory=32Mi --set resources.limits.memory=256Mi
  --set autoGrow.enabled=true --set autoGrow.maxPartitions=2 --set autoGrow.thresholdPercent=20
  --set autoGrow.forSeconds=5)
auto() { # partitions, more helm args...
  local to=$1
  shift
  helm upgrade --install split "$chart" --kube-context "$KUBE_CONTEXT" -n "$namespace" --create-namespace \
    --wait --timeout=3m --set partitions="$to" "${auto_values[@]}" "$@" || fail "helm with autoGrow and partitions=$to $*"
}

# Installs one partition and loads it until the cluster has two.
grow_alone() { # namespace, more helm args...
  local first deadline
  namespace="$1-$$"
  shift
  auto 1 "$@" >/dev/null
  forward split-p0-0
  first="$(objects pods)"
  records load "$url" "$RECORDS" || fail "the records are not stored"
  deadline=$((SECONDS + 180))
  until [ "$(table slots | tr ',' '\n' | sort -u | wc -l | tr -d ' ')" = 2 ]; do
    [ "$SECONDS" -lt "$deadline" ] || fail "no partition is added, or it gets no slots"
    records check "$url" "$RECORDS" || fail "a record is missing while the cluster grows"
  done
  records check "$url" "$RECORDS" || fail "a record is missing after the cluster has grown"
  k rollout status statefulset/split-p1 --timeout=60s >/dev/null || fail "partition 1 is not ready"
  [ -z "$(comm -23 <(sort <<<"$first") <(objects pods | sort))" ] || fail "a pod was replaced or restarted: $first"
}

uninstalled() { # volumes that must stay
  local left i
  helm uninstall split --kube-context "$KUBE_CONTEXT" -n "$namespace" >/dev/null || fail "helm uninstall"
  for i in 1 2; do
    left="$(k get statefulsets,services,deployments,jobs,roles,rolebindings,serviceaccounts,configmaps -o name |
      grep split | grep -vx configmap/split-slots || true)"
    [ -z "$left" ] || fail "the uninstall leaves $left"
    [ "$(k get persistentvolumeclaims -o name | wc -l | tr -d ' ')" = "$1" ] || fail "not $1 volumes are left"
    [ "$i" = 2 ] || sleep 60
  done
  [ -z "$(k get pods -o name)" ] || fail "the uninstall leaves pods"
}

# Waits until all partitions have what an upgrade has set, and checks the records.
reached() { # partitions, memory limit, replicas
  local p
  for p in $(seq 0 $(($1 - 1))); do
    k wait "statefulset/split-p$p" --timeout=60s \
      --for=jsonpath='{.spec.template.spec.containers[0].resources.limits.memory}'="$2" >/dev/null ||
      fail "partition $p has not the memory limit $2"
    k wait "statefulset/split-p$p" --timeout=60s --for=jsonpath='{.spec.replicas}'="$3" >/dev/null ||
      fail "partition $p has not $3 replicas"
    k rollout status "statefulset/split-p$p" --timeout=180s >/dev/null || fail "partition $p is not ready"
  done
  drop_forwards
  forward split-p0-0
  records check "$url" "$RECORDS" || fail "a record is missing with the limit $2 and $3 replicas"
}

# The names of the pods, as the slot table has them, and as they are.
listed_pods() { table pods | tr ',;' '\n\n' | sed 's/\..*//' | sort; }
live_pods() { k get pods -l app.kubernetes.io/name=rations -o name | sed 's|^pod/||' | sort; }

echo "== a cluster grows by itself, and an upgrade with another memory limit reaches all partitions"
grow_alone rations-auto
auto 1 --set resources.limits.memory=288Mi >/dev/null
reached 2 288Mi 2

echo "== so do helm template --no-hooks | kubectl apply, and helm rollback"
helm template split "$chart" -n "$namespace" --no-hooks --set partitions=1 "${auto_values[@]}" \
  --set resources.limits.memory=320Mi | k apply -f - >/dev/null || fail "kubectl apply without hooks"
reached 2 320Mi 2
helm rollback split 1 --kube-context "$KUBE_CONTEXT" -n "$namespace" --wait --timeout=3m >/dev/null || fail "helm rollback"
reached 2 256Mi 2

echo "== replicas go to 3 and back to 2, and the next partition finds only the pods that there are"
there="$(objects pods -l app.kubernetes.io/name=rations)"
auto 1 --set replicas=3 >/dev/null
reached 2 256Mi 3
auto 1 >/dev/null
reached 2 256Mi 2
k wait --for=delete pod/split-p0-2 pod/split-p1-2 --timeout=60s >/dev/null || fail "the third pods are still there"
[ "$(objects pods -l app.kubernetes.io/name=rations)" = "$there" ] || fail "replicas restarts pods: before: $there"
# Both partitions are above this.
more=(--set autoGrow.maxPartitions=3 --set autoGrow.thresholdPercent=5)
auto 1 "${more[@]}" >/dev/null
deadline=$((SECONDS + 180))
until [ "$(table slots | tr ',' '\n' | sort -u | wc -l | tr -d ' ')" = 3 ] &&
  [ -z "$(k get configmap split-slots -o 'jsonpath={.data.split}')" ]; do
  [ "$SECONDS" -lt "$deadline" ] || fail "partition 2 is not added, or its split does not end"
  records check "$url" "$RECORDS" || fail "a record is missing while partition 2 is filled"
done
reached 3 256Mi 2
[ "$(listed_pods)" = "$(live_pods)" ] || fail "the slot table lists $(listed_pods), but there are $(live_pods)"

echo "== Helm takes the partitions over: only their pods restart, each once"
seen="$before.seen"
kubectl --context "$KUBE_CONTEXT" -n "$namespace" get pods -w -l app.kubernetes.io/name=rations --no-headers \
  -o custom-columns=NAME:.metadata.name,UID:.metadata.uid >"$seen" 2>&1 &
forwards="$forwards $!"
for i in $(seq 100); do
  [ "$(wc -l <"$seen")" -lt 6 ] || break
  sleep 0.1
done
notes="$(auto 3 "${more[@]}")"
grep -q "Helm looks after partition 1, 2 from now on" <<<"$notes" || fail "NOTES.txt does not name them: $notes"
reached 3 256Mi 2
for p in 0 1 2; do
  [ "$(k get statefulset "split-p$p" -o 'jsonpath={.spec.template.spec.containers[0].env[?(@.name=="RATIONS_PARTITIONS")].valueFrom.configMapKeyRef.name}')" = split-layout ] ||
    fail "partition $p does not read the layout of the chart"
done
there="$(objects statefulsets,pods -l app.kubernetes.io/name=rations)"
if grep -v ' 0$' <<<"$there" | grep -q '^Pod '; then fail "a container was restarted: $there"; fi
starts="$(sort -u "$seen" | cut -d' ' -f1 | uniq -c | awk '{print $2 "=" $1}' | paste -sd ' ' -)"
[ "$starts" = "split-p0-0=1 split-p0-1=1 split-p1-0=2 split-p1-1=2 split-p2-0=2 split-p2-1=2" ] ||
  fail "pods per name during the upgrade: $starts"
# The controller looks every second.
sleep 10
[ "$(objects statefulsets,pods -l app.kubernetes.io/name=rations)" = "$there" ] || fail "it goes on: before: $there"
drop

echo "== without the layout nothing is deleted, and the uninstall removes the added partition, not its volumes"
grow_alone rations-uninstall --set persistence.enabled=true --set persistence.size=100Mi
kinds=statefulsets,services,pods
there="$(objects "$kinds")"
grep -q 'StatefulSet split-p1 ' <<<"$there" || fail "partition 1 is not listed: $there"
k delete configmap split-layout >/dev/null
sleep 60
[ "$(objects "$kinds")" = "$there" ] || fail "without the layout: before: $there, now: $(objects "$kinds")"
auto 1 --set persistence.enabled=true --set persistence.size=100Mi >/dev/null
k get configmap split-layout >/dev/null || fail "helm upgrade does not bring the layout back"
[ "$(objects "$kinds")" = "$there" ] || fail "after the upgrade: before: $there, now: $(objects "$kinds")"

echo "== a change that Kubernetes refuses is in the log of the controller, once"
# In a shell of its own, which `fail` ends.
if (auto 1 --set persistence.enabled=true --set persistence.size=200Mi) >/dev/null 2>&1; then
  fail "Kubernetes takes another size of the volumes: this needs another test"
fi
sleep 30
said="$(k logs deployment/split-controller | grep "cannot change the StatefulSet split-p1" || true)"
[ "$(grep -c . <<<"$said")" = 1 ] || fail "not one line for the refused change: $said"
[ "$(objects "$kinds")" = "$there" ] || fail "after the refused change: before: $there"
uninstalled 4
drop

echo "== the uninstall removes the added partition also after autoGrow was turned off"
grow_alone rations-off
there="$(objects statefulsets)"
notes="$(auto 1 --set autoGrow.enabled=false)"
grep -q "raise .partitions. to 2" <<<"$notes" || fail "NOTES.txt does not tell of the added partition: $notes"
if k get deployment split-controller >/dev/null 2>&1; then fail "the controller is still there"; fi
[ "$(objects statefulsets)" = "$there" ] || fail "turning autoGrow off changes the StatefulSets"
uninstalled 0
drop

echo "== a release called split-p1 keeps its Service, and partition 1 is made once that is gone"
namespace="rations-names-$$"
beside() { # release, more helm args...
  helm upgrade --install "$1" "$chart" --kube-context "$KUBE_CONTEXT" -n "$namespace" --create-namespace \
    --wait --timeout=3m --set replicas=1 --set image.repository="${IMAGE%:*}" --set image.tag="${IMAGE##*:}" \
    --set resources.requests.cpu=10m --set resources.requests.memory=32Mi "${@:2}" >/dev/null || fail "helm for $1"
}
# The controller is to have two partitions, and the template has a variable that extraEnv repeats.
two() {
  beside split --set autoGrow.enabled=true --set autoGrow.maxPartitions=2 --set server.shards=1 \
    --set 'extraEnv[0].name=RATIONS_SHARDS' --set-string 'extraEnv[0].value=2'
  k create configmap split-layout-added --from-literal=partitions=2 --from-literal=pods= >/dev/null
}
beside split-p1
there="$(objects statefulsets,services,pods -l app.kubernetes.io/instance=split-p1)"
two
for i in $(seq 60); do
  said="$(k logs deployment/split-controller)"
  if grep -q "the Service split-p1 is there, but not of release split" <<<"$said"; then break; fi
  [ "$i" -lt 60 ] || fail "the controller does not name the Service: $said"
  sleep 1
done
if k get statefulset split-p1 >/dev/null 2>&1; then fail "partition 1 is made without its Service"; fi
helm uninstall split --kube-context "$KUBE_CONTEXT" -n "$namespace" >/dev/null || fail "helm uninstall split"
if k get configmap split-layout-added >/dev/null 2>&1; then fail "the uninstall did not end"; fi
[ "$(objects statefulsets,services,pods -l app.kubernetes.io/instance=split-p1)" = "$there" ] ||
  fail "the uninstall of split changes split-p1: before: $there"
helm uninstall split-p1 --kube-context "$KUBE_CONTEXT" -n "$namespace" --wait >/dev/null || fail "helm uninstall split-p1"
# As the guide says, to start cold under the same name.
k delete configmap split-slots split-p1-slots >/dev/null
k delete lease --all >/dev/null
two
k wait --for=create statefulset/split-p1 --timeout=60s >/dev/null || fail "partition 1 is not made"
k rollout status statefulset/split-p1 --timeout=60s >/dev/null || fail "partition 1 is not ready"
uninstalled 0
drop

echo "== the notes warn when partitions of the chart are removed, not for those of the controller"
namespace="rations-notes-$$"
kubectl --context "$KUBE_CONTEXT" create namespace "$namespace" >/dev/null
live() { # name, partitions
  local pods
  pods="$(seq "$2" | paste -sd ';' -)"
  k create configmap "$1" --from-literal=partitions="$2" --from-literal=pods="$pods" >/dev/null
  k label configmap "$1" app.kubernetes.io/managed-by=Helm >/dev/null
  k annotate configmap "$1" meta.helm.sh/release-name=split meta.helm.sh/release-namespace="$namespace" >/dev/null
}
notes() { # partitions, more helm args...
  helm upgrade --install split "$chart" --kube-context "$KUBE_CONTEXT" -n "$namespace" --dry-run=server \
    --set partitions="$1" "${@:2}" | sed -n '/^NOTES:/,$p'
}
live split-slots 5
live split-layout-added 5
live split-layout 4
for args in "--set autoGrow.enabled=true --set autoGrow.maxPartitions=9" ""; do
  # shellcheck disable=SC2086  # several arguments
  grep -q "WARNING: .*2.*WITH THE KEYS" <<<"$(notes 2 $args | tr '\n' ' ')" || fail "4 to 2 without a warning: $args"
done
k delete configmap split-layout >/dev/null
live split-layout 2
out="$(notes 2 --set autoGrow.enabled=true --set autoGrow.maxPartitions=9)"
grep -q NOTES <<<"$out" || fail "no notes"
if grep -q WARNING <<<"$out"; then fail "a warning for 2 to 2: $out"; fi
grep -q "WARNING: .*raise .partitions. to 5" <<<"$(notes 2 | tr '\n' ' ')" || fail "2 to 2 without autoGrow and a warning"
grep -q "The pods of partition 2, 3, 4 are removed" <<<"$(notes 2)" || fail "removed partitions run on: $(notes 2)"
for p in 3 4; do
  k create -f - >/dev/null <<SET
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: split-p$p
  labels: {app.kubernetes.io/managed-by: Helm}
  annotations: {meta.helm.sh/release-name: split, meta.helm.sh/release-namespace: $namespace}
spec:
  replicas: 0
  serviceName: x
  selector: {matchLabels: {a: b}}
  template: {metadata: {labels: {a: b}}, spec: {containers: [{name: a, image: a}]}}
SET
done
out="$(notes 2)"
grep -q "The pods of partition 2 are removed" <<<"$out" || fail "partition 2 is not said to be gone: $out"
grep -q "added partition 3, 4. Their pods run on" <<<"$out" || fail "partitions 3 and 4 are not said to run on: $out"
for args in "--set autoGrow.enabled=true --set autoGrow.maxPartitions=9" ""; do
  # shellcheck disable=SC2086  # several arguments
  out="$(notes 5 $args)"
  grep -q "Helm looks after partition 3, 4 from now on" <<<"$out" || fail "the handover is not named: $args: $out"
  grep -q "replicas: 1.*KEYS ARE THEN GONE" <<<"$out" || fail "the handover without its warning: $args: $out"
done
if grep -q "Helm looks after" <<<"$(notes 2)"; then fail "a handover without a new number"; fi
# The pods of partition 4 have not started yet.
k delete configmap split-slots >/dev/null
live split-slots 4
grep -q "raise .partitions. to 5" <<<"$(notes 2)" || fail "partition 4 is forgotten: $(notes 2)"
drop

echo "== a second change while the pods of the first restart keeps the keys of an added partition"
grow_alone rations-twice
# Only the template, so that the pods of Helm stay out of it. `helm upgrade --wait` does the same when it is
# called again: it returns while the pods of partition 1 still restart.
limit() { # memory limit, more helm args...
  helm template split "$chart" -n "$namespace" --set partitions=1 "${auto_values[@]}" \
    --set resources.limits.memory="$1" "${@:2}" --show-only templates/partition-template.yaml |
    k apply -f - >/dev/null 2>&1 || fail "the template with the limit $1"
}
pod_0() { k get pod split-p1-0 --ignore-not-found -o 'jsonpath={.metadata.uid} {.metadata.deletionTimestamp}'; }
# It takes about a second for pod 0 to be back with the keys, so not every round would find it without them.
for i in $(seq 10); do
  first="$(pod_0)"
  limit "$((280 + 8 * i))Mi"
  deadline=$((SECONDS + 60))
  until [ "$(pod_0)" != "$first" ]; do
    [ "$SECONDS" -lt "$deadline" ] || fail "pod 0 of partition 1 is not replaced"
  done
  limit "$((284 + 8 * i))Mi"
  k wait statefulset/split-p1 --timeout=120s >/dev/null \
    --for=jsonpath='{.spec.template.spec.containers[0].resources.limits.memory}'="$((284 + 8 * i))Mi" ||
    fail "partition 1 does not get the second change"
  k rollout status statefulset/split-p1 --timeout=120s >/dev/null || fail "partition 1 has no pod with its keys"
  drop_forwards
  forward split-p0-0
  records check "$url" "$RECORDS" || fail "a record is missing after two changes"
done

echo "== a template whose pods cannot start is corrected by the next one"
limit 368Mi --set image.tag=there-is-none --set image.pullPolicy=Never
k wait pod/split-p1-1 --timeout=60s >/dev/null \
  --for=jsonpath='{.status.containerStatuses[0].state.waiting.reason}'=ErrImageNeverPull ||
  fail "pod 1 of partition 1 starts without an image"
limit 372Mi
k wait statefulset/split-p1 --timeout=60s >/dev/null \
  --for=jsonpath='{.spec.template.spec.containers[0].resources.limits.memory}'=372Mi ||
  fail "partition 1 does not get the correction"
k rollout status statefulset/split-p1 --timeout=120s >/dev/null || fail "partition 1 is not ready again"
drop_forwards
forward split-p0-0
records check "$url" "$RECORDS" || fail "a record is missing after the correction"
drop

echo "== with autoGrow off, a pod of an added partition that restarts does not take new replicas out of the slot table"
grow_alone rations-off
auto 1 --set autoGrow.enabled=false --set replicas=3 >/dev/null
k delete pod split-p1-1 >/dev/null
k wait --for=create pod/split-p1-1 --timeout=60s >/dev/null || fail "pod 1 of partition 1 does not come back"
k rollout status statefulset/split-p1 --timeout=60s >/dev/null || fail "partition 1 is not ready"
[ "$(listed_pods)" = "$(live_pods)" ] || fail "the slot table lists $(listed_pods), but there are $(live_pods)"
drop

echo "== a setting that is removed before the handover is gone, and partition 1 is then like partition 0"
grow_alone rations-removes --set 'extraEnv[0].name=GONE' --set-string 'extraEnv[0].value=1' \
  --set-string podAnnotations.gone=1 --set nodeSelector."kubernetes\.io/os"=linux
auto 1 >/dev/null
names() { k get statefulset "split-p$1" -o 'jsonpath={.spec.template.spec.containers[0].env[*].name}'; }
for i in $(seq 60); do
  [[ " $(names 1) " == *" GONE "* ]] || break
  [ "$i" -lt 60 ] || fail "partition 1 keeps the variable: $(names 1)"
  sleep 1
done
reached 2 256Mi 2
auto 2 >/dev/null
reached 2 256Mi 2
# What the values say of a partition, with its number replaced.
spec() { # partition
  k get statefulset "split-p$1" -o json | python3 -I -c 'import json, sys
text = sys.stdin.read().replace("split-p" + sys.argv[1], "split-p#")
spec = json.loads(text)["spec"]
for labels in (spec["selector"]["matchLabels"], spec["template"]["metadata"]["labels"]):
    assert labels.pop("rations.io/partition") == sys.argv[1]
env = {e["name"]: e for e in spec["template"]["spec"]["containers"][0]["env"]}
assert env.pop("RATIONS_PARTITION")["value"] == sys.argv[1]
spec["template"]["spec"]["containers"][0]["env"] = env
print(json.dumps(spec, sort_keys=True, indent=1))' "$1"
}
diff <(spec 0) <(spec 1) || fail "partition 1 is not like partition 0"
if spec 1 | grep -qi 'gone\|nodeSelector'; then fail "partition 1 keeps a setting: $(spec 1)"; fi
drop
echo "OK"
