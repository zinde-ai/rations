#!/usr/bin/env bash
# Tests the alerts of rations.yaml: first with made-up metrics (test.yaml), then with a real server
# that is filled until it refuses writes and sends its metrics to a real Prometheus.
#
# Needs: bash, python3, curl, cargo, and either `promtool` and `prometheus` on the PATH or `docker`
# (then the prom/prometheus image runs both). It takes about 3 minutes. Usage: deploy/alerts/test.sh
set -euo pipefail

here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
image="prom/prometheus:${PROMETHEUS_IMAGE_TAG:-v3.5.0}"

if command -v promtool >/dev/null 2>&1 && command -v prometheus >/dev/null 2>&1; then
  docker=0
  promtool() { (cd "$here" && command promtool "$@"); }
elif command -v docker >/dev/null 2>&1; then
  docker=1
  promtool() { docker run --rm -v "$here:/work:ro" -w /work --entrypoint promtool "$image" "$@"; }
else
  echo "need promtool and prometheus, or docker" >&2
  exit 2
fi

echo "== the rules are valid, and fire when they should"
promtool check rules rations.yaml
promtool test rules test.yaml

echo "== a real server that fills up: build it"
# The path of a program that `cargo build` makes with these arguments.
built() { # name, cargo arguments...
  (cd "$here/../.." && cargo build --locked -q "${@:2}" --message-format=json) |
    python3 -I -c 'import json, sys
for line in sys.stdin:
    message = json.loads(line)
    if message.get("target", {}).get("name") == sys.argv[1] and message.get("executable"):
        print(message["executable"])' "$1"
}
server="$(built rations-server -p rations-server --bin rations-server)"
records="$(built records -p rations-client --example records)"

work="$(mktemp -d -t rations-alerts.XXXXXX)"
container=""
pids=""
cleanup() {
  local status=$? pid
  for pid in $pids; do
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
  [ -z "$container" ] || docker rm -fv "$container" >/dev/null 2>&1 || true
  rm -rf "$work"
  return "$status"
}
trap cleanup EXIT
trap 'exit 1' INT TERM
fail() {
  echo "FAIL: $*" >&2
  tail -n 20 "$work"/*.log >&2 || true
  [ -z "$container" ] || docker logs --tail 20 "$container" >&2 || true
  exit 1
}

cp "$here/rations.yaml" "$work/rations.yaml"
cat >"$work/prometheus.yml" <<'YML'
global:
  evaluation_interval: 1s
rule_files:
  - rations.yaml
YML
# The user of the image must be able to read them.
chmod 755 "$work"
chmod 644 "$work/rations.yaml" "$work/prometheus.yml"

# The first match of the pattern in the file, once it is there.
find_in() { # file, sed pattern with one group
  local i found
  for i in $(seq 150); do
    found="$(sed -n "s/$2/\\1/p" "$1" | head -n 1)"
    if [ -n "$found" ]; then
      echo "$found"
      return
    fi
    sleep 0.2
  done
  return 1
}

if [ "$docker" = 1 ]; then
  container="$(docker run -d -p 127.0.0.1::9090 -v "$work:/etc/prometheus:ro" "$image" \
    --config.file=/etc/prometheus/prometheus.yml --web.enable-otlp-receiver)"
  prometheus="http://$(docker port "$container" 9090/tcp | head -n 1)"
else
  prometheus --config.file="$work/prometheus.yml" --storage.tsdb.path="$work/data" \
    --web.listen-address=127.0.0.1:0 --web.enable-otlp-receiver 2>"$work/prometheus.log" &
  pids="$pids $!"
  prometheus="http://$(find_in "$work/prometheus.log" '.*msg="Listening on".* address=\([0-9.:]*\).*')" ||
    fail "Prometheus does not start"
fi
ask() { curl -sSf --noproxy '*' --max-time 10 "$@"; }
for i in $(seq 150); do
  if ask "$prometheus/-/ready" >/dev/null 2>&1; then break; fi
  [ "$i" -lt 150 ] || fail "Prometheus is not ready"
  sleep 0.2
done

# It refuses writes at 32 MiB of data, and warns at 70% of that.
NO_PROXY='*' "$server" --listen 127.0.0.1:0 --memory-limit-bytes 135266304 --log-buffer-bytes 1048576 \
  --metrics-interval-secs 1 --metrics-otlp-endpoint "$prometheus/api/v1/otlp/v1/metrics" \
  2>"$work/server.log" &
pids="$pids $!"
url="http://$(find_in "$work/server.log" '.*listening on \([0-9.:]*\)$')" || fail "the server does not start"

# How full partition 0 is, in percent of what the guard allows; nothing before the first metrics.
percent() {
  ask --get "$prometheus/api/v1/query" --data-urlencode \
    'query=100 * rations_partition_data_usage_bytes{rations_partition="0"} / rations_partition_data_limit_bytes' |
    python3 -I -c 'import json, sys
for series in json.load(sys.stdin)["data"]["result"]:
    print(int(float(series["value"][1])))'
}
# Whether an alert fires for partition 0.
fires() { # alert
  ask "$prometheus/api/v1/alerts" | python3 -I -c 'import json, sys
found = [a for a in json.load(sys.stdin)["data"]["alerts"]
         if a["labels"]["alertname"] == sys.argv[1] and a["state"] == "firing"
         and a["labels"]["rations_partition"] == "0"]
for alert in found:
    print("fires:", alert["labels"], alert["annotations"]["description"])
sys.exit(0 if found else 1)' "$1"
}
wait_for() { # alert
  local deadline=$((SECONDS + 180))
  until fires "$1"; do
    [ "$SECONDS" -lt "$deadline" ] || fail "$1 does not fire"
    sleep 1
  done
}

echo "== it is filled to between the level of the warning and the guard"
stored=0
full=""
while [ "${full:-0}" -lt 78 ]; do
  stored=$((stored + 2000))
  "$records" load "$url" "$stored" || fail "a write was refused at ${full:-?}%"
  # Until the metrics of now are there.
  sleep 2
  full="$(percent)"
done
echo "$stored records: $full%"
[ "$full" -lt 100 ] || fail "it was filled too far"
wait_for RationsPartitionNearlyFull
if fires RationsWritesRefused; then fail "no write was refused yet"; fi
grep 'partition 0 is nearly full' "$work/server.log" || fail "the log does not say so"

echo "== it is filled until a write is refused"
while out="$("$records" load "$url" "$stored" 2>&1)"; do
  stored=$((stored + 2000))
  [ "$stored" -lt 1000000 ] || fail "no write is refused"
done
grep -o 'partition 0 is nearly full and takes no new data' <<<"$out" || fail "refused for another reason: $out"
wait_for RationsWritesRefused
echo "OK"
