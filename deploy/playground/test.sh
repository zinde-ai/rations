#!/usr/bin/env bash
# End-to-end check of the playground platform (T054): runs up.sh, then talks to the playground
# API like the UI does: every partition has one master; seed 1 000 records; a query returns
# the expected total; delete a partition's master, wait for a new master and check the data is
# still there; finally down.sh. Exit status 0 when every check passed, 1 with "PLAYGROUND TEST
# FAIL: <what>" on stderr at the first failed check (the platform is then left running so you
# can look at it; run down.sh).
#
#   deploy/playground/test.sh
#
# Options are the environment variables of up.sh (docs/PLAYGROUND.md), plus TEST_RECORDS
# (records to seed, default 1000) and KEEP_PLATFORM (1: do not run down.sh at the end).
set -Eeuo pipefail
# shellcheck source=deploy/playground/lib.sh
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/lib.sh"

TEST_RECORDS="${TEST_RECORDS:-1000}"
KEEP_PLATFORM="${KEEP_PLATFORM:-0}"

need python3
need curl

fail() {
  echo "PLAYGROUND TEST FAIL: $*" >&2
  kc get pods -o wide >&2 || true
  exit 1
}
trap 'fail "command failed (line $LINENO): $BASH_COMMAND"' ERR

jq_py() { python3 -I -c 'import json,sys; d=json.load(sys.stdin); print(eval(sys.argv[1]))' "$1"; }
api() { # method path [json]: prints the body; a 4xx or 5xx fails with the API's message
  local out
  if [ $# -ge 3 ]; then
    out="$(curl -sS --fail-with-body --max-time 120 -X "$1" -H 'x-playground: 1' -H 'content-type: application/json' -d "$3" "$url$2")" || fail "API $1 $2 failed: $out"
  else
    out="$(curl -sS --fail-with-body --max-time 120 -X "$1" -H 'x-playground: 1' "$url$2")" || fail "API $1 $2 failed: $out"
  fi
  printf '%s\n' "$out"
}
retry() { # seconds description command...
  local limit=$1 what=$2 deadline
  shift 2
  deadline=$(($(date +%s) + limit))
  until "$@" >/dev/null 2>&1; do
    [ "$(date +%s)" -lt "$deadline" ] || fail "timed out after ${limit}s: $what"
    sleep 1
  done
}
expect_eq() { # description actual expected
  [ "$2" = "$3" ] || fail "$1: got '$2', expected '$3'"
  note "ok: $1 = $3"
}

# ---------------------------------------------------------------- up and manifests

"$here/up.sh"

log "the playground objects pass a server-side dry run"
playground_manifest | kc apply --dry-run=server -f - >/dev/null
minio_manifest | kc apply --dry-run=server -f - >/dev/null
note "ok: playground.yaml and minio.yaml"

url="$(playground_url)"
[ -n "$url" ] || fail "no playground URL"
note "playground at $url"

# ---------------------------------------------------------------- cluster view

log "cluster view"
every_partition_has_a_master() {
  api GET /api/cluster | jq_py "len(d['partitions']) == $PARTITIONS and all(sum(1 for p in x['pods'] if p['role'] == 'master') == 1 and x['master'] for x in d['partitions'])" | grep -qx True
}
retry 180 "every partition shows exactly one master" every_partition_has_a_master
cluster="$(api GET /api/cluster)"
expect_eq "partitions" "$(jq_py "len(d['partitions'])" <<<"$cluster")" "$PARTITIONS"
expect_eq "pods per partition" "$(jq_py "sorted({len(p['pods']) for p in d['partitions']})" <<<"$cluster")" "[$REPLICAS]"
expect_eq "shards per collection" "$(jq_py "d['shards_per_collection']" <<<"$cluster")" "$SHARDS"
expect_eq "MinIO replicas" "$(jq_py "d['minio']['desired_replicas']" <<<"$cluster")" 1

# ---------------------------------------------------------------- seed and query

log "seed $TEST_RECORDS records"
job="$(api POST /api/data/seed "{\"count\":$TEST_RECORDS,\"seed\":1,\"acks\":\"all\"}")"
expect_eq "seed state" "$(jq_py "d['state']" <<<"$job")" "done"
expect_eq "records written" "$(jq_py "d['done']" <<<"$job")" "$TEST_RECORDS"
expect_eq "records rejected" "$(jq_py "d['rejected']" <<<"$job")" 0

count_query='{"limit":0,"projection":"count_only"'
total() { # read-preference
  api POST /api/data/query "$count_query,\"read_preference\":\"$1\"}" | jq_py "d['total']"
}
expect_eq "total on master reads" "$(total master)" "$TEST_RECORDS"
expect_eq "total on replica reads" "$(total replica_ok)" "$TEST_RECORDS"
expect_eq "books + other categories add up" "$(api POST /api/data/query '{"group_by":["category"],"reducers":[{"kind":"count"}]}' | jq_py "sum(g['reduced'][0]['count'] for g in d['groups'])")" "$TEST_RECORDS"

# ---------------------------------------------------------------- kill a master

log "delete the master of partition 0"
old_master="$(jq_py "d['partitions'][0]['master']" <<<"$cluster")"
old_generation="$(jq_py "d['partitions'][0]['generation']" <<<"$cluster")"
note "master $old_master, generation $old_generation"
outcome="$(api POST /api/actions/delete-master '{"partition":0}')"
expect_eq "deleted pod" "$(jq_py "d['deleted']" <<<"$outcome")" "['$old_master']"
new_master_elected() {
  api GET /api/cluster | jq_py "(lambda p: p['master'] not in (None, '$old_master') and p['generation'] > $old_generation)(d['partitions'][0])" | grep -qx True
}
retry 180 "partition 0 shows a new master and a higher generation" new_master_elected
cluster="$(api GET /api/cluster)"
note "new master $(jq_py "d['partitions'][0]['master']" <<<"$cluster"), generation $(jq_py "d['partitions'][0]['generation']" <<<"$cluster") ($(jq_py "d['partitions'][0]['last_change_reason']" <<<"$cluster"))"
expect_eq "every partition has exactly one master" "$(jq_py "all(sum(1 for q in p['pods'] if q['role'] == 'master') == 1 for p in d['partitions'])" <<<"$cluster")" True
data_is_back() { [ "$(total master)" = "$TEST_RECORDS" ]; }
retry 120 "the query on the master returns every record again" data_is_back
expect_eq "total after the failover" "$(total master)" "$TEST_RECORDS"
expect_eq "timeline records the action and the leader change" "$(api GET /api/events | jq_py "sorted({e['kind'] for e in d['events']} & {'action', 'leader_changed'})")" "['action', 'leader_changed']"

# ---------------------------------------------------------------- down

if [ "$KEEP_PLATFORM" = 1 ]; then
  log "KEEP_PLATFORM=1: the platform stays up ($url)"
else
  "$here/down.sh"
  if kubectl_cmd get namespace "$NAMESPACE" >/dev/null 2>&1; then fail "namespace $NAMESPACE still exists after down.sh"; fi
  note "ok: namespace $NAMESPACE is gone"
fi
echo
echo "PLAYGROUND TEST OK"
