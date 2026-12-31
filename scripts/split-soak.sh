#!/usr/bin/env bash
# Splits partitions under load while pods die, once per seed, and checks every answer against a
# model (crates/rations-server/tests/split_soak.rs). Not part of `make test`, which runs a few seeds.
#
#   scripts/split-soak.sh                 seeds 1 to 100
#   scripts/split-soak.sh 20              seeds 1 to 20
#   scripts/split-soak.sh 1 4711          the one seed 4711
#   scripts/split-soak.sh --measure       what a split costs, for docs/BENCHMARKS.md
#                                         (RATIONS_SOAK_RECORDS, RATIONS_SOAK_CALM_SECS)
#
# RATIONS_SOAK_REFUSALS=3 has the store of the slot table refuse the first three changes that move slots.
#
# Prints one line per seed. Of a seed that fails it prints the output too, goes on with the others, and
# names the failed seeds at the end; then the exit status is 1.
# Works with the bash 3.2 and BSD tools of macOS (crates/rations/tests/shell_portability.rs).
set -uo pipefail
cd "$(dirname "$0")/.."

if [ "${1:-}" = "--measure" ]; then
  export RATIONS_SOAK_RECORDS="${RATIONS_SOAK_RECORDS:-100000}"
  export RATIONS_SOAK_CALM_SECS="${RATIONS_SOAK_CALM_SECS:-10}"
  exec cargo test --release -p rations-server --test split_soak -- \
    --exact no_call_fails_in_a_split_without_kills --nocapture
fi

runs="${1:-100}"
first="${2:-1}"
case "$runs$first" in
  *[!0-9]*) echo "usage: scripts/split-soak.sh [RUNS [FIRST_SEED]] | --measure" >&2; exit 64 ;;
esac
# Without leading zeros: they mean octal to the shell, and the test prints the seed without them.
runs=$((10#$runs))
first=$((10#$first))

dir="$(mktemp -d -t rations-soak.XXXXXX)" || exit 1
trap 'rm -rf "$dir"' EXIT

# Built once and copied, so that cargo is free for others meanwhile.
echo "split-soak: building" >&2
cargo test -p rations-server --test split_soak --no-run 2>"$dir/build" || { cat "$dir/build" >&2; exit 1; }
built="$(sed -n 's/^ *Executable .*(\(.*\))$/\1/p' "$dir/build")"
if [ ! -x "$built" ]; then
  echo "split-soak: cargo named no test binary" >&2
  cat "$dir/build" >&2
  exit 1
fi
cp "$built" "$dir/split_soak" || exit 1

failed=""
seed="$first"
while [ "$seed" -lt $((first + runs)) ]; do
  # The line has to be there too: a run of no test at all ends well as well.
  if RATIONS_SOAK_SEEDS="$seed" "$dir/split_soak" --exact a_split_under_load_and_kills_loses_nothing \
    --nocapture >"$dir/out" 2>&1 && grep "^seed $seed: passed" "$dir/out"; then
    :
  else
    cat "$dir/out"
    echo "seed $seed: FAILED"
    failed="$failed $seed"
  fi
  seed=$((seed + 1))
done

if [ -n "$failed" ]; then
  echo "split-soak: failed seeds:$failed (run one again: scripts/split-soak.sh 1 SEED)"
  exit 1
fi
echo "split-soak: $runs runs passed"
