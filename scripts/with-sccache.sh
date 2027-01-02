#!/usr/bin/env bash
# Runs a command so that its builds can use sccache, also where sccache cannot start its server by itself:
#   scripts/with-sccache.sh cargo test -p rations --all-features --lib
# The sandbox of an agent forbids Unix sockets, and sccache needs one to start a server in the background. A server
# in the foreground needs only TCP on this machine, so this starts one for as long as the command runs.
# Without a server that works, the command builds without a cache.
# Do not set SCCACHE_BASEDIRS to share the crates of the workspace between worktrees: a test would then get the
# CARGO_MANIFEST_DIR of another worktree, and check the files there.
set -euo pipefail
[ $# -gt 0 ] || { echo "usage: scripts/with-sccache.sh <command> [argument...]" >&2; exit 2; }

# sccache cannot cache crates that are built incrementally, and the incremental data of all the test executables takes
# many GB in each worktree. Set CARGO_INCREMENTAL=1 to have it anyway.
export CARGO_INCREMENTAL="${CARGO_INCREMENTAL:-0}"

if [ ! -w "${TMPDIR:-/tmp}" ]; then
  TMPDIR="$(cd "$(dirname "$0")/.." && pwd)/target/tmp"
  export TMPDIR
  mkdir -p "$TMPDIR"
fi

command -v sccache >/dev/null 2>&1 || exec "$@"
# This also starts the usual server, where that is possible.
if sccache rustc -vV >/dev/null 2>&1; then exec "$@"; fi

SCCACHE_START_SERVER=1 SCCACHE_NO_DAEMON=1 SCCACHE_IDLE_TIMEOUT=0 sccache >/dev/null 2>&1 &
server=$!
trap 'kill "$server" 2>/dev/null || true' EXIT

works=""
for _ in $(seq 50); do
  if sccache rustc -vV >/dev/null 2>&1; then works=1; break; fi
  kill -0 "$server" 2>/dev/null || break
  sleep 0.1
done
if [ -z "$works" ]; then
  echo "with-sccache: no sccache server can run here, so this builds without a cache" >&2
  export RUSTC_WRAPPER=
fi

status=0
"$@" || status=$?
if [ -n "$works" ]; then sccache --show-stats 2>/dev/null | grep -E '^Cache (hits|misses|write errors)  ' >&2 || true; fi
exit "$status"
