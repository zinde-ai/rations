#!/usr/bin/env bash
# Runs the browser test of the playground UI (T053).
#
# Needs Node.js with Playwright and its Chromium installed
# (`npm i -g playwright && npx playwright install chromium`). It builds and starts the
# examples `local` (the local playground, without a cluster) and `browser_test_cluster` (the fixture
# with a simulated cluster, for the Overview page) and drives them with Chromium.
#
# Usage: run.sh [name...]   runs only the named files (`run.sh ui lab-edge`); without a name every `*.test.cjs` here.
#
# The files run side by side, each with a server on a free port and screenshot names of its own.
#
# Environment: SHOTS       directory for the screenshots (default: ./ui-shots)
#              JOBS        how many files at once (default: the cores of the machine; 1 is one after another)
#              FILE_LIMIT  seconds one file may take before it is stopped and counts as failed (default: 600)
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../../.." && pwd)"

files=()
if [ $# -gt 0 ]; then
  for name in "$@"; do
    name="$(basename "$name")"
    file="$here/${name%.test.cjs}.test.cjs"
    [ -f "$file" ] || { echo "run.sh: no test file $file" >&2; exit 2; }
    # A name given twice runs once: two runs of one file would write the same screenshots.
    [[ " ${files[*]-} " == *" $file "* ]] || files+=("$file")
  done
else
  # The largest first, as they take the longest: a long file started last would run on alone.
  while IFS= read -r file; do files+=("$file"); done < <(ls -S "$here"/*.test.cjs)
fi
cd "$root"

# Copies of its own: another build into the same target directory would replace them during the run.
bin="$(mktemp -d -t rations-ui.XXXXXX)"
trap 'rm -rf "$bin"' EXIT
cargo build -p rations-playground --example local --example browser_test_cluster \
  --message-format=json-render-diagnostics | python3 -c '
import json, shutil, sys
for line in sys.stdin:
    built = json.loads(line).get("executable")
    if built:
        shutil.copy(built, sys.argv[1])
' "$bin"

export PLAYGROUND_BIN="$bin/browser_test_cluster"
export PLAYGROUND_LOCAL_BIN="$bin/local"
export SHOTS="${SHOTS:-$root/ui-shots}"
export NODE_PATH="${NODE_PATH:-$(npm root -g)}"
node "$here/side-by-side.cjs" "${files[@]}"
