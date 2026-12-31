#!/usr/bin/env bash
# Runs the tests of the workspace (`make test`), or only those that a change since they last passed can
# break (`make test-changed`).
#
#   scripts/run-tests.sh [--changed]
#
# There are two parts:
#   server   the tests of rations-server. They take most of the time, and have short time limits: they run
#            apart from the others, so that fewer tests compete for the CPUs.
#   others   all other tests, then the doc tests of every crate.
# The tests of a part run in parallel over all its programs with cargo-nextest (`.config/nextest.toml`), or
# one program after another without it.
#
# After a part passed, a file in target/tests-passed/ names the git tree of what was tested: every file that
# git does not ignore, committed or not. `--changed` leaves out a part that no change since then can break:
#   others   when nothing changed. Some of these tests read files all over the repository.
#   server   when nothing changed but files of crates that rations-server does not use. Their Cargo.toml
#            counts, because it can change the features of a shared dependency.
# In doubt (no such file, another compiler, other settings, no git) it runs the part.
#
# Every command builds the whole workspace with the same features: Cargo would compile another choice of
# crates a second time. Works with bash 3.2 (macOS).
set -euo pipefail
cd "$(dirname "$0")/.."

changed=""
case "${1:-}" in
  "") ;;
  --changed) changed=1 ;;
  *) echo "usage: scripts/run-tests.sh [--changed]" >&2; exit 2 ;;
esac

passed="${CARGO_TARGET_DIR:-target}/tests-passed"
mkdir -p "$passed"

# The git tree of all files as they are now. The index of the user stays as it is.
tree_now() {
  local index
  index="$(git rev-parse --git-path index)" || return 1
  cp "$index" "$passed/index" || return 1
  GIT_INDEX_FILE="$folder/index" git add --all . || return 1
  GIT_INDEX_FILE="$folder/index" git write-tree || return 1
}
folder="$(cd "$passed" && pwd)"
tree="$(tree_now 2>/dev/null)" || tree=""
rm -f "$passed/index"
settings="$(rustc -vV; env | grep -E '^(RUST|CARGO_(BUILD|PROFILE|ENCODED)|PROPTEST|RATIONS)' | LC_ALL=C sort || true)"
settings="$(printf '%s' "$settings" | git hash-object --stdin 2>/dev/null)" || settings=""

# Prints the files that changed since part $1 passed, and fails when that is not known.
changes_since() {
  local old_tree old_settings
  [ -n "$tree" ] && [ -n "$settings" ] && [ -f "$passed/$1" ] || return 1
  read -r old_tree old_settings <"$passed/$1" || return 1
  [ "$old_settings" = "$settings" ] || return 1
  git diff-tree -r --no-renames --name-only "$old_tree" "$tree" 2>/dev/null
}

# Whether a file named on stdin can change what the tests of rations-server do.
touches_server() {
  local file
  while IFS= read -r file; do
    case "$file" in
      "" ) ;;
      crates/*/Cargo.toml | crates/*/build.rs) return 0 ;;
      crates/rations-playground/* | crates/rations-client/* | crates/rations-ffi/*) ;;
      *) return 0 ;;
    esac
  done
  return 1
}

# A part is noted before its tests start as not passed, and after them as passed with the files as they
# were at the start: what is edited meanwhile counts as changed.
begin() { rm -f "$passed/$1"; }
end() { if [ -n "$tree" ] && [ -n "$settings" ]; then echo "$tree $settings" >"$passed/$1"; fi; }

run_others=1
run_server=1
if [ -n "$changed" ]; then
  if files="$(changes_since others)" && [ -z "$files" ]; then run_others=""; fi
  if files="$(changes_since server)" && ! printf '%s\n' "$files" | touches_server; then run_server=""; fi
fi

cargo_test() { cargo test --locked --workspace --all-features "$@"; }
runner='target."cfg(all())".runner="scripts/test-runner.sh"'

# Runs the tests of part $1, which are those that the nextest filter $2 names.
run_part() {
  if command -v cargo-nextest >/dev/null 2>&1; then
    cargo nextest run --locked --workspace --all-features -E "$2"
  else
    echo "cargo-nextest is not installed, so this takes longer: cargo install --locked cargo-nextest"
    TEST_PART="$1" cargo_test --tests --config "$runner"
  fi
}

if [ -n "$run_others" ]; then
  begin others
  run_part others 'not package(rations-server)'
  cargo_test --doc
  end others
else
  echo "Nothing changed since the tests passed."
fi

if [ -n "$run_server" ]; then
  begin server
  run_part server 'package(rations-server)'
  end server
else
  echo "Left out the tests of rations-server: no change since they passed can break them. make test runs all."
fi
