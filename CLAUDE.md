# rations — agent guide

Rations is a standalone in-memory search engine: a Rust library, a Go library, and a gRPC server
for Kubernetes with Rust and Go clients. `docs/SPEC.md` says what the product guarantees.

## Layout

- `crates/rations` — the engine library (indexes, queries, aggregation, hashes, expiry, snapshots).
- `crates/rations-server` — gRPC server: write log, replication, leader election, partitions.
- `crates/rations-proto`, `crates/rations-client` — the gRPC contract and the Rust client.
- `crates/rations-ffi` — C API for the Go library (the one crate that may use `unsafe`).
- `crates/rations-playground` — developer playground.
- `go/` — Go library (cgo, embeds the engine) and `go/client` (gRPC client, no cgo).
- `deploy/` — Helm chart, Docker, playground and end-to-end scripts. `Makefile` lists the commands.
- `docs/` — documentation of what holds today; it has no list of open work.
- `agentx.config.json`, `.agentx/agents/` — how [agentx](https://github.com/zinde-ai/agentx) builds a task here.

## Checks

Two commands must pass before a merge:

```sh
make lint    # formatting, Clippy and API docs; warnings are errors
make test    # all tests of the workspace
```

There is no GitHub CI. A failing command means the task is not done. `make help` lists the other commands,
such as the playground, the Go tests, the benchmarks and the cluster tests.

### Run only certain tests

The whole suite takes many minutes, so while you work run just the tests that your change is about:

```sh
cargo test -p rations --all-features --test features_search               # one file of crates/rations/tests/
cargo test -p rations --all-features --test features_search highlight     # its tests with "highlight" in the name
cargo test -p rations --all-features --test features_search chinese_highlights_the_word -- --exact   # exactly one
cargo test -p rations --all-features --lib querystring::                  # the unit tests of one module
cargo test -p rations --all-features --test features_search highlight -- --skip korean   # leave some out
cargo test -p rations --all-features --lib -- --list                      # only show the names
cd go/client && go test -run TestGuideMatchesTheDocument .                # one Go test
```

- Always name the crate (`-p`) and the file (`--test`) or `--lib`. A test name alone still builds the tests of every crate.
- Keep `--all-features`: without it, tests of some languages are left out and Cargo builds everything a second time.
- A name that matches nothing also passes, with `0 passed`. Look at the number.
- The playground's tests are one program: `--test playground lab_search::` is the file `tests/playground/lab_search.rs`.
- `make test-changed` runs only what a change since the last pass can break: nothing without a change, and not the slow
  tests of `rations-server` when only the playground, the Rust client or `rations-ffi` changed.
- This is for the time in between. Before a merge, `make lint` and `make test` have to pass.

## Rules

- A task is what the owner asks for. One task per branch and PR, with the task as the title. Do only what the
  task asks, and name other work you find in your report. A task is vertical: one capability through every
  layer it needs, never one task per crate for one change.
- Docs hold current facts, not history: no task ids or "changed in" notes (git has them).
- Never weaken a check: no skipping, ignoring or deleting tests, no `#[allow]` to silence clippy
  without a comment saying why, no edits to a check to get green.
- No `unsafe`; the workspace forbids it. Only `crates/rations-ffi` sets its own lint level, and every
  `unsafe` block there has a `// SAFETY:` comment. No `unwrap()`/`expect()` in library code outside
  tests: return `Result` with a proper error type.
- Every public item has a doc comment; public APIs get a doctest or unit test. Unit tests sit next to
  the code (`#[cfg(test)] mod tests`); cross-module tests go in `crates/<crate>/tests/`.
- New dependencies: well-known and maintained; say why in the PR description.
- Never write product code that no task asks for.
- **Open questions are answered in writing.** If the task or spec is ambiguous, or the work needs a
  decision that is not written down (behaviour, API shape, a dependency the task does not name), pick the best
  answer, record it with the reason in `docs/DECISIONS.md` as `**Decided (picked by Claude, date):**` and the
  rule in `docs/SPEC.md`, and list every pick when you report, so the owner can change it. Ask the owner before
  changing something the owner decided, and before a step that cannot be undone.
  Private details no user can observe (helper names, local variable layout) are not questions.
- A change to the checks themselves (this file, `Makefile`, `agentx.config.json`, `.agentx/`,
  `rust-toolchain.toml`, the lints in `Cargo.toml`) is merged by the owner only.
