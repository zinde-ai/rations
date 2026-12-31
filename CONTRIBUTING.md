# Contributing to rations

Thank you for helping. Open an issue first for anything larger than a small fix, so that the idea and the
design can be agreed before you write code. `docs/SPEC.md` says what the product guarantees, and
`docs/DECISIONS.md` says why some choices were made.

## Build and check

You need the Rust toolchain in `rust-toolchain.toml`. The Go library also needs Go and a C compiler.

```sh
make lint    # formatting, Clippy and API docs; warnings are errors
make test    # all tests of the workspace
```

Both must pass before a pull request can be merged. `make help` lists the other commands. While you work, run
only the tests that your change is about (the whole suite takes many minutes):

```sh
cargo test -p rations --all-features --test features_search highlight
cargo test -p rations --all-features --lib querystring::
make test-changed
```

Name the crate with `-p` and keep `--all-features`. See `CLAUDE.md`, "Run only certain tests", for more.

## Rules for a change

- One change per pull request, with a title that says what it does. Do what the change needs and mention other
  work you find, rather than doing it in the same pull request.
- Never weaken a check: no skipped, ignored or deleted tests, and no `#[allow]` without a comment that says why.
- No `unsafe` code, except in `crates/rations-ffi`, where every `unsafe` block has a `// SAFETY:` comment.
- No `unwrap()` or `expect()` in library code outside tests; return a `Result` with a proper error type.
- Every public item has a doc comment. A public API gets a doctest or a unit test.
- Unit tests sit next to the code in `#[cfg(test)] mod tests`. Tests across modules go in `crates/<crate>/tests/`.
- Docs describe what holds today, without task ids or "changed in" notes. Git has the history.
- A new dependency must be well known and maintained. Say in the pull request why you need it.
- A choice that the task does not settle (behaviour, API shape) is recorded in `docs/DECISIONS.md`, and its rule in
  `docs/SPEC.md`.

## License

Rations is licensed under the MIT license or the Apache-2.0 license, at your choice. Unless you say otherwise, a
contribution that you submit is licensed under both, without further terms.

## Security problems

Do not open a public issue for a security problem. See [`SECURITY.md`](SECURITY.md).
