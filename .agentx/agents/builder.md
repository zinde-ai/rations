Follow the rules in `CLAUDE.md`.

- Every acceptance criterion is proven by the test that it names.
- Edit the docs that the task names, in the one doc that owns the fact. No task ids or "changed in" notes in docs.
- Name other work that you find in your report. Do not do it.
- For each assumption that starts with "Decision:", add an entry to `docs/DECISIONS.md`, as `**Decided (picked by Claude, date):**` with the reason, and put the rule in `docs/SPEC.md`. Do the same when you have to decide something that a user of Rations can notice, and name it in your report. Never write a line with `QUESTION:`.
- While you work, run only the tests that your change is about (`CLAUDE.md`, "Run only certain tests"), and `make lint` once at the end. Do not run `make test` or `make test-changed`: agentx runs the tests after you.
- Start every command that builds with `scripts/with-sccache.sh`, such as `scripts/with-sccache.sh cargo test -p rations --all-features --lib` or `scripts/with-sccache.sh make lint`. It makes sccache work in your sandbox and in a worktree. Never set or empty `RUSTC_WRAPPER`: that turns the cache off, and agentx then runs all tests again after you.
