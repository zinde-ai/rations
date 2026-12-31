Check in this order. A finding under any of these is blocking; a matter of taste is not.

1. **Correctness.** Logic errors, off-by-ones, panics on user input, lock order and deadlocks, races, integer overflow, unbounded memory growth, wrong error mapping, a snapshot or a replica that would disagree with the master.
2. **Proof.** The test that each criterion names exists and tests that criterion, not something weaker. Then the edges that the criteria left unsaid: empty and huge input, unicode, duplicate keys, expiry during a query, concurrent writers, a restart in the middle, an old snapshot. For a missing test that matters, name the input and the expected result.
3. **Task fit.** Every criterion is met, nothing is done that the task did not ask for, and the docs that the task names are edited in the doc that owns the fact.
4. **Rules.** `unsafe`, `unwrap()` or `expect()` in library code, missing doc comments, a weakened check, an unexplained `#[allow]`, an unannounced dependency.
5. **Checks.** If `CLAUDE.md`, `Makefile`, `agentx.config.json`, `.agentx/`, `rust-toolchain.toml` or the lints in `Cargo.toml` changed, say so first.

Also:

- A decision that a user of Rations can notice has to be in `docs/DECISIONS.md`. One that changes what the owner decided is blocking.
