---
status: started
with: ahmetasik
group: 7-fast-recovery-afb1
groupTitle: 7. Fast recovery when pods go down
---
# Let both clients retry through a failover

> Both clients retry with backoff by themselves, so an app sees a pause and not an error for a failover.

When a master dies, another pod takes over in under 3 seconds. The Rust and Go clients already try a failed call again, but they stop after 4 tries with about 0.35 seconds of waiting. So the app gets an error for a write during a failover. After this change both clients keep trying for at least about 4 seconds by default, still within the one time limit of the call (10 seconds). Writes that are safe to repeat, such as setting a hash, then only take longer during a failover.

Two things to know. Writes that would count twice, such as an increment, can still fail during a failover, because you decided that they are never sent again once they may have left. And if the cluster stays down for longer, the app hears about it after up to 10 seconds instead of within about a second or two. An app that wants a quick error can set fewer tries.

## Done when

- [ ] Rust client, default settings except for its endpoints: in a cluster of 3 pods, several writers call `hash_set` without a pause while the master is killed and a replica takes over after a lease of at least 2 s. No call returns an error, at least one write that began while no master led succeeds, and every write confirmed after the takeover can be read back. Proven by a new test `no_write_fails_while_a_master_is_killed` in `crates/rations-client/tests/failover_writes.rs`, which uses `Cluster` and `die_with_successor` of `cut_pods.rs`. It also checks that there was a time without a master of at least 1.5 s.
- [ ] Go client, default settings, connected to a master and a replica that are real `rations-server` processes: writers call `HashSet` without a pause while the master is killed with SIGKILL and a master is back on the same address about 3 s later. No call returns an error, and at least one call spans the time without a master. Proven by a new test `TestNoWriteFailsWhileTheMasterIsAway` in `go/client/failover_writes_test.go`, run by `make go-client-test`.
- [ ] With default settings, both clients send a read or a repeatable write to a server that always answers `UNAVAILABLE` at once 20 times, over at least 4 s, and then return `UNAVAILABLE` before the 10 s limit. Proven by a test in each client against a server that counts its calls (Rust: `client.rs` unit tests; Go: `TestDefaultRetriesOutlastAFailover`).
- [ ] A call that must not run twice (`hash_increment`/`HashIncrement`, `suggest_add`/`SuggestAdd` with `incr`) is sent exactly once when the server answers a plain `UNAVAILABLE`, also with the new defaults. If the pod says that it did not start the call, it is tried again like the others. Proven by the Go `TestRetryRule` and by the Rust tests `a_kind_decides_what_is_tried_again` and `a_call_that_must_not_repeat_is_not_tried_again_after_the_request_was_sent`.
- [ ] If the call's time limit passes during the retries, both clients return `DEADLINE_EXCEEDED` no later than shortly after that limit, and the error text also contains the message of the last failed try. Proven by one test in each client with a server that always answers `UNAVAILABLE` with a known text and a limit of 500 ms.
- [ ] An app can still choose the number of tries: with 1, a failed call is sent once; with 4, at most four times. The Go client accepts `WithMaxAttempts` from 1 to 100, really makes more than 5 tries when asked (for example 8 requests for 8), and refuses 0 and 101. Proven by the Go `TestOptionsAreChecked` and a test that counts requests, and by a Rust test that counts requests.

## Not included

- Trying counting writes again during a failover (`hash_increment`, `hash_set_if_absent`, `suggest_add` with `incr`, creating indexes and cursors). The owner decided that they are never sent again once the request may have left. A later task could let the server say that no master took the call, so that it is safe to repeat.
- Noticing faster that the client's own pod has gone silent, such as after a power loss or a freeze. The pings of the clients (30 s) stay as they are, so such a call can still end in `DEADLINE_EXCEEDED`.
- Any change to the server, the election, the lease, the Helm chart or the gRPC contract.
- Changing the default time limit of a call (10 s), how long a failed pod is set aside, or how often names are resolved.
- Trying a call again after `DEADLINE_EXCEEDED` or `RESOURCE_EXHAUSTED`.
- New failover measurements in `docs/BENCHMARKS.md` and changes to `make failover-test`.

## Assumed

- Decision: the default is 20 tries in both clients, with a first wait of 50 ms that doubles up to 500 ms (before: 4 tries, at most 2 s). Reason: the waits add up to between about 4.1 s and 8.25 s in the Rust client, which shortens each wait by up to half at random. That outlasts a failover of under 3 s and normally still ends before the 10 s limit. The Go client must also wait at least 4 s in total. This replaces the decision of 2027-01-01 in `docs/DECISIONS.md` to keep up to four tries, which Claude picked and not the owner.
- Decision: the number of tries stays the setting, and no new option for a retry time is added. Reason: both clients have this setting already, and the time limit of the call bounds the total.
- Decision: the owner's rule of 2026-12-23 stays word for word: one deadline covers the whole call, `DEADLINE_EXCEEDED` when it passes, and only reads and repeatable writes are tried again. When an outage lasts and each try is slow, the call therefore ends in `DEADLINE_EXCEEDED` instead of `UNAVAILABLE`. Reason for adding the last failure to the text, as the Rust client does already: the app can still see the cause.
- Decision: `WithMaxAttempts` in Go accepts up to 100. Reason: gRPC for Go caps its own retries at 5 tries, so the client's own loop in `config.go` (`retry`) has to make the further ones. The limit only guards against a typing mistake. How the tries are shared between gRPC and that loop is left to the builder, as long as the total is right and large requests are still sent again.
- Decision: the Go failover test brings a master back on the same address instead of electing a new one. Reason: the server elects only through Kubernetes, and the Go tests run plain processes. The client sees the same: `UNAVAILABLE` for about 3 s, then a master.
- Existing Go tests that state the old defaults change with them and are not weakened: `TestRetryRule` and `TestBigWritesAreRetried` set `WithMaxAttempts(4)` and keep their counts, `TestOptionsAreChecked` refuses 101 instead of 6, and `TestServiceConfig` follows the new build if its numbers change.
- `crates/rations-client/tests/failover_reads.rs` relies on the client's tries not outlasting the time without a master. It must set 4 tries and the old longest wait of 2 s itself, or it would pass just by waiting.
- The docs that state the numbers are updated: `docs/CLIENTS.md` (Retries, and Reads while a master is away), `docs/OPERATIONS.md` (Failover), `docs/SPEC.md` §8.3, `docs/DECISIONS.md`, `go/client/README.md` and the doc comments of both clients. They also say how to get a quick error, and that counting writes can still fail.
- The Go tests are not part of `make test`, so the test command runs both. `make lint` must pass too.
