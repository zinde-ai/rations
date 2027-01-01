---
status: started
with: ahmetasik
group: 7-fast-recovery-afb1
groupTitle: 7. Fast recovery when pods go down
after:
  - measure-failover-on-the-d8a5
---
# Bring writes back within 3 s of losing a master

> Writes are back within a target time after a master goes away, through a shorter safe Lease or a handover that does not wait for the Lease to run out, and never with two masters.

Today writes to a partition fail for 10 to 12.5 s after its master crashes. After this change they are back in under 3 s, also when the master is frozen or its node is gone.

Three things change:
1. The lock that proves a master is alive lasts 2 s and is renewed every 0.5 s (today 10 s and 2 s).
2. A replica looks at the lock at the moment it runs out, instead of up to one interval later. One call to Kubernetes that hangs no longer uses up the master's whole time.
3. A pod that passes writes on notices within about a second that the old master is silent, and sends later writes to the new one. Without this, a frozen master would keep swallowing writes even after a new one leads.

The rules against two masters and against losing confirmed `ALL` writes stay as they are. They are tested by pausing and resuming real server processes. The price you accepted: writes pause when the Kubernetes API is away for more than about 1.5 s, and come back once it answers.

A write already on its way to a pod that goes silent still fails after about 5 s, and may have been applied.

## Done when

- [ ] Without any settings the server uses a lease of 2000 ms renewed every 500 ms. The Helm chart sets the same values (`leaseDurationMs: 2000`, `leaseRenewMs: 500`), and values that a user sets still win. Proven by the unit test `election_flags` in `crates/rations-server/src/config.rs`, and by a check that the chart's defaults equal the server's, next to the existing chart and docs tests.
- [ ] With the default times and three pods, writes sent to a living pod of the partition succeed again less than 3 s after the master stops without releasing its lease. This holds wherever in the renew interval the master stops, as long as a replica has the master's confirmation for its last renewal. Proven by `writes_are_back_within_three_seconds` in the new file `crates/rations-server/tests/fast_failover.rs`, which stops the master at several points of the interval.
- [ ] A replica tries to take the lease when it runs out by the replica's own clock, not only at its next regular look, and never before. With a renew interval that is long compared with the time left, the takeover still comes right after the lease runs out. Proven by `a_replica_looks_when_the_lease_runs_out` in `crates/rations-server/tests/fast_failover.rs`, with the in-memory lease and with the Kubernetes lease.
- [ ] Real server processes: the master is paused (SIGSTOP) for longer than the lease while clients write with `ALL` and `LEADER`, and is then resumed (SIGCONT). Another pod leads meanwhile. At no time do two pods accept writes for the partition, no write that starts at the old master after the resume is accepted in its old term, and every `ALL` write that was confirmed is on the new master and, once it has caught up, on the old one. The old master comes back as a replica. Repeated several times in one test. Proven by `a_paused_master_never_leads_beside_the_new_one` in the new file `crates/rations-server/tests/failover_paused_master.rs`.
- [ ] When a master goes silent without closing its connections, writes that reach a pod of another partition, or a replica of the same one, succeed again through that same pod less than 3 s after the silence begins, while the old master stays silent. This holds both if the silent pod still accepts connections and if it accepts none. Proven by `writes_through_another_pod_leave_a_silent_master` in `crates/rations-server/tests/fast_failover.rs`, with the links of `tests/support/cut_pods.rs`.
- [ ] A write is never sent to a second pod once a pod may have received it: one that was on its way to a pod that goes silent fails as today. A master that answers health checks but takes long over a write, such as an `ALL` write that waits for a replica, keeps the write until it answers, and later writes still go to it. A pod that was silent and is back is used again. Proven by the existing `a_write_to_a_pod_that_goes_silent_is_not_sent_to_another` and the new `a_slow_master_keeps_its_writes` and `a_master_that_is_back_gets_writes_again` in `crates/rations-server/src/router.rs`.
- [ ] With the default times, a master whose single call to the Kubernetes API hangs gives up that call early enough to renew again before its lease ends, so its writes go on. If the API stays away, the master refuses writes with `UNAVAILABLE` at the latest 2 s after its last renewal began, no other pod leads while none can reach the API, and the same master takes writes again once the API answers. Proven by `one_hanging_call_does_not_cost_the_lease` and `writes_pause_while_the_api_is_away` in `crates/rations-server/tests/fast_failover.rs`.
- [ ] Pods with the old and the new times can run side by side during an upgrade: a pod set to 2 s does not take a lease that its holder wrote with 10 s before 10 s have passed since it saw the last renewal, and a pod set to 10 s takes one written with 2 s after 2 s. Proven by `a_lease_lasts_as_long_as_its_holder_wrote` in `crates/rations-server/tests/kube_lease.rs`.

## Not included

- An app whose own connection goes to the failed pod: the Rust and Go clients may need longer than 3 s to notice. The 3 s count for calls that reach a living pod. A faster switch in the clients is a task of its own.
- The Service and the readiness checks of Kubernetes, which may send new connections to a frozen pod for some seconds.
- The known small gap: if the master dies between a renewal and its next answer to a replica (about one network round trip), no replica may take over automatically. Renewing four times as often makes this moment come up more often. The builder names it in the report and the docs keep describing it.
- Handing the lock over early because a pod is believed to be dead, for example when a restarted container finds its own old lock.
- Changes to who may take over, to acks, to `replicaLagMaxMs` (10 s), to `orphanRestoreMs` (60 s) or to the ping times between pods (2 s and 3 s).
- Sending a write again by itself when it may already have been applied.
- Changes to the `Makefile` and other check files.

## Assumed

- Owner's choice, to be recorded in `docs/DECISIONS.md` as `Decided (owner, 2027-01-01)`: writes are back in under 3 s after a crash, a frozen pod or a dead node. The lock lasts 2 s, and writes pause when the Kubernetes API is away for more than about 1.5 s.
- Decision: the lock is renewed every 0.5 s. Reason: 2 s for the lock plus at most 0.5 s until a replica has seen the last renewal leaves about 0.5 s for the takeover. A shorter interval would load the Kubernetes API more for little gain.
- Decision: a replica plans its next look for the moment the lease runs out for it, if that is before its next regular look. The elector tells how much time is left, by the pod's own clock. Reason: two full intervals on top of 2 s would use up the whole 3 s.
- Decision: one attempt to renew ends early enough that another one fits before the write window closes. Reason: today one attempt may take a whole lease, so one hanging call would stop the writes. An attempt that was given up never extends the write window, even if it is stored later.
- Decision: if a write has no answer after 0.5 s, the pod that passed it on sends a health check to the target. Without a sign of life the target counts as silent: the write on its way is left alone, and later writes ask the other pods of the partition first. Reason: pods that are not the master refuse writes, so asking them is safe, and healthy writes cost nothing extra. Only the newest check of a pod counts, as for reads.
- Decision: a silent pod gets a write again only after a sign of life, or after another pod's answer shows that it leads. If no pod takes the write, the answer is `UNAVAILABLE`, which clients may retry. Reason: otherwise each write would hang for seconds on the dead pod.
- Decision: clusters that set `leaseDurationMs` and `leaseRenewMs` themselves, or upgrade with `helm --reuse-values`, keep their times. Reason: the chart must not override a user's value. `docs/OPERATIONS.md` says how to get the new times, and how to go back to 10 s and 2 s if the Kubernetes API is often slow.
- Decision: other waits that are derived from the lease shrink with it. A replica cut off from a living master stops answering reads after about 2 s, and an empty pod with the deprecated S3 sink may restore about 4 s after the last renewal. Reason: these rules are written in lease durations. The builder says in the docs that S3 users whose API is often slow should keep a longer lease.
- Decision: a clean shutdown keeps its waits. If they outlast the 2 s lock, the lock simply runs out and a replica takes over by the usual rule. Reason: this is safe, and the waits normally take milliseconds.
- Decision: `make failover-test` gets one more case, `freeze`, which pauses the node of the master with `docker pause` and resumes it afterwards. Reason: the three cases of today cover no pod that goes silent. It also checks that the old master comes back as a replica. The help text in the `Makefile` stays as it is, because only the owner merges changes to it.
- The builder runs `make failover-test` if Docker and `kind` are available and puts the new times into `docs/BENCHMARKS.md`. If it cannot run, the report says so and the old figures are marked as measured with a 10 s lease.
- The process test gives the servers a small fake Kubernetes API over HTTP through a `KUBECONFIG` file. `tests/startup.rs` already uses that variable and `tests/support/lease.rs` has a fake lease. No new package is needed.
- All docs that name the old times are updated: `docs/SPEC.md` (8.3), `docs/OPERATIONS.md` (Failover, Helm values, server flags), `docs/PLAYGROUND.md` and the comments in the code.

## Decisions

- How soon must writes be back after a master is suddenly gone? Measured today: 10 to 12.5 s after a crash, and up to 14 s is planned for. A master proves that it is alive by renewing a lock in Kubernetes, and the others wait until that lock runs out. A shorter lock means a faster takeover. The price: if the Kubernetes API does not answer for longer than the lock lasts, every master stops taking writes until it answers again. Today masters get through about 8 s without the API. In every option there are never two masters and no confirmed `ALL` write is lost. The times in the options are my estimates from the code, not measurements. **Under 3 s for every kind of failure (crash, frozen pod, dead node). The lock lasts 2 s, so writes pause when the Kubernetes API is away for more than about 1.5 s.**
- Please fix three of the reviewers' small remarks before the merge. Check each against the code first. 1. docs/OPERATIONS.md (about line 1139) says that a release that sets the lease values itself keeps the times it has. That is not true if it sets only one of them: with only leaseRenewMs at 2000 or more, an upgrade without --reuse-values gets the new lease of 2000 ms, and the server refuses to start because the renew interval is not below the lease (config.rs, about line 304). Say that both values have to be set together, and what happens otherwise. 2. crates/rations-server/src/router.rs (about line 283): the result of a health check can overwrite a newer answer of the same pod. Example: a write is sent at 0 s, the check starts at 0.5 s, the master answers the write at 0.9 s, and the check times out at 1.0 s and marks the master as silent again. An answer that came after the check began has to win, as docs/SPEC.md says that any answer of the pod is a sign of life. Add a test for this order of events that fails without the fix. 3. crates/rations-server/src/election.rs (about line 575): if the lease runs out between a replica's look and the moment when the loop plans its next look, the replica waits a whole renew interval instead of looking at once. Make it look at once in that case, without a busy loop and never before the lease has run out. Add a test that fails without the fix, if that can be done without depending on exact timing; if not, say so in the report. The rules for who may take over, and everything else in the plan, stay as they are. The other remarks can stay open.
