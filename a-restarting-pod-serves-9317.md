---
status: started
with: ahmetasik
group: 7-fast-recovery-afb1
groupTitle: 7. Fast recovery when pods go down
---
# Load snapshots in parallel and resume after a failover

> A restarting pod serves reads while it loads, or loads in parallel, and a replica that was behind resumes from its log instead of a full sync.

A restarted pod gets its data back faster, in two ways.

1. Loading uses the CPUs. Today one thread reads the file and the loading waits for it in turns. If the snapshot was written while writes came in, which is the usual case after a crash, its records are even indexed on one CPU. In a quick trial with 1 million small records on this machine, a quiet snapshot loaded at about 280,000 to 300,000 records per second, and one written under writes at about 200,000 to 210,000. 16 CPUs were no faster than 4. After this change reading and indexing run side by side for both kinds of snapshot, and the speed with 10 million records is measured and written down.

2. A pod that comes back after a failover copies less. A replica that was behind already continues from the master's log in most cases. One common case is left: a pod crashes, its snapshot was written under writes, and another pod leads by the time it is back. Today it always drops its data and copies everything. After this change it tells the new master how far its snapshot really reaches. If the new master has all of that in common with it, the pod continues from the log. In every doubtful case it still copies everything, so no wrong data can stay.

## Done when

- [x] Opening a snapshot that was written while writes came in gives the same database as before, whatever the number of CPUs (also 1) and whatever number of shards is configured (fewer, equal, more): same records, field values, expiries, search results, base LSN and tag. Applying the log afterwards with apply_resuming gives exactly the source's data, also if another snapshot is written and opened before the log has caught up. Proof: new tests in crates/rations/tests/snapshot_parallel_load.rs, and the existing snapshot_while_resuming.rs, snapshot_after_resuming.rs and snapshot_lsn.rs pass unchanged.
- [x] Opening a quiet snapshot with several collections, among them an empty one, one with fewer records than shards, and one larger than several load batches, gives the same records, expiries and search results as the source. Records that had expired are left out, and the configured number of shards is used. Files of format versions 1 and 2 still open. Proof: new tests in crates/rations/tests/snapshot_parallel_load.rs, and the existing snapshot.rs and snapshot_load_batches.rs pass unchanged.
- [x] Damage is still found when loading in parallel, for quiet snapshots and those written under writes. A changed byte in any shard, a cut-off file, or a damaged length makes open use the older intact snapshot with exactly its data, and nothing of the damaged file shows. If no file is intact, open fails with CorruptSnapshot. A record that does not fit the configuration is still returned as its own error and is not passed over. Proof: new tests in crates/rations/tests/snapshot_parallel_load.rs, and the existing damage tests in snapshot.rs pass unchanged.
- [x] Loading in parallel does not multiply the memory of a start: while a snapshot with at least 200 MiB of loaded data is opened, the peak of live memory is at most 25% plus 64 MiB above the size of the loaded database, also with 16 threads. Proof: a new test with a counting allocator in crates/rations/tests/snapshot_load_memory.rs.
- [x] A pod that crashed and restarts from a snapshot written under writes resumes from a new master of the next term without a full sync, if everything its snapshot reflects lies in the part of the log that this master took over from the term before, and its log still holds the entries that the pod lacks. Afterwards full_syncs() is 0 and its records equal the master's, with the changes, deletes and expiries made meanwhile. This holds for a pod that was a replica and for one that was the master. Proof: new tests in crates/rations-server/tests/failover_resume_from_snapshot.rs.
- [x] In every doubtful case the pod still makes a full sync and then holds exactly what the master holds: its snapshot reflects even one entry more than the new master took over; the master belongs to another history or a later term than the next one; the log no longer holds the entries; or the master is of an older version that does not know the new request field. Proof: new tests in crates/rations-server/tests/failover_resume_from_snapshot.rs, and the existing failover_other_master.rs and failover_second_restart.rs pass unchanged.
- [x] `cargo bench -p rations --bench open_snapshot` builds a quiet snapshot and one written under writes, opens each, checks the number of records, and prints the seconds and the records per second of both. RATIONS_BENCH_RECORDS sets the number of records (default 1,000,000). docs/BENCHMARKS.md shows the numbers for 10,000,000 records on 4 CPUs, before and after this change on the same machine with the same records. After the change both kinds are above 290,000 records per second and faster than before. Proof: a smoke run of the bench with few records, and the table from the run with 10,000,000.

## Not included

- Answering reads from a pod whose data is only partly loaded.
- Loading in parallel what arrives as a stream: a full sync from a master, a copy of slots, and a restore from S3. They keep today's way, apart from what they gain from shared code.
- Resuming when the master's log no longer holds the entries. The log stays in memory with its present size and is not written to disk.
- Resuming across two or more failovers that happened while the pod was away.
- The wait of about 62 s before a pod leads when every pod of a partition died (orphanRestoreMs), and the full sync of the replicas of a pod that then leads from a snapshot written under writes.
- Changes to the snapshot file format, the snapshot interval, elections, lease times, write acknowledgements, or who counts as in sync.
- A new setting for the number of threads that load.

## Assumed

- Decision: load in parallel and do not serve reads during the load. Reason: the task allows either, a half-loaded pod would give incomplete search results without saying so, and the other pods of the partition already answer meanwhile.
- Decision: the snapshot format stays at version 3. Reason: older pods must be able to read the file after a rollback. With the log on, opening already walks the file once before it loads, so that pass can note where each shard begins; without the log, a pass of that kind costs about 4 to 8% of a load by the numbers in BENCHMARKS.md.
- Decision: a collection that reflects entries past the snapshot's LSN still keeps the snapshot's hash seed and number of shards, but its shards are indexed side by side. Reason: the owner-visible rule stays, and only the limit to one CPU goes. A collection may also keep the seed when the configured number of shards equals the stored one, if that makes the load faster.
- Decision: the memory for records that are read but not yet indexed has one fixed limit for the whole load, not one per thread. Reason: a pod with many CPUs must not need more memory to start than its limit allows. A record larger than a load batch is still read only once the checksum of the whole file is right.
- Decision: a database whose load failed is thrown away only after every loading thread has ended. Reason: nothing of a damaged file may reach the older snapshot that is tried next. A failing thread is returned as an error and never as a panic.
- Decision: the replica sends a new optional field in ReplicationRequest with the newest LSN that its snapshot reflects, and still sets full_sync in this case. A master that knows the field may resume in spite of full_sync only if that is the sole reason for it, the history is the same, data_term is the term it took over from, and both the LSN before from_lsn and the reflected LSN are at most the LSN it took over at (shared_prefix). Reason: a master of an older version ignores the field and sends a full sync as today, so upgrades in any order stay safe.
- Decision: if the replica asks for a full sync for any other reason, such as a failed entry or data ahead of its log, the new field is left at 0. Reason: those cases must never resume.
- Decision: this replaces the decision of 2026-12-30 in docs/DECISIONS.md that any other term leads to a full sync. That one was picked by Claude, not by the owner. Its reason was that the replica cannot tell the cases apart; the master can. The entry is rewritten to what now holds.
- Decision: the speed is compared on 4 CPUs (`taskset -c 0-3`) of the same machine, with the code before and after the change. Reason: the 290,000 per second in the docs come from a cloud VM with 4 CPUs, so a number from this machine alone would prove little. The run with 10,000,000 records is made by hand and is not part of make test.
- Decision: if one of the two kinds does not get above 290,000 records per second with 10,000,000 records, the builder reports the real number and does not change the records or the goal to reach it.
- The docs are brought up to date with the change: docs/SPEC.md sections 7 and 8.3 (loading on one CPU, and the full sync from a master of another term), docs/DECISIONS.md, docs/BENCHMARKS.md (also the part that says reading is not worth several threads), and docs/OPERATIONS.md where it speaks of a restart from a local snapshot. The 290,000 per second for a restore from S3 and a full sync stay there unless they are measured again.
- No new dependency: rayon and the standard library are enough. Code generated from the proto file is renewed if the repository keeps it checked in.
