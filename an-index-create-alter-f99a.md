---
status: started
with: ahmetasik
group: 5-index-in-5713
groupTitle: 5. Index in the same partition
---
# Let the cluster finish half-done index changes

> An index create, alter or drop that fails half-way is finished or undone by the cluster, not by the client sending it again.

Creating, altering or dropping an index has to happen on every partition. Today, if a master dies in the middle, some partitions have the change and others do not, and the client has to send the call again or drop the index. A create that is cut off can also leave remains on its partition that block the name.

After this change the cluster writes down what it is about to do before it changes anything, in data that survives the loss of a master. If a master dies, the cluster goes on by itself until every partition has the change. If a partition refuses the change for good, for example because a record does not fit, the cluster takes the change back everywhere. In both cases the index ends up the same on every partition, without the client doing anything. No record is lost or left twice.

If only another partition fails over, the call usually just takes a few seconds longer and then succeeds.

## Done when

- [ ] Create: in a cluster with at least two partitions that have replicas, a master is killed while CreateIndex over existing hashes is under way, after the first partition has begun to change. Without any further index call, the masters and in-sync replicas of all partitions end with the same state: all have the index with the same definition, or none has it. This holds when the killed pod is the master of partition 0, the master of another partition, and the pod that the client asked. Test: `a_create_cut_off_by_a_dead_master_ends_the_same_everywhere` in `crates/rations-server/tests/index_change_failover.rs`.
- [ ] Alter: the same three kills during AlterIndex. Without any further index call, every partition ends with the same definition, either with all added fields or with none of them, and a search on the index works and finds every record. Test: `an_alter_cut_off_by_a_dead_master_ends_the_same_everywhere` in the same file.
- [ ] Drop: the same three kills during DropIndex, with and without `delete_documents`. Without any further index call, no partition has the index, its collection or an alias of it. Without `delete_documents` every hash is still readable with its fields and expiry; with it, every hash that the index held is gone. Test: `a_drop_cut_off_by_a_dead_master_ends_the_same_everywhere` in the same file.
- [ ] A master that dies with only a part of the hashes moved into a new index, or out of a dropped one, leaves no remains. Afterwards every hash exists exactly once as a key with its fields and expiry, a hash that is then deleted stays deleted, and the name can be used for a new index after a DropIndex or an undone create. Test: `a_half_moved_index_loses_and_doubles_no_hash` in the same file.
- [ ] When another partition than partition 0 loses its master during the change and gets a new one within a few seconds, the client's call waits and answers OK, and every partition then has the change. Test: `a_change_waits_for_the_new_master_of_another_partition` in the same file.
- [ ] When a partition refuses a create or an alter for good after the check has passed, for example because a record written meanwhile does not fit the new field, the call answers that error and every partition ends as it was before the call, with all its records. This also holds when a partition that has to be undone is without a master at that moment: it is undone once it has one. Test: `a_change_that_one_partition_refuses_is_undone_everywhere` in the same file.
- [ ] While a change is unfinished, the same call sent again joins it and answers OK once it is done. A different index create, alter or drop waits for it, and answers UNAVAILABLE and changes nothing if the first one is still unfinished after 30 s. Test: `an_unfinished_change_is_joined_by_the_same_call_and_holds_up_others` in the same file.

## Not included

- Alias changes and synonym groups. They keep their present rules: UpdateAlias, or sending the synonym call again, finishes them.
- Creating and dropping plain collections through the Data and Admin services.
- Hiding a change from searches until every partition has it. While it is under way, partitions may still differ, as today.
- Finishing a change after partition 0 lost all its pods, or came back from a snapshot in a new generation. Sending the call again is the way out there, as today.
- Half-done changes that were left behind by an earlier version. Sending the call again still finishes those.
- A new call, metric, setting or playground view that shows unfinished index changes.
- Any change to how the Rust and Go clients retry. Index changes stay calls that they send only once.

## Assumed

- Decision: after every partition has passed the check, the change is recorded on the first partition that holds keys (partition 0), and it is carried out from there by that partition's master, whichever pod the client asked. Reason: partitions are never removed, so there is always one agreed place, a new master of it finds the record, and changes run one at a time.
- Decision: the record is written before any partition changes. Each step counts as done only when the in-sync replicas have it too, whatever the default acks are, and only then is the record removed. Reason: otherwise a master that dies right after it answered could take its part with it. A partition without in-sync replicas does not hold the change up.
- Decision: a recorded change is finished, not undone, when a partition is only out of reach. It is undone only when a partition refuses it for good, such as a record that does not fit, a full partition or a name that is taken. A drop is always finished. Reason: everything was checked before, so finishing nearly always works and is what the client asked for. The decision to undo is recorded too, so a new master does not turn back.
- Decision: to undo an alter, the record keeps the definition from before, and partitions that had altered go back to it with all records. To undo a create, the index is dropped and its hashes are given back.
- Decision: a partition cleans up its own part before its new master takes a write: a create that had not written its definition is removed, one that had is completed, and a begun drop is completed with the same choice about deleting hashes. Reason: a write in between could bring back an old copy of a hash. An unfinished alter on one partition is already undone at a promotion; the cluster then applies it again.
- Decision: every step can be repeated. A partition that already has the change, or already lost the index, counts as done.
- Decision: a call waits at most 30 s for its change, below the 35 s limit of calls between pods. Then it answers UNAVAILABLE, and the text says that the cluster goes on with the change. If the pod that the client asked dies, the client gets a connection error and the change is still finished.
- Decision: a call sent again after the cluster has finished is answered as today: ALREADY_EXISTS for a create, INVALID_ARGUMENT for an alter, NOT_FOUND for a drop. The docs say that this then means the change is done.
- Decision: a record is thrown away, and not carried out, if partition 0 is in another generation than when it was written. Reason: an old snapshot could otherwise drop an index that was created later.
- Decision: a partition that gets its first slots while a change is unfinished is included, because the newest slot table is read for every round. The record itself is not taken over into the copy of slots.
- Decision: pods of the previous version must still be able to replicate, load and serve data that holds the record, so a rolling update works. They refuse keys in unknown collections that belong to another partition, and they read every record of `__rations_indexes` as a definition, so the record must fit neither trap. If a master of the previous version does not know the new internal command, the change runs as it does today.
- Decision: the record lives in a reserved name that clients cannot use and that ListCollections, ListIndexes and key listings do not show.
- Decision: the background work starts inside `serve`, as the one for moving slots does, and needs no new public function. Reason: tests and the server program then get it without extra set-up.
- Decision: a partition that stays away is tried again with growing pauses of at most a few seconds, and the pod prints one line when it takes over an unfinished change and one when it has finished or undone it.
- The builder records these decisions in `docs/DECISIONS.md`, and updates the rules in `docs/SPEC.md` 8.2, the table of failed index changes in `docs/OPERATIONS.md`, the comments in the proto file and the generated Go code for it, and the header of `commands/index.rs`.
- Existing tests about sending a change again and about undoing a create must keep passing without being weakened. The test support may be extended so that more than one partition has replicas.
