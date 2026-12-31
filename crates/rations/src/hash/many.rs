//! Many hashes in one call: [`Hashes::hash_set_many`].
//!
//! The call works in three steps, with the hashes' write lock held throughout:
//!
//! 1. **Read** the hashes the entries name, one read lock per shard.
//! 2. **Merge** the entries into them in memory, in order, deciding for each entry whether it
//!    is accepted and which indexes hold the hash then, as a `hash_set` would.
//! 3. **Write** the final form of each hash, one write lock per shard, then delete the copies it
//!    left behind. A further copy of a hash, in another index, is written under a lock of its own.
//!
//! An expiry or a delete does not take the hashes' write lock, so it can come between the steps.
//! A hash that is gone when step 3 comes to it is set again entry by entry, so its old fields do
//! not come back. A hash deleted after its first copy was written gets no further copies, and one
//! given an expiry passes it on to them, so its indexes agree.

use std::collections::HashMap;

use super::{encode, invalid, merge, Hashes, HASH};
use crate::collection::{Collection, FieldBytes, RecordInput, ShardWriter};
use crate::{Error, Result};

/// The outcome of [`hash_set_many`](crate::engine::Rations::hash_set_many).
#[derive(Debug, Default)]
pub struct HashSetManyReport {
    /// How many entries were written. A key repeated in the call counts each time.
    pub written: usize,
    /// How many fields were new, over all the entries written: the sum of what `hash_set`
    /// returns for each.
    pub new_fields: usize,
    /// The entries that were not written, in input order, each with its key and the reason (for
    /// example a value that is not a number for a numeric field of an index).
    pub rejected: Vec<(String, Error)>,
}

/// The outcome of [`Hashes::hash_set_many`].
#[derive(Debug, Default)]
pub struct ManyOutcome {
    /// As in [`HashSetManyReport`].
    pub written: usize,
    /// As in [`HashSetManyReport`].
    pub new_fields: usize,
    /// The positions of the entries that were not written, ascending, each with the reason.
    pub rejected: Vec<(usize, Error)>,
    /// The log position of the last write, `None` if the call logged nothing (the log is off, or
    /// nothing was written).
    pub lsn: Option<u64>,
}

/// Where a copy of a hash is: the number of an index, or the number of indexes for the plain
/// collection.
type Place = usize;

/// One key of the call: its hash as it is after the entries merged so far.
struct Plan<'a> {
    key: &'a str,
    /// How many entries of the call have this key.
    entries: usize,
    /// Where the hash was read from, `None` if there was none.
    home: Option<Place>,
    /// The stored hash cannot be read, so each entry is rejected.
    damaged: bool,
    /// Borrowed from the entries where they come from there.
    fields: Vec<FieldBytes<'a>>,
    /// The indexes that hold the hash with `fields`; none: the plain collection does. Known
    /// once an entry is accepted.
    indexes: Vec<Place>,
    /// Entries accepted, and the fields they added.
    written: usize,
    added: usize,
    /// The first place this call wrote the hash to.
    stored: Option<Place>,
    /// The hash changed after it was read, or its write failed: its entries are set one by one.
    retry: bool,
}

impl Plan<'_> {
    /// Whether the hash has fields to store.
    fn stores(&self) -> bool {
        self.written > 0 && !self.fields.is_empty()
    }

    /// The other place whose copy of the hash tells the expiry of the copy at `place`: the first
    /// one this call wrote, else the one the hash was read from. `None` if there is none.
    fn copied_from(&self, place: Place) -> Option<Place> {
        self.stored.or(self.home).filter(|&from| from != place)
    }
}

impl Hashes {
    /// Sets the fields of many hashes, each entry a key and its fields, with the same result as
    /// calling [`hash_set`](Self::hash_set) for each entry in order: an entry that `hash_set`
    /// would refuse is left out and reported, and the others are written. A key repeated in the
    /// call is merged in order and written once, with the last value of each field.
    ///
    /// The first copies of the hashes of a shard are written under one lock. The call is not
    /// atomic: a reader may see some of the hashes before others.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use rations::db::{Config, Database};
    /// use rations::hash::Hashes;
    ///
    /// let db = Database::new(Config { log_enabled: true, ..Config::default() });
    /// let hashes = Hashes::open(&db, "hashes", Arc::new(Vec::new()))?;
    /// let outcome = hashes.hash_set_many(&[
    ///     ("a", &[("n", b"1")]),
    ///     ("b", &[("n", b"2")]),
    /// ]);
    /// assert_eq!((outcome.written, outcome.new_fields), (2, 2));
    /// assert_eq!(outcome.lsn, Some(db.latest_lsn()));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn hash_set_many(&self, entries: &[RecordInput<'_>]) -> ManyOutcome {
        let _write = self.write.lock();

        // The plan of each distinct key, in the order the keys come.
        let mut plan_of: HashMap<&str, usize> = HashMap::with_capacity(entries.len());
        let mut plans: Vec<Plan<'_>> = Vec::with_capacity(entries.len());
        for &(key, _) in entries {
            let at = *plan_of.entry(key).or_insert(plans.len());
            if at == plans.len() {
                plans.push(Plan {
                    key,
                    entries: 0,
                    home: None,
                    damaged: false,
                    fields: Vec::new(),
                    indexes: Vec::new(),
                    written: 0,
                    added: 0,
                    stored: None,
                    retry: false,
                });
            }
            plans[at].entries += 1;
        }

        self.read_current(&mut plans);
        let mut rejected: Vec<(usize, Error)> = Vec::new();
        for (i, (key, pairs)) in entries.iter().enumerate() {
            if let Err(error) = self.merge_entry(&mut plans[plan_of[key]], pairs) {
                rejected.push((i, error));
            }
        }
        let mut lsn = self.store_plans(&mut plans);
        lsn = lsn.max(self.delete_left_copies(&plans));

        if plans.iter().any(|plan| plan.retry) {
            rejected.retain(|&(i, _)| !plans[plan_of[entries[i].0]].retry);
            for plan in plans.iter_mut().filter(|plan| plan.retry) {
                (plan.written, plan.added) = (0, 0);
            }
            for (i, (key, pairs)) in entries.iter().enumerate() {
                let plan = &mut plans[plan_of[key]];
                if !plan.retry {
                    continue;
                }
                match self.set_locked(key, pairs) {
                    Ok((added, at)) => {
                        plan.written += 1;
                        plan.added += added;
                        lsn = lsn.max(at);
                    }
                    Err(error) => rejected.push((i, error)),
                }
            }
            rejected.sort_unstable_by_key(|&(i, _)| i);
        }

        ManyOutcome {
            written: plans.iter().map(|plan| plan.written).sum(),
            new_fields: plans.iter().map(|plan| plan.added).sum(),
            rejected,
            lsn,
        }
    }

    /// Reads the hash of every plan from the first place that holds it, as `hash_set` does:
    /// also a hash that is leaving, which would lose the fields the call does not see.
    fn read_current(&self, plans: &mut [Plan<'_>]) {
        let plain = self.indexes.len();
        for place in 0..=plain {
            let Ok(collection) = self.collection_at(place) else {
                continue; // no plain collection: nothing is stored there
            };
            let wanted: Vec<usize> = (0..plans.len())
                .filter(|&n| {
                    let plan = &plans[n];
                    plan.home.is_none()
                        && match self.indexes.get(place) {
                            Some((def, _)) => def.covers(plan.key),
                            None => self.plain_for_covered(plan.key).is_some(),
                        }
                })
                .collect();
            let keys: Vec<&str> = wanted.iter().map(|&n| plans[n].key).collect();
            for (n, stored) in wanted
                .into_iter()
                .zip(collection.with_leaving().get_many(&keys))
            {
                let Some(stored) = stored else {
                    continue;
                };
                let plan = &mut plans[n];
                plan.home = Some(place);
                if place < plain {
                    plan.fields = stored
                        .into_iter()
                        .map(|(name, value)| (name.as_bytes().to_vec().into(), value.into()))
                        .collect();
                } else if let Some(fields) = super::decode_record(stored) {
                    plan.fields = fields
                        .into_iter()
                        .map(|(name, value)| (name.into(), value.into()))
                        .collect();
                } else {
                    plan.damaged = true;
                }
            }
        }
    }

    /// Merges one entry into its hash, or leaves the plan as it was if `hash_set` would refuse
    /// the entry.
    fn merge_entry<'a>(&self, plan: &mut Plan<'a>, pairs: &'a [(&'a str, &'a [u8])]) -> Result<()> {
        if plan.damaged {
            return Err(invalid("the stored hash is damaged"));
        }
        let mut fields = if plan.entries == 1 {
            std::mem::take(&mut plan.fields)
        } else {
            match plan.indexes.first() {
                // A `hash_set` would read back what the entry before it stored there.
                Some(&index) => self.indexes[index].1.stored_form(&plan.fields),
                None => plan.fields.clone(),
            }
        };
        let added = merge(&mut fields, pairs);
        let mut indexes = Vec::new();
        if !fields.is_empty() {
            indexes = self.admitting(plan.key, &fields)?;
            // The names take their ids here, in the order of the entries, so the same entries
            // are refused when the table of names is full, whatever shard each is in.
            match indexes.first() {
                Some(&index) => {
                    let names = fields
                        .iter()
                        .map(|(name, _)| text_name(name))
                        .collect::<Result<Vec<_>>>()?;
                    self.indexes[index].1.intern_names(&names)?;
                }
                None => self.plain()?.intern_names(&[HASH])?,
            }
        }
        plan.fields = fields;
        plan.indexes = indexes;
        plan.written += 1;
        plan.added += added;
        Ok(())
    }

    /// Writes every changed hash to the collections it belongs in. The log position of the last
    /// write.
    fn store_plans(&self, plans: &mut [Plan<'_>]) -> Option<u64> {
        let plain = self.indexes.len();
        let mut stores: Vec<Vec<usize>> = vec![Vec::new(); plain + 1];
        for (n, plan) in plans.iter().enumerate().filter(|(_, plan)| plan.stores()) {
            if plan.indexes.is_empty() {
                stores[plain].push(n);
            }
            for &index in &plan.indexes {
                stores[index].push(n);
            }
        }
        let mut lsn = None;
        for (place, store) in stores.into_iter().enumerate() {
            let Ok(collection) = self.collection_at(place) else {
                continue; // `merge_entry` refused the entries that need it
            };
            for (shard, group) in collection.batch_positions(store.iter().map(|&n| plans[n].key)) {
                // A copy whose expiry is known in this shard is written with the others under one
                // lock; one that takes it from another collection is written on its own, as only
                // one shard is locked at a time.
                let (copies, group): (Vec<usize>, Vec<usize>) = group
                    .into_iter()
                    .map(|i| store[i])
                    .partition(|&n| plans[n].copied_from(place).is_some());
                if !group.is_empty() {
                    let mut writer = collection.write_shard(shard);
                    for n in group {
                        lsn = lsn.max(self.store_first(&mut writer, place, &mut plans[n]));
                    }
                }
                for n in copies {
                    lsn = lsn.max(self.store_copy(collection, place, shard, &mut plans[n]));
                }
            }
        }
        lsn
    }

    /// Writes a hash that is new, or that was read from this shard.
    fn store_first(
        &self,
        writer: &mut ShardWriter<'_>,
        place: Place,
        plan: &mut Plan<'_>,
    ) -> Option<u64> {
        if plan.retry {
            return None;
        }
        let expires_at = match plan.home {
            None => Some(None),
            Some(_) => writer.expiry(plan.key),
        };
        match expires_at {
            Some(expires_at) => self.store(writer, place, plan, expires_at),
            None => {
                plan.retry = true;
                None
            }
        }
    }

    /// Writes a copy of a hash that takes its expiry from another collection, looked up right
    /// before: a hash deleted or given an expiry since the call began must not differ between
    /// its indexes.
    fn store_copy(
        &self,
        collection: &Collection,
        place: Place,
        shard: usize,
        plan: &mut Plan<'_>,
    ) -> Option<u64> {
        if plan.retry {
            return None;
        }
        let from = self.collection_at(plan.copied_from(place)?).ok()?;
        let Some(expires_at) = from.with_leaving().expiry(plan.key) else {
            // Gone before this call wrote it: its entries are set again. Gone after: it stays
            // deleted.
            plan.retry = plan.stored.is_none();
            return None;
        };
        self.store(&mut collection.write_shard(shard), place, plan, expires_at)
    }

    /// Writes a hash to the shard `writer` of the collection at `place`. A hash that has no room
    /// is marked for a retry, which reports the error.
    fn store(
        &self,
        writer: &mut ShardWriter<'_>,
        place: Place,
        plan: &mut Plan<'_>,
        expires_at: Option<u64>,
    ) -> Option<u64> {
        let written = if place == self.indexes.len() {
            writer.replace(plan.key, &[(HASH, &encode(&plan.fields))], expires_at)
        } else {
            plan.fields
                .iter()
                .map(|(name, value)| Ok((text_name(name)?, &**value)))
                .collect::<Result<Vec<_>>>()
                .and_then(|fields| writer.replace(plan.key, &fields, expires_at))
        };
        match written {
            Ok(lsn) => {
                plan.stored.get_or_insert(place);
                lsn
            }
            Err(_) => {
                plan.retry = true;
                None
            }
        }
    }

    /// Deletes the copies of the written hashes from the collections they no longer belong in,
    /// after their new copies are stored. The log position of the last delete.
    fn delete_left_copies(&self, plans: &[Plan<'_>]) -> Option<u64> {
        // Only a hash that was stored before can have left a copy.
        let moved: Vec<&Plan<'_>> = plans
            .iter()
            .filter(|plan| plan.home.is_some() && plan.written > 0 && !plan.retry)
            .collect();
        let mut lsn = None;
        for (place, (def, collection)) in self.indexes.iter().enumerate() {
            let keys: Vec<&str> = moved
                .iter()
                .filter(|plan| def.covers(plan.key) && !plan.indexes.contains(&place))
                .map(|plan| plan.key)
                .collect();
            lsn = lsn.max(collection.delete_many_lsn(&keys).1);
        }
        if let Some(plain) = &self.plain {
            let keys: Vec<&str> = moved
                .iter()
                .filter(|plan| !plan.indexes.is_empty() || plan.fields.is_empty())
                .filter(|plan| self.plain_for_covered(plan.key).is_some())
                .map(|plan| plan.key)
                .collect();
            lsn = lsn.max(plain.delete_many_lsn(&keys).1);
        }
        lsn
    }
}

/// A field name as text, which an indexed hash needs.
fn text_name(name: &[u8]) -> Result<&str> {
    std::str::from_utf8(name).map_err(|_| invalid("indexed hashes need text field names"))
}
