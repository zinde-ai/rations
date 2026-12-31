//! A copy of a shard without the room that deleted records and values left in its tables, made
//! while the shard is read and written.
//!
//! [`Shard::begin_copy`] starts it and [`ShardCopy::step`] copies some records at a time, in the
//! order of their ids, so the shard need be locked for a moment only. Meanwhile the shard notes
//! which copied records change, for a later step to copy them again, and gives new records ids
//! after all others, so that the copy has the same order. [`ShardCopy::finish`] copies what is left
//! and puts the copy in the place of the shard.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use super::*;

/// What a shard notes while it is copied.
#[derive(Debug, Default)]
pub(super) struct Copying {
    /// The records with a smaller id are copied.
    next: AtomicU32,
    /// Those of them that changed since. (Locked by steps, which only read-lock the shard.)
    changed: Mutex<RoaringBitmap>,
}

/// The bytes of a table's slots, and those of the slots that nothing uses.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Room {
    all: usize,
    unused: usize,
}

impl Room {
    /// Of `slots` slots of `bytes` bytes each, `unused` that nothing uses.
    pub(crate) fn new(slots: usize, unused: usize, bytes: usize) -> Self {
        Room {
            all: slots.saturating_mul(bytes),
            unused: unused.saturating_mul(bytes),
        }
    }

    fn add(&mut self, other: Room) {
        self.all = self.all.saturating_add(other.all);
        self.unused = self.unused.saturating_add(other.unused);
    }

    /// The unused bytes, if a copy without them is worth its cost: they are a fifth of all, and
    /// more than a page of memory.
    pub(crate) fn worth_freeing(self) -> Option<usize> {
        (self.unused >= 4096 && self.unused >= self.all / 5).then_some(self.unused)
    }
}

impl Shard {
    /// The bytes of the slots of its tables. Those of deleted records and values are unused until
    /// new ones take them.
    pub(crate) fn room(&self) -> Room {
        let bytes = size_of::<Option<Record>>();
        let mut room = Room::new(self.records.len(), self.free.len(), bytes);
        room.add(self.plain.room());
        for index in self.indexes.values() {
            room.add(match &index.dict {
                Dict::Text(dict) => dict.room(),
                Dict::Numeric(dict) => dict.room(),
            });
            if let Some(tags) = &index.tags {
                for dict in tags.tokens.iter().chain(&tags.folded) {
                    room.add(dict.room());
                }
                if let (Some(counts), Dict::Text(values)) = (&tags.counts, &index.dict) {
                    for of_counts in counts.room(values.len()) {
                        room.add(of_counts);
                    }
                }
            }
        }
        room
    }

    /// Starts a copy, if [that is worth it](Room::worth_freeing) and there is none yet.
    pub(crate) fn begin_copy(&mut self) -> Option<ShardCopy> {
        self.room().worth_freeing()?;
        if self.copying.is_some() {
            return None;
        }
        let mut shard = Shard::new(self.schema.clone(), Arc::clone(&self.names));
        shard.reserve(self);
        shard.set_leaving(self.leaving_rule());
        // Its new records come after all others too, also when it has lost some.
        shard.appends = true;
        self.appends = true;
        self.copying = Some(Box::default());
        Some(ShardCopy {
            shard,
            ids: Vec::with_capacity(self.records.len() + self.records.len() / 8),
        })
    }

    /// Makes room for the records of `from` and an eighth more, so that no table has to grow, which
    /// takes a while, during the copy or soon after it.
    fn reserve(&mut self, from: &Shard) {
        let room = |len: usize| len + len / 8;
        self.keys.reserve(room(from.keys.len()));
        self.records.reserve_exact(room(from.keys.len()));
        // A shard with no expiry to copy gets no list.
        if !from.queue.is_empty() {
            // The list may reach far past the records that are left, whose ids the copy closes up.
            let len = from.expires.len().min(from.keys.len());
            self.expires.reserve_exact(room(len));
        }
        self.plain.reserve(room(from.plain.len()));
        for (field, index) in &mut self.indexes {
            let Some(from) = from.indexes.get(field) else {
                continue;
            };
            match (&mut index.dict, &from.dict) {
                (Dict::Text(dict), Dict::Text(values)) => {
                    let values = room(values.len());
                    dict.reserve(values);
                    let to = index.tags.as_mut().and_then(|tags| tags.counts.as_mut());
                    let from = from.tags.as_ref().and_then(|tags| tags.counts.as_ref());
                    if let (Some(counts), Some(from)) = (to, from) {
                        counts.reserve(values, from);
                    }
                }
                (Dict::Numeric(dict), Dict::Numeric(from)) => {
                    dict.reserve(room(from.len()));
                    dict.begin_copy(from);
                }
                _ => {}
            }
            if let (Some(tags), Some(from)) = (&mut index.tags, &from.tags) {
                for (dict, from) in [
                    (&mut tags.tokens, &from.tokens),
                    (&mut tags.folded, &from.folded),
                ] {
                    if let (Some(dict), Some(from)) = (dict, from) {
                        dict.reserve(room(from.len()));
                    }
                }
            }
        }
    }

    /// Gives the copy up that [`begin_copy`](Self::begin_copy) started.
    pub(crate) fn drop_copy(&mut self) {
        self.copying = None;
        self.appends = false;
    }

    /// Called by every change of the stored record `rid`, its expiry and its end.
    pub(super) fn note_change(&mut self, rid: RecordId) {
        if let Some(copying) = &mut self.copying {
            if rid.0 < *copying.next.get_mut() {
                copying.changed.get_mut().insert(rid.0);
            }
        }
    }
}

/// The copy of a shard.
#[derive(Debug)]
pub(crate) struct ShardCopy {
    shard: Shard,
    /// The id in the copy of each record copied, by its id in the shard; [`NONE`] for no record.
    ids: Vec<u32>,
}

/// No record has this id.
const NONE: u32 = u32::MAX;

impl ShardCopy {
    /// How many records are still to be copied, about.
    pub(crate) fn left(&self, from: &Shard) -> usize {
        let changed = from.copying.as_ref().map_or(0, |c| c.changed.lock().len());
        let new = from.records.len().saturating_sub(self.ids.len());
        new.saturating_add(usize::try_from(changed).unwrap_or(usize::MAX))
    }

    /// Copies records of `from`, the shard that the copy is of, for about `time`, and returns
    /// whether none is left. The shard must not be written to meanwhile.
    ///
    /// Fails if the copy has no room for a record; it is of no use then.
    pub(crate) fn step(&mut self, from: &Shard, time: Duration) -> Result<bool> {
        let started = Instant::now();
        // After every record: one can take as long as many others.
        while self.copy_next(from)? {
            if started.elapsed() >= time {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Copies one record; returns `false` if there was none.
    fn copy_next(&mut self, from: &Shard) -> Result<bool> {
        let Some(copying) = &from.copying else {
            return Ok(false);
        };
        // First what changed: a key may have been deleted and written again under a new id.
        let changed = copying.changed.lock().min();
        if let Some(rid) = changed {
            self.copy_record(from, RecordId(rid))?;
            copying.changed.lock().remove(rid);
            return Ok(true);
        }
        let next = self.ids.len();
        if next >= from.records.len() {
            return Ok(false);
        }
        self.ids.push(NONE);
        self.copy_record(from, RecordId(u32::try_from(next).unwrap_or(NONE)))?;
        let copied = u32::try_from(self.ids.len()).unwrap_or(NONE);
        copying.next.store(copied, Ordering::Relaxed);
        Ok(true)
    }

    /// Makes the record `rid` in the copy what it is in `from`.
    fn copy_record(&mut self, from: &Shard, rid: RecordId) -> Result<()> {
        let Some(id) = self.ids.get_mut(rid.0 as usize) else {
            return Ok(());
        };
        let Some(record) = from.record(rid) else {
            let key = self.shard.record_key(RecordId(*id)).cloned();
            if let Some(key) = key {
                self.shard.delete(&key);
            }
            *id = NONE;
            return Ok(());
        };
        let values = record.fields.iter().filter_map(|&(field, value)| {
            let indexed = from.indexes.contains_key(&field);
            let value = match from.stored_value(field, value)? {
                StoredValue::Number(n) => Val::Numeric(n),
                StoredValue::Bytes(bytes) if indexed => Val::Text(bytes.to_vec()),
                StoredValue::Bytes(bytes) => Val::Plain(bytes.to_vec()),
            };
            Some((field, value))
        });
        let sets = Prepared {
            known: values.collect(),
            new: Vec::new(),
        };
        self.shard.write(&record.key, sets, &[], true)?;
        if let Some(at) = from.expiry_of(rid) {
            self.shard.set_expiry(&record.key, Some(at));
        }
        *id = self.shard.keys.get(&record.key).map_or(NONE, |id| id.0);
        Ok(())
    }

    /// Copies what is left and puts the copy in the place of `from`, as one more write. Returns the
    /// old shard. Fails, leaving `from` as it was, if [`step`](Self::step) would.
    pub(crate) fn finish(mut self, from: &mut Shard) -> Result<Shard> {
        while self.copy_next(from)? {}
        let mut shard = self.shard;
        let same = match (&from.leaving, &shard.leaving) {
            (Some(a), Some(b)) => Arc::ptr_eq(&a.rule, &b.rule),
            (None, None) => true,
            _ => false,
        };
        if !same {
            shard.set_leaving(from.leaving_rule());
        }
        for index in shard.indexes.values_mut() {
            if let Dict::Numeric(dict) = &mut index.dict {
                dict.end_copy();
            }
        }
        shard.appends = false;
        shard.epoch = from.epoch.wrapping_add(1);
        shard.numbering = from.numbering.wrapping_add(1);
        #[cfg(test)]
        {
            shard.record_limit = from.record_limit;
        }
        Ok(std::mem::replace(from, shard))
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::schema::Schema;

    const FIELDS: [&str; 5] = ["name", "n", "tags", "body", "plain"];

    fn shard() -> Shard {
        let names = Arc::new(FieldNames::new());
        let folded = TagOptions {
            fold_sort: true,
            ..TagOptions::default()
        };
        let words = TagOptions {
            words: true,
            stem: true,
            ..TagOptions::default()
        };
        let schema = Schema::new()
            .text("name")
            .numeric("n")
            .tag("tags", folded)
            .tag("body", words);
        Shard::new(schema.resolve(&names).unwrap(), names)
    }

    /// Everything about the records of `shard` in the order of their ids, without the ids, and what
    /// its indexes find.
    fn content(shard: &Shard) -> Vec<String> {
        let mut content = Vec::new();
        shard.export_owned(0, |key, fields, expiry| {
            content.push(format!("{key} {fields:?} {expiry:?}"));
        });
        let keys = |ids: RoaringBitmap| -> Vec<Arc<str>> {
            let key = |id| shard.record_key(RecordId(id)).unwrap().clone();
            ids.iter().map(key).collect()
        };
        for field in &FIELDS[..4] {
            content.push(format!(
                "{field} {:?} {:?}",
                keys(shard.evaluate(&Filter::exists(*field))),
                keys(shard.evaluate(&Filter::missing(*field)))
            ));
            for value in 0..4 {
                let equal = shard.evaluate(&Filter::eq(*field, value.to_string()));
                content.push(format!("{field} {value} {:?}", keys(equal)));
            }
        }
        for index in shard.indexes.values() {
            if let Some(tags) = &index.tags {
                content.push(format!("{} words", tags.length));
                let folded = tags.folded.iter().flat_map(TextDict::iter);
                let folded = folded.map(|e| (e.value.to_vec(), e.count));
                content.push(format!("{:?}", folded.collect::<Vec<_>>()));
            }
        }
        let due: Vec<_> = shard
            .queue
            .iter()
            .map(|&(at, id)| (at, shard.record_key(id).unwrap().clone()))
            .collect();
        content.push(format!("{} {due:?}", shard.queue.len()));
        if let Some(leaving) = &shard.leaving {
            let body = shard.names.get("body").unwrap();
            let left_out = keys(leaving.ids.clone());
            content.push(format!("{left_out:?} {}", leaving.words(body)));
        }
        content
    }

    #[derive(Clone, Debug)]
    enum Op {
        Insert(usize, [Option<u8>; 5]),
        Merge(usize, usize, u8),
        Remove(usize, usize),
        Delete(usize),
        Expire(usize, Option<u64>),
        RemoveDue(u64),
        Leave(Option<usize>),
        Step,
    }

    const NAMES: usize = 60;

    fn op() -> impl Strategy<Value = Op> {
        let value = || proptest::option::of(0..4u8);
        prop_oneof![
            6 => (0..NAMES, [value(), value(), value(), value(), value()])
                .prop_map(|(i, f)| Op::Insert(i, f)),
            3 => (0..NAMES, 0..5usize, 0..4u8).prop_map(|(i, f, v)| Op::Merge(i, f, v)),
            2 => (0..NAMES, 0..5usize).prop_map(|(i, f)| Op::Remove(i, f)),
            5 => (0..NAMES).prop_map(Op::Delete),
            3 => (0..NAMES, proptest::option::of(1..100u64)).prop_map(|(i, t)| Op::Expire(i, t)),
            1 => (1..30u64).prop_map(Op::RemoveDue),
            1 => proptest::option::of(2..5usize).prop_map(Op::Leave),
            4 => Just(Op::Step),
        ]
    }

    fn write(shard: &mut Shard, op: &Op) {
        let key = |i: &usize| format!("k{i}");
        match op {
            Op::Insert(i, values) => {
                let values = values.map(|v| v.map(|v| v.to_string().into_bytes()));
                let fields = FIELDS.iter().zip(&values);
                let fields: Vec<_> = fields
                    .filter_map(|(name, v)| Some((*name, v.as_deref()?)))
                    .collect();
                shard.insert(&key(i), &fields).unwrap();
            }
            Op::Merge(i, field, value) => {
                let value = value.to_string();
                let fields = [(FIELDS[*field], value.as_bytes())];
                shard.set_fields(&key(i), &fields).unwrap();
            }
            Op::Remove(i, field) => {
                shard.remove_fields(&key(i), &[FIELDS[*field]]);
            }
            Op::Delete(i) => {
                shard.delete(&key(i));
            }
            Op::Expire(i, at) => {
                shard.set_expiry(&key(i), *at);
            }
            Op::RemoveDue(now) => {
                shard.remove_due(*now, 3);
            }
            Op::Leave(nth) => {
                let rule = nth.map(|n| -> LeavingRule { Arc::new(move |key| key.len() % n == 0) });
                shard.set_leaving(rule);
            }
            Op::Step => {}
        }
    }

    /// Copies 16 records, or what is left.
    fn some_steps(copy: &mut ShardCopy, shard: &Shard) {
        for _ in 0..16 {
            copy.step(shard, Duration::ZERO).unwrap();
        }
    }

    /// A shard with room for a copy to free, and with the records `NAMES` between.
    fn with_room() -> Shard {
        let mut shard = shard();
        for i in 0..300 {
            let n = i.to_string();
            let fields = [("name", n.as_bytes()), ("plain", n.as_bytes())];
            shard.insert(&format!("gone{i}"), &fields).unwrap();
            if i < NAMES {
                shard.insert(&format!("k{i}"), &fields).unwrap();
            }
        }
        for i in 0..300 {
            shard.delete(&format!("gone{i}"));
        }
        shard
    }

    proptest! {
        #[test]
        fn a_copy_has_what_was_written_meanwhile(ops in prop::collection::vec(op(), 0..120)) {
            let mut shard = with_room();
            let mut copy = shard.begin_copy().expect("worth it");
            prop_assert!(shard.begin_copy().is_none(), "one at a time");
            for op in &ops {
                write(&mut shard, op);
                if let Op::Step = op {
                    some_steps(&mut copy, &shard);
                }
            }
            let epoch = shard.epoch();
            let numbering = shard.numbering();
            let old = copy.finish(&mut shard).unwrap();
            prop_assert_eq!(content(&shard), content(&old));
            prop_assert_ne!(shard.epoch(), epoch);
            prop_assert_ne!(shard.numbering(), numbering);
            prop_assert_eq!(shard.room().worth_freeing(), None);
            // It is a shard like any other afterwards.
            let mut old = old;
            old.drop_copy();
            for op in &ops {
                write(&mut shard, op);
                write(&mut old, op);
            }
            let sorted = |shard: &Shard| {
                let mut keys: Vec<_> = shard.keys.keys().cloned().collect();
                keys.sort();
                keys.into_iter().map(|k| (shard.get(&k), shard.expiry(&k), k)).collect::<Vec<_>>()
            };
            prop_assert_eq!(sorted(&shard), sorted(&old));
        }
    }

    proptest! {
        /// Writes of several records and writes that fail, odd keys, and a copy of the copy: the
        /// shard in place is sound inside, and its epoch only rises.
        #[test]
        fn a_copied_shard_is_sound_inside(
            rounds in prop::collection::vec(prop::collection::vec((op(), 0..12u8), 0..50), 1..4),
        ) {
            let mut shard = with_room();
            for ops in &rounds {
                for i in 0..300 {
                    let n = format!("again{i}");
                    shard.insert(&n, &[("name", n.as_bytes()), ("plain", n.as_bytes())]).unwrap();
                }
                for i in 0..300 {
                    shard.delete(&format!("again{i}"));
                }
                let mut copy = shard.begin_copy().expect("worth it");
                let mut epoch = shard.epoch();
                for (op, odd) in ops {
                    write(&mut shard, op);
                    match odd {
                        0 => prop_assert!(shard.insert("k1", &[("n", b"no number")]).is_err()),
                        1 => prop_assert!(shard.set_fields("new", &[("n", b"")]).is_err()),
                        2 => shard.insert("", &[("body", "\u{e9}t\u{e9} \u{1f98a}".as_bytes())]).unwrap(),
                        3 => {
                            let one: &[(&str, &[u8])] = &[("tags", b"1,2")];
                            let two: &[(&str, &[u8])] = &[("tags", b"3"), ("tags", b"2, 1")];
                            let many = [("k2", one), ("\u{0}", one), ("k2", two)];
                            prop_assert!(shard.insert_batch(&many).iter().all(|r| r.is_ok()));
                        }
                        4 => { shard.delete(""); }
                        _ => {}
                    }
                    if let Op::Step = op {
                        some_steps(&mut copy, &shard);
                    }
                    prop_assert!(shard.epoch() >= epoch);
                    epoch = shard.epoch();
                    prop_assert_eq!(shard.check_invariants(), Ok(()));
                }
                let old = copy.finish(&mut shard).unwrap();
                prop_assert!(shard.epoch() > epoch);
                prop_assert_eq!(shard.check_invariants(), Ok(()));
                prop_assert_eq!(content(&shard), content(&old));
            }
        }
    }

    /// All records go before, in the middle of and after the steps; the empty shard then takes
    /// records one by one and many at once.
    #[test]
    fn a_shard_that_loses_every_record_while_it_is_copied_is_empty_and_works() {
        for steps in [0, 1, 100] {
            for many in [false, true] {
                let mut shard = with_room();
                for i in 0..NAMES {
                    shard.set_expiry(&format!("k{i}"), Some(5));
                }
                let mut copy = shard.begin_copy().expect("worth it");
                for _ in 0..steps {
                    some_steps(&mut copy, &shard);
                }
                assert_eq!(shard.remove_due(5, usize::MAX), NAMES);
                copy.finish(&mut shard).unwrap();
                assert_eq!((shard.len(), shard.queue.len()), (0, 0));
                assert_eq!(shard.check_invariants(), Ok(()));
                let field: &[(&str, &[u8])] = &[("tags", b"a,b"), ("n", b"1")];
                if many {
                    let keys: Vec<String> = (0..500).map(|i| i.to_string()).collect();
                    let records: Vec<_> = keys.iter().map(|k| (k.as_str(), field)).collect();
                    assert!(shard.insert_batch(&records).iter().all(|r| r.is_ok()));
                } else {
                    for i in 0..500 {
                        shard.insert(&i.to_string(), field).unwrap();
                    }
                }
                assert_eq!(shard.check_invariants(), Ok(()));
                assert_eq!(shard.evaluate(&Filter::eq("tags", "a")).len(), 500);
            }
        }
    }

    /// A step ends after the record that takes its time up, however many are left.
    #[test]
    fn a_step_copies_one_large_record_at_a_time() {
        let words = |from: u32| -> String {
            let words = (from..from + 17_000).map(|n| format!("{n:060} "));
            words.collect()
        };
        let names = Arc::new(FieldNames::new());
        let by_word = TagOptions {
            words: true,
            ..TagOptions::default()
        };
        let schema = Schema::new().tag("body", by_word).resolve(&names).unwrap();
        let mut shard = Shard::new(schema, names);
        let body = words(0);
        assert!(body.len() > 1_000_000);
        for i in 0..32 {
            shard
                .insert(&format!("k{i}"), &[("body", body.as_bytes())])
                .unwrap();
        }
        // The room of its words is worth a copy.
        shard
            .insert("gone", &[("body", words(500_000).as_bytes())])
            .unwrap();
        shard.delete("gone");

        let mut copy = shard.begin_copy().expect("worth it");
        for copied in 1..=3 {
            assert!(!copy.step(&shard, Duration::ZERO).unwrap());
            assert_eq!((copy.shard.len(), copy.ids.len()), (copied, copied));
        }
        // The records that change after they were copied go one by one too.
        for i in 0..3 {
            shard.set_expiry(&format!("k{i}"), Some(5));
        }
        for changed in 1..=3 {
            assert!(!copy.step(&shard, Duration::ZERO).unwrap());
            assert_eq!((copy.shard.queue.len(), copy.ids.len()), (changed, 3));
        }
    }

    #[test]
    fn a_copy_makes_room_for_expiries_of_the_records_left_only() {
        let mut shard = shard();
        for i in 0..10_000 {
            let key = i.to_string();
            shard.insert(&key, &[]).unwrap();
            shard.set_expiry(&key, Some(5));
        }
        for i in 0..9_000 {
            shard.delete(&i.to_string());
        }
        let copy = shard.begin_copy().expect("worth it");
        copy.finish(&mut shard).unwrap();
        assert_eq!(shard.queue.len(), 1_000);
        let capacity = shard.expires.capacity();
        assert!(capacity <= 1_000 * 9 / 8 + 16, "{capacity}");
    }

    #[test]
    fn a_shard_whose_copy_is_given_up_uses_free_slots_again() {
        let mut shard = with_room();
        let slots = shard.records.len();
        let copy = shard.begin_copy().expect("worth it");
        shard.insert("a", &[]).unwrap();
        assert_eq!(shard.records.len(), slots + 1);
        drop(copy);
        shard.drop_copy();
        shard.insert("b", &[]).unwrap();
        assert_eq!(shard.records.len(), slots + 1);
        assert!(shard.begin_copy().is_some());
    }

    #[test]
    fn a_fifth_of_the_room_is_worth_freeing() {
        assert_eq!(Room::new(1000, 200, 100).worth_freeing(), Some(20_000));
        assert_eq!(Room::new(1000, 199, 100).worth_freeing(), None);
        assert_eq!(Room::new(10, 10, 100).worth_freeing(), None);
        assert_eq!(shard().room().worth_freeing(), None);
    }
}
