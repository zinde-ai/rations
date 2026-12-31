//! Per-shard value dictionaries: each distinct value stored once, with its reference
//! count and record bitmap.
//!
//! - [`TextDict`]: the index of one `Text` field, values in byte-wise order.
//! - [`NumericDict`]: the index of one `Numeric` field, values in numeric order.
//! - [`PlainValues`]: the shared store of unindexed values (reference counts only).
//!
//! Every entry is addressed by a [`ValueId`]. An entry is freed the moment its
//! reference count reaches zero, and its id is reused by the next new value, so a
//! dictionary never holds a value that nothing refers to. Because ids are reused, a
//! `ValueId` is only meaningful while a record still refers to it: after the entry is
//! freed, the same id may name a different value. The slab of entries keeps its peak
//! size (freed slots wait on a free list for reuse) rather than shrinking: the room goes when
//! the whole shard is copied into new dictionaries, which `room` helps to decide.
//!
//! There is no locking here: the shard that owns a dictionary synchronises access.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::ops::{Bound, RangeBounds};
use std::sync::Arc;

use roaring::{MultiOps, RoaringBitmap};

use crate::error::{Error, Result};
use crate::memory::{self, make_room, MemoryEstimate, FEW, PASSED, SAMPLE};
use crate::shard::Room;
use crate::value::{Number, RecordId, ValueId};

/// The ids of the records that hold one value: a single id stored inline, or a
/// [`RoaringBitmap`] once there are two or more. It is never a bitmap while it holds
/// one id.
///
/// A value held by one record is the common case for high-cardinality fields, and a
/// bitmap holding a single id costs about 190 bytes of heap (T020), more than the value
/// itself. A set is never converted to a bitmap while it holds at most one id.
///
/// ```
/// use rations::dict::RecordSet;
///
/// let mut set = RecordSet::new();
/// assert!(set.insert(7));
/// assert!(!set.insert(7));
/// assert!(set.insert(9));
/// assert_eq!(set.iter().collect::<Vec<_>>(), [7, 9]);
/// assert!(set.remove(7));
/// assert_eq!(set.len(), 1);
/// assert!(set.contains(9));
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordSet(Repr);

/// How a [`RecordSet`] is stored. Private so the invariant holds: `One` is exactly one
/// id, and `Many` holds two or more (or none, for the empty set), never exactly one.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Repr {
    /// Exactly one record.
    One(u32),
    /// Two or more records, or none.
    Many(RoaringBitmap),
}

impl Default for RecordSet {
    fn default() -> Self {
        RecordSet::new()
    }
}

impl RecordSet {
    /// An empty set.
    pub fn new() -> Self {
        RecordSet(Repr::Many(RoaringBitmap::new()))
    }

    /// The set holding exactly the ids of `bitmap` (inline if there is one).
    #[cfg(test)]
    pub(crate) fn from_bitmap(bitmap: RoaringBitmap) -> Self {
        if bitmap.len() == 1 {
            if let Some(id) = bitmap.min() {
                return RecordSet(Repr::One(id));
            }
        }
        RecordSet(Repr::Many(bitmap))
    }

    /// The number of records.
    pub fn len(&self) -> u64 {
        match &self.0 {
            Repr::One(_) => 1,
            Repr::Many(bitmap) => bitmap.len(),
        }
    }

    /// Whether the set holds no record.
    pub fn is_empty(&self) -> bool {
        match &self.0 {
            Repr::One(_) => false,
            Repr::Many(bitmap) => bitmap.is_empty(),
        }
    }

    /// Whether `record` is in the set.
    pub fn contains(&self, record: u32) -> bool {
        match &self.0 {
            Repr::One(id) => *id == record,
            Repr::Many(bitmap) => bitmap.contains(record),
        }
    }

    /// Adds `record`; returns whether it was new.
    pub fn insert(&mut self, record: u32) -> bool {
        match &mut self.0 {
            Repr::One(id) if *id == record => false,
            Repr::One(id) => {
                let mut bitmap = RoaringBitmap::new();
                bitmap.insert(*id);
                bitmap.insert(record);
                self.0 = Repr::Many(bitmap);
                true
            }
            Repr::Many(bitmap) if bitmap.is_empty() => {
                self.0 = Repr::One(record);
                true
            }
            Repr::Many(bitmap) => bitmap.insert(record),
        }
    }

    /// Appends `record`, which must be greater than every id in the set (bulk loads add
    /// ids in ascending order). Returns `false`, changing nothing, if it is not.
    pub(crate) fn push(&mut self, record: u32) -> bool {
        match &mut self.0 {
            Repr::One(id) if record > *id => {
                let mut bitmap = RoaringBitmap::new();
                bitmap.insert(*id);
                bitmap.insert(record);
                self.0 = Repr::Many(bitmap);
                true
            }
            Repr::One(_) => false,
            Repr::Many(bitmap) if bitmap.is_empty() => {
                self.0 = Repr::One(record);
                true
            }
            Repr::Many(bitmap) => bitmap.try_push(record).is_ok(),
        }
    }

    /// Removes `record`; returns whether it was there. A bitmap that falls to one id
    /// becomes inline again.
    pub fn remove(&mut self, record: u32) -> bool {
        match &mut self.0 {
            Repr::One(id) if *id == record => {
                *self = RecordSet::new();
                true
            }
            Repr::One(_) => false,
            Repr::Many(bitmap) => {
                let removed = bitmap.remove(record);
                if removed && bitmap.len() == 1 {
                    if let Some(id) = bitmap.min() {
                        self.0 = Repr::One(id);
                    }
                }
                removed
            }
        }
    }

    /// The ids in ascending order.
    pub fn iter(&self) -> impl Iterator<Item = u32> + '_ {
        let (one, many) = match &self.0 {
            Repr::One(id) => (Some(*id), None),
            Repr::Many(bitmap) => (None, Some(bitmap.iter())),
        };
        one.into_iter().chain(many.into_iter().flatten())
    }

    /// Adds every id of the set to `out`.
    pub fn union_into(&self, out: &mut RoaringBitmap) {
        match &self.0 {
            Repr::One(id) => {
                out.insert(*id);
            }
            Repr::Many(bitmap) => *out |= bitmap,
        }
    }

    /// The ids of the set that are also in `other`.
    pub fn intersection(&self, other: &RoaringBitmap) -> RoaringBitmap {
        match &self.0 {
            Repr::One(id) => {
                let mut out = RoaringBitmap::new();
                if other.contains(*id) {
                    out.insert(*id);
                }
                out
            }
            Repr::Many(bitmap) => bitmap & other,
        }
    }

    /// The set as a bitmap: borrowed if it is one already, a one-id copy otherwise.
    pub fn as_bitmap(&self) -> Cow<'_, RoaringBitmap> {
        match &self.0 {
            Repr::One(_) => Cow::Owned(self.to_bitmap()),
            Repr::Many(bitmap) => Cow::Borrowed(bitmap),
        }
    }

    /// About how many bytes the set takes besides itself.
    fn memory(&self) -> usize {
        match &self.0 {
            Repr::One(_) => 0,
            Repr::Many(bitmap) => memory::bitmap(bitmap),
        }
    }

    /// The set as a bitmap (a copy).
    pub fn to_bitmap(&self) -> RoaringBitmap {
        let mut out = RoaringBitmap::new();
        self.union_into(&mut out);
        out
    }
}

/// A read-only view of one entry of an indexed dictionary ([`TextDict`] or
/// [`NumericDict`]), as yielded by their iterators.
#[derive(Debug)]
pub struct EntryRef<'a, V: ?Sized> {
    /// The value, stored once per shard.
    pub value: &'a V,
    /// The entry's id.
    pub id: ValueId,
    /// The reference count: how many records hold this value. Always equal to
    /// `records.len()`, and never zero.
    pub count: u64,
    /// The ids of the records that hold this value.
    pub records: &'a RecordSet,
}

// Written by hand: a derive would require `V: Copy`, which `[u8]` is not.
impl<V: ?Sized> Clone for EntryRef<'_, V> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<V: ?Sized> Copy for EntryRef<'_, V> {}

/// One slot of the slab: the value and a payload that tells how many refer to it (the record
/// set for indexed dictionaries, a bare count for [`PlainValues`]).
#[derive(Debug)]
struct Entry<K, P> {
    value: K,
    payload: P,
}

/// The shared layout: a slab of entries addressed by [`ValueId`], a free list of
/// vacant slots, and an ordered map from value to id.
#[derive(Debug)]
struct Core<K, P> {
    slab: Vec<Option<Entry<K, P>>>,
    free: Vec<u32>,
    by_value: BTreeMap<K, ValueId>,
    /// The dictionary's kind, reported in [`Error::DictionaryFull`].
    kind: &'static str,
    /// Tests only: the most entries allowed, to reach `DictionaryFull` cheaply.
    #[cfg(test)]
    entry_limit: Option<usize>,
}

impl<K: Ord + Clone, P> Core<K, P> {
    fn new(kind: &'static str) -> Self {
        Core {
            slab: Vec::new(),
            free: Vec::new(),
            by_value: BTreeMap::new(),
            kind,
            #[cfg(test)]
            entry_limit: None,
        }
    }

    fn len(&self) -> usize {
        self.by_value.len()
    }

    fn entry(&self, id: ValueId) -> Option<&Entry<K, P>> {
        self.slab.get(usize::try_from(id.0).ok()?)?.as_ref()
    }

    fn entry_mut(&mut self, id: ValueId) -> Option<&mut Entry<K, P>> {
        self.slab.get_mut(usize::try_from(id.0).ok()?)?.as_mut()
    }

    /// Creates a new entry, reusing a freed id if there is one.
    fn insert(&mut self, value: K, payload: P) -> Result<ValueId> {
        #[cfg(test)]
        if self.entry_limit.is_some_and(|limit| self.len() >= limit) {
            return Err(self.full());
        }
        let entry = Entry {
            value: value.clone(),
            payload,
        };
        // Ids on the free list always index a vacant slot; one that does not (which
        // would be a bug) is dropped rather than overwriting a live entry.
        let reused = loop {
            match self.free.pop() {
                None => break None,
                Some(id) => {
                    let index = usize::try_from(id).ok();
                    if let Some(i) = index.filter(|&i| matches!(self.slab.get(i), Some(None))) {
                        break Some((id, i));
                    }
                    debug_assert!(false, "free list holds id {id} that is not vacant");
                }
            }
        };
        let id = match reused {
            Some((id, i)) => {
                if let Some(slot) = self.slab.get_mut(i) {
                    *slot = Some(entry);
                }
                id
            }
            None => {
                let id = u32::try_from(self.slab.len()).map_err(|_| self.full())?;
                let len = self.slab.len() + 1;
                make_room(&mut self.slab, len, 4);
                self.slab.push(Some(entry));
                id
            }
        };
        self.by_value.insert(value, ValueId(id));
        Ok(ValueId(id))
    }

    fn reserve(&mut self, entries: usize) {
        self.slab.reserve_exact(entries);
    }

    fn room(&self) -> Room {
        let bytes = size_of::<Option<Entry<K, P>>>();
        Room::new(self.slab.len(), self.free.len(), bytes)
    }

    fn full(&self) -> Error {
        Error::DictionaryFull(self.kind.to_string())
    }

    /// Frees the entry `id`, making the id available for reuse.
    fn free(&mut self, id: ValueId) {
        let Some(slot) = usize::try_from(id.0)
            .ok()
            .and_then(|i| self.slab.get_mut(i))
        else {
            return;
        };
        if let Some(entry) = slot.take() {
            self.by_value.remove(&entry.value);
            self.free.push(id.0);
        }
    }

    /// At most [`SAMPLE`] entries, from all over the slab. All of them if there are no more, and
    /// never just a handful of many.
    fn sampled(&self) -> Vec<&Entry<K, P>> {
        let mut entries = Vec::new();
        if self.len() > SAMPLE {
            let at = |slot: usize| self.slab.get(slot)?.as_ref();
            entries = memory::sampled(self.slab.len(), self.len(), at);
        }
        if entries.len() < FEW {
            // Few entries, or a slab that is nearly all vacant: go by the values instead, in
            // their order. Of more than `PASSED` values these are the lowest ones.
            let step = self.len().min(PASSED).div_ceil(SAMPLE).max(1);
            let ids = self.by_value.values().take(PASSED).step_by(step);
            entries = ids.filter_map(|&id| self.entry(id)).collect();
        }
        entries
    }

    /// About how much memory the dictionary takes: the payloads are the index, the rest is data.
    /// `value` and `payload` tell the bytes that one takes besides itself; they are asked for the
    /// `entries` of a [sample](Self::sampled) only.
    fn memory_estimate(
        &self,
        entries: &[&Entry<K, P>],
        value: impl Fn(&K) -> usize,
        payload: impl Fn(&P) -> usize,
    ) -> MemoryEstimate {
        let of_all = |bytes: &dyn Fn(&Entry<K, P>) -> usize| {
            let sample = entries.iter().map(|entry| bytes(entry) as f64);
            memory::scaled(sample.collect(), self.len())
        };
        let slots = self.slab.capacity();
        let payload_slots = slots * size_of::<P>();
        let data = memory::list::<Option<Entry<K, P>>>(slots) - payload_slots
            + memory::list::<u32>(self.free.capacity())
            + memory::tree::<K, ValueId>(self.len())
            + of_all(&|entry| value(&entry.value));
        let index = payload_slots + of_all(&|entry| payload(&entry.payload));
        MemoryEstimate::new(data, index)
    }

    /// Checks the layout's own invariants (used by tests).
    #[cfg(test)]
    fn check_layout(&self) {
        let occupied = self.slab.iter().filter(|s| s.is_some()).count();
        assert_eq!(occupied, self.by_value.len(), "slab and map disagree");
        assert_eq!(occupied + self.free.len(), self.slab.len(), "lost slots");
        for (value, &id) in &self.by_value {
            let entry = self.entry(id).expect("map points at a vacant slot");
            assert!(entry.value == *value, "map points at the wrong entry");
        }
    }
}

impl<K: Ord + Clone> Core<K, RecordSet> {
    /// Builds a core from entries in strictly ascending value order, each with a
    /// non-empty set. Ids are assigned `0, 1, …` in value order. Fails with
    /// [`Error::DictionaryFull`] if there are more than 2³² entries.
    fn from_sorted(
        kind: &'static str,
        entries: impl IntoIterator<Item = (K, RecordSet)>,
    ) -> Result<Self> {
        let mut core = Core::new(kind);
        let mut ids = Vec::new();
        let entries = entries.into_iter();
        core.slab.reserve_exact(entries.size_hint().0);
        for (value, records) in entries {
            let id = ValueId(u32::try_from(core.slab.len()).map_err(|_| core.full())?);
            ids.push((value.clone(), id));
            core.slab.push(Some(Entry {
                value,
                payload: records,
            }));
        }
        // Already sorted, so collecting builds the map in bulk.
        core.by_value = ids.into_iter().collect();
        Ok(core)
    }

    /// Adds `record` to the entry `id`. Adding a record that is already there changes
    /// nothing.
    fn add_record(&mut self, id: ValueId, record: RecordId) {
        if let Some(entry) = self.entry_mut(id) {
            entry.payload.insert(record.0);
        }
    }

    /// Removes `record` from the entry `id`, freeing the entry with its last record.
    /// Returns `false` (and changes nothing) if the entry does not exist or does
    /// not hold `record`.
    fn remove_record(&mut self, id: ValueId, record: RecordId) -> bool {
        let Some(entry) = self.entry_mut(id) else {
            return false;
        };
        if !entry.payload.remove(record.0) {
            return false;
        }
        if entry.payload.is_empty() {
            self.free(id);
        }
        true
    }

    fn entry_ref<'a, V: ?Sized>(
        &'a self,
        id: ValueId,
        view: impl FnOnce(&'a K) -> &'a V,
    ) -> Option<EntryRef<'a, V>> {
        let entry = self.entry(id)?;
        Some(EntryRef {
            value: view(&entry.value),
            id,
            count: entry.payload.len(),
            records: &entry.payload,
        })
    }

    #[cfg(test)]
    fn check_counts(&self) {
        self.check_layout();
        for entry in self.slab.iter().flatten() {
            assert!(!entry.payload.is_empty(), "entry with no record exists");
        }
    }
}

/// The index of one `Text` field in one shard: each distinct value once, in byte-wise
/// order, with its reference count and the set of the records that hold it.
///
/// ```
/// use rations::dict::TextDict;
/// use rations::RecordId;
///
/// let mut dict = TextDict::new();
/// let red = dict.add(b"red", RecordId(1))?;
/// assert_eq!(dict.add(b"red", RecordId(2))?, red); // stored once, shared
/// dict.add(b"blue", RecordId(3))?;
///
/// assert_eq!(dict.get(red), Some(&b"red"[..]));
/// assert_eq!(dict.count(red), Some(2));
/// let order: Vec<&[u8]> = dict.iter().map(|e| e.value).collect();
/// assert_eq!(order, [&b"blue"[..], &b"red"[..]]);
///
/// assert!(dict.remove(red, RecordId(1)));
/// assert!(dict.remove(red, RecordId(2))); // count reaches 0: entry freed
/// assert_eq!(dict.get(red), None);
/// assert!(dict.bitmap(b"red").is_none());
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Debug)]
pub struct TextDict {
    core: Core<Arc<[u8]>, RecordSet>,
}

impl TextDict {
    /// Tests only: allow at most `limit` entries (`None`: no limit); adding a new
    /// value beyond it fails with `DictionaryFull`, as when the id space is used up.
    #[cfg(test)]
    pub(crate) fn set_entry_limit(&mut self, limit: Option<usize>) {
        self.core.entry_limit = limit;
    }

    /// An empty dictionary.
    pub fn new() -> Self {
        TextDict {
            core: Core::new("text"),
        }
    }

    /// Builds a dictionary in one pass from `(value, records)` entries given in
    /// strictly ascending byte-wise order, each set non-empty (the bulk-load fast
    /// path). Fails with [`Error::DictionaryFull`] beyond 2³² entries.
    pub(crate) fn from_sorted(
        entries: impl IntoIterator<Item = (Arc<[u8]>, RecordSet)>,
    ) -> Result<Self> {
        Ok(TextDict {
            core: Core::from_sorted("text", entries)?,
        })
    }

    /// Records that `record` holds `value` and returns the value's id. Creates the
    /// entry if the value is new (reusing a freed id if there is one). Adding a
    /// record the entry already holds changes nothing.
    ///
    /// Fails with [`Error::DictionaryFull`] only if the dictionary already holds
    /// 2³² entries.
    pub fn add(&mut self, value: &[u8], record: RecordId) -> Result<ValueId> {
        let id = match self.core.by_value.get(value) {
            Some(&id) => id,
            None => self.core.insert(Arc::from(value), RecordSet::new())?,
        };
        self.core.add_record(id, record);
        Ok(id)
    }

    /// Records that `record` no longer holds the value `id`. The entry is freed the
    /// moment its count reaches zero. Returns `false`, changing nothing, if there is
    /// no entry `id` or it does not hold `record`.
    pub fn remove(&mut self, id: ValueId, record: RecordId) -> bool {
        self.core.remove_record(id, record)
    }

    /// The value of entry `id`, or `None` if there is no such entry.
    pub fn get(&self, id: ValueId) -> Option<&[u8]> {
        self.core.entry(id).map(|e| &*e.value)
    }

    /// The reference count of entry `id`, or `None` if there is no such entry.
    pub fn count(&self, id: ValueId) -> Option<u64> {
        self.core.entry(id).map(|e| e.payload.len())
    }

    /// The set of the records that hold the value `id`, or `None` if there is no such entry.
    pub(crate) fn records(&self, id: ValueId) -> Option<&RecordSet> {
        self.core.entry(id).map(|e| &e.payload)
    }

    /// The id of `value`, or `None` if no record holds it.
    pub fn id(&self, value: &[u8]) -> Option<ValueId> {
        self.core.by_value.get(value).copied()
    }

    /// The set of the records that hold `value`, or `None` if no record holds it.
    pub fn bitmap(&self, value: &[u8]) -> Option<&RecordSet> {
        let id = self.id(value)?;
        self.core.entry(id).map(|e| &e.payload)
    }

    /// All entries in byte-wise order of their values.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = EntryRef<'_, [u8]>> + '_ {
        self.core
            .by_value
            .values()
            .filter_map(|&id| self.core.entry_ref(id, |v| &**v))
    }

    /// The entries from `value` on (all of them for `None`), in byte-wise order.
    pub(crate) fn starting_at(
        &self,
        value: Option<&[u8]>,
    ) -> impl DoubleEndedIterator<Item = EntryRef<'_, [u8]>> + '_ {
        let start = value.map_or(Bound::Unbounded, Bound::Included);
        self.core
            .by_value
            .range::<[u8], _>((start, Bound::Unbounded))
            .filter_map(|(_, &id)| self.core.entry_ref(id, |v| &**v))
    }

    /// The entries up to and including `value` (all of them for `None`), in byte-wise order.
    pub(crate) fn up_to(
        &self,
        value: Option<&[u8]>,
    ) -> impl DoubleEndedIterator<Item = EntryRef<'_, [u8]>> + '_ {
        let end = value.map_or(Bound::Unbounded, Bound::Included);
        self.core
            .by_value
            .range::<[u8], _>((Bound::Unbounded, end))
            .filter_map(|(_, &id)| self.core.entry_ref(id, |v| &**v))
    }

    /// The entries whose value starts with `prefix`, in byte-wise order (all of them for an
    /// empty prefix).
    pub fn with_prefix<'a: 'p, 'p>(
        &'a self,
        prefix: &'p [u8],
    ) -> impl Iterator<Item = EntryRef<'a, [u8]>> + 'p {
        self.core
            .by_value
            .range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded))
            .take_while(move |(value, _)| value.starts_with(prefix))
            .filter_map(|(_, &id)| self.core.entry_ref(id, |v| &**v))
    }

    /// Makes room for `entries` more entries.
    pub(crate) fn reserve(&mut self, entries: usize) {
        self.core.reserve(entries);
    }

    /// The bytes of its slots.
    pub(crate) fn room(&self) -> Room {
        self.core.room()
    }

    /// The number of entries (distinct values).
    pub fn len(&self) -> usize {
        self.core.len()
    }

    /// Whether the dictionary has no entries.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// About how much memory the values (data) and their record sets (index) take.
    pub(crate) fn memory_estimate(&self) -> MemoryEstimate {
        self.core.memory_estimate(
            &self.core.sampled(),
            |value| memory::shared(value.len()),
            RecordSet::memory,
        )
    }
}

impl Default for TextDict {
    fn default() -> Self {
        TextDict::new()
    }
}

/// The index of one `Numeric` field in one shard: each distinct number once, in
/// numeric order, with its reference count and the set of the records that hold it.
///
/// ```
/// use rations::dict::NumericDict;
/// use rations::{Number, RecordId};
///
/// let mut dict = NumericDict::new();
/// for (i, n) in [10.0, 9.0, 2.5, 10.0].into_iter().enumerate() {
///     dict.add(Number::new(n)?, RecordId(i as u32))?;
/// }
/// let order: Vec<f64> = dict.iter().map(|e| e.value.get()).collect();
/// assert_eq!(order, [2.5, 9.0, 10.0]); // 9 before 10
///
/// let low: Vec<f64> = dict.range(..Number::new(10.0)?).map(|e| e.value.get()).collect();
/// assert_eq!(low, [2.5, 9.0]);
///
/// let ids = dict.range_records(..Number::new(10.0)?);
/// assert_eq!(ids.iter().collect::<Vec<u32>>(), [1, 2]);
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Debug)]
pub struct NumericDict {
    core: Core<Number, RecordSet>,
    /// Range buckets: present only while the dictionary holds at least
    /// [`BUCKET_BUILD_AT`] distinct values (dropped again below half of that).
    /// (Boxed: the buckets are large and most dictionaries have none.)
    buckets: Option<Box<Buckets>>,
    /// Distinct values at which buckets are built; [`BUCKET_BUILD_AT`] except in tests.
    build_at: usize,
    /// Aimed-for distinct values per finest bucket; [`VALUES_PER_BUCKET`] except in tests.
    per_bucket: usize,
    /// A build or rebuild of the buckets in progress, advanced a little by every write
    /// (see [`Build`]). The kept `buckets` keep serving ranges until it is done.
    building: Option<Box<Build>>,
    /// Entries one step of the build looks at; [`BUILD_STEP_VALUES`] except in tests.
    step_values: usize,
    /// Whether the buckets stay as they are, whatever the number of values: see
    /// [`NumericDict::begin_copy`].
    keeps_buckets: bool,
}

/// Number of levels of range buckets: each level's buckets are 16 times as wide as the
/// one below.
const LEVELS: usize = 3;

/// The finest bucket width is chosen from the data between these two shifts (see
/// [`NumericDict::choose_shift`]). At least 32 so a bucket id fits a `u32`; at most 52 so
/// the coarsest level (`shift + 8`) still has the sign and exponent bits left.
const MIN_SHIFT: u32 = 32;
const MAX_SHIFT: u32 = 52;

/// A numeric dictionary builds its range buckets once it holds this many distinct values
///, rebuilds them when it has grown to four times the size they were built
/// at, and drops them below half of the build size.
const BUCKET_BUILD_AT: usize = 4096;

/// The aim for the finest buckets: this many distinct values per non-empty bucket on
/// average. Fewer would make buckets about as numerous (and as costly in memory) as the
/// values themselves; more leaves more per-value merging at the two ends of a range.
const VALUES_PER_BUCKET: usize = 64;

/// Entries one step of a bucket build looks at (at most; see [`BUILD_STEP_HOLDS`]). Every
/// write does one step, so a write pays a bounded, small part of the build.
const BUILD_STEP_VALUES: usize = 64;

/// A step of a bucket build also stops once it has taken in this many `(value, record)`
/// holds, so that entries with huge record sets do not make one write slow.
const BUILD_STEP_HOLDS: u64 = 4096;

/// How many finest-bucket widths [`MIN_SHIFT`]`..=`[`MAX_SHIFT`] there are.
const SHIFTS: usize = (MAX_SHIFT - MIN_SHIFT + 1) as usize;

/// A build of range buckets spread over many writes, in two passes over
/// the entries in value order. Each pass remembers the last entry it handled (its cursor)
/// and every write continues after it, so nothing runs in the background and no write
/// does more than a small step.
#[derive(Debug)]
enum Build {
    /// Pass 1: counts, for every candidate width, how many finest buckets the values
    /// seen so far fall into, to choose the width as [`NumericDict::choose_shift`]
    /// describes. Writes made meanwhile need no care: the width only decides speed and
    /// memory, never the result.
    Measuring {
        /// The last value handled.
        cursor: Option<Number>,
        /// The order key of the last value handled.
        prev: Option<u64>,
        /// Values handled.
        seen: usize,
        /// Per shift from [`MIN_SHIFT`]: the number of distinct bucket ids among the keys seen.
        buckets: [usize; SHIFTS],
    },
    /// Pass 2: fills `buckets` with the entries up to `cursor`. Writes that touch a
    /// value up to the cursor update `buckets` as well, so it is always exactly right for
    /// the values up to the cursor; later values are added when the pass reaches them.
    Filling {
        /// The last value handled; `None` before the first step.
        cursor: Option<Number>,
        /// The buckets under construction.
        buckets: Buckets,
    },
}

/// The order-preserving integer key of `value`: sign, exponent and mantissa bits, so a
/// larger number never has a smaller key.
fn order_key(value: Number) -> u64 {
    let bits = value.get().to_bits();
    if bits >> 63 == 1 {
        !bits
    } else {
        bits | (1 << 63)
    }
}

/// The range buckets of a [`NumericDict`]: for each bucket, the records holding a value in it.
///
/// A finest bucket is every number whose order key agrees above the low `shift` bits (the
/// same sign, exponent and top mantissa bits). There are [`LEVELS`] levels; level `l`
/// merges the finest buckets that share all but their low `4 * l` id bits. A range is
/// covered by whole buckets from the coarsest level that fits, the way a number range is
/// split into aligned blocks, so both clustered data (timestamps) and spread-out data get
/// few bitmaps to merge.
///
/// A record normally holds one value, but while a record is overwritten the shard adds
/// the new value before it releases the old one (so a failed write can be undone), and
/// both may lie in one bucket. `extra` counts such surplus holds, so releasing one value
/// does not drop the record from the bucket while another value in it still holds it.
#[derive(Debug, PartialEq)]
struct Buckets {
    /// Low key bits dropped to get a finest bucket id.
    shift: u32,
    /// Number of distinct values when the buckets were built.
    built_at: usize,
    levels: [BTreeMap<u32, RoaringBitmap>; LEVELS],
    /// Per level: `(bucket, record)` to the number of values beyond the first that hold
    /// the record.
    extra: [HashMap<(u32, u32), u32>; LEVELS],
}

impl Buckets {
    fn new(shift: u32, built_at: usize) -> Self {
        Buckets {
            shift,
            built_at,
            levels: Default::default(),
            extra: Default::default(),
        }
    }

    /// The finest bucket id of `value`.
    fn fine_of(&self, value: Number) -> u32 {
        // `shift >= MIN_SHIFT`, so at most 32 bits remain and the cast cannot truncate.
        (order_key(value) >> self.shift) as u32
    }

    /// The largest finest bucket id.
    fn max_id(&self) -> u32 {
        (u64::MAX >> self.shift) as u32
    }

    /// The id at `level` of the finest bucket `fine`.
    fn id_at(fine: u32, level: usize) -> u32 {
        fine >> (4 * level)
    }

    /// Records that `record` holds a value in the finest bucket `fine`.
    fn add(&mut self, fine: u32, record: u32) {
        for level in 0..LEVELS {
            let id = Self::id_at(fine, level);
            if !self.levels[level].entry(id).or_default().insert(record) {
                *self.extra[level].entry((id, record)).or_default() += 1;
            }
        }
    }

    /// Records that `record` no longer holds one of the values in the finest bucket `fine`.
    fn remove(&mut self, fine: u32, record: u32) {
        for level in 0..LEVELS {
            let id = Self::id_at(fine, level);
            if let Some(extra) = self.extra[level].get_mut(&(id, record)) {
                // Another value in this bucket still holds the record.
                *extra -= 1;
                if *extra == 0 {
                    self.extra[level].remove(&(id, record));
                }
            } else if let Some(bitmap) = self.levels[level].get_mut(&id) {
                bitmap.remove(record);
                if bitmap.is_empty() {
                    self.levels[level].remove(&id);
                }
            }
        }
    }

    /// Records that every record of `records` holds a value in the finest bucket `fine`.
    fn add_set(&mut self, fine: u32, records: &RecordSet) {
        let mut added = RoaringBitmap::new();
        records.union_into(&mut added);
        for level in 0..LEVELS {
            let id = Self::id_at(fine, level);
            let bucket = self.levels[level].entry(id).or_default();
            // Records the bucket holds already are held a second time.
            for record in (&*bucket & &added).iter() {
                *self.extra[level].entry((id, record)).or_default() += 1;
            }
            *bucket |= &added;
        }
    }

    /// About how many bytes the buckets take, from the `sampled` ones of the `all` values of the
    /// dictionary.
    ///
    /// Bucket ids are spread as unevenly as the values are, so a sample of ids would meet a few
    /// buckets only. Instead each sampled value stands for its part of the bucket it is in: the
    /// parts of all values add up to all buckets, however the values are spread. Values for which
    /// `is_in` is false are not in the buckets yet and have no part.
    fn memory(
        &self,
        sampled: &[&Entry<Number, RecordSet>],
        all: usize,
        is_in: impl Fn(Number) -> bool,
    ) -> usize {
        let part = |entry: &&Entry<Number, RecordSet>| {
            if !is_in(entry.value) {
                return 0.0;
            }
            let fine = self.fine_of(entry.value);
            let levels = self
                .levels
                .iter()
                .enumerate()
                .filter_map(|(level, buckets)| {
                    let bucket = buckets.get(&Self::id_at(fine, level))?;
                    let bytes = memory::bitmap(bucket) as f64;
                    Some(bytes * entry.payload.len() as f64 / bucket.len().max(1) as f64)
                });
            levels.sum()
        };
        let trees = self.levels.iter().map(|buckets| buckets.len());
        let extra = self.extra.iter().map(|extra| extra.capacity());
        size_of::<Self>()
            + memory::scaled(sampled.iter().map(part).collect(), all)
            + trees.map(memory::tree::<u32, RoaringBitmap>).sum::<usize>()
            + extra.map(memory::table::<((u32, u32), u32)>).sum::<usize>()
    }

    /// Adds to `out` the records of the finest buckets `lo..=hi` (empty if `lo > hi`),
    /// using the coarsest buckets that lie fully inside.
    fn union_into(
        &self,
        lo: i64,
        hi: i64,
        out: &mut RoaringBitmap,
        deadline: crate::deadline::Deadline,
    ) -> crate::Result<()> {
        let (mut lo, mut hi) = (lo, hi);
        for (level, buckets) in self.levels.iter().enumerate() {
            if lo > hi {
                return Ok(());
            }
            let take = |id: i64, out: &mut RoaringBitmap| {
                if let Some(bitmap) = u32::try_from(id).ok().and_then(|i| buckets.get(&i)) {
                    *out |= bitmap;
                }
            };
            if level + 1 == LEVELS {
                // `lo..=hi` is non-empty; ids outside the `u32` range do not exist, so clamping is exact.
                let id =
                    |n: i64| u32::try_from(n.clamp(0, i64::from(u32::MAX))).unwrap_or(u32::MAX);
                let (lo, hi) = (id(lo), id(hi));
                for (i, (_, bitmap)) in buckets.range(lo..=hi).enumerate() {
                    deadline.at(i)?;
                    *out |= bitmap;
                }
                return Ok(());
            }
            deadline.check()?;
            // Peel the ragged ends that a bucket one level up would overshoot.
            while lo <= hi && lo % 16 != 0 {
                take(lo, out);
                lo += 1;
            }
            while lo <= hi && hi % 16 != 15 {
                take(hi, out);
                hi -= 1;
            }
            if lo > hi {
                return Ok(());
            }
            lo /= 16;
            hi = (hi + 1) / 16 - 1;
        }
        Ok(())
    }
}

impl NumericDict {
    /// An empty dictionary.
    pub fn new() -> Self {
        NumericDict {
            core: Core::new("numeric"),
            buckets: None,
            build_at: BUCKET_BUILD_AT,
            per_bucket: VALUES_PER_BUCKET,
            building: None,
            step_values: BUILD_STEP_VALUES,
            keeps_buckets: false,
        }
    }

    /// Builds a dictionary in one pass from `(value, records)` entries given in
    /// strictly ascending numeric order, each set non-empty (the bulk-load fast
    /// path). Fails with [`Error::DictionaryFull`] beyond 2³² entries.
    pub(crate) fn from_sorted(
        entries: impl IntoIterator<Item = (Number, RecordSet)>,
    ) -> Result<Self> {
        let mut dict = NumericDict {
            core: Core::from_sorted("numeric", entries)?,
            buckets: None,
            build_at: BUCKET_BUILD_AT,
            per_bucket: VALUES_PER_BUCKET,
            building: None,
            step_values: BUILD_STEP_VALUES,
            keeps_buckets: false,
        };
        // A load is not a write: build in one go (the dictionary is not shared yet).
        dict.finish_build();
        Ok(dict)
    }

    /// Starts building or rebuilding the range buckets, or drops them, when the number of
    /// distinct values crossed a threshold. The build itself is done in small steps by
    /// [`NumericDict::step_build`]. Buckets are kept exact by `add` and `remove` in between.
    fn sync_buckets(&mut self) {
        if self.keeps_buckets {
            return;
        }
        let len = self.core.len();
        if len < self.build_at / 2 {
            self.buckets = None;
            self.building = None;
            return;
        }
        if self.building.is_some() {
            return;
        }
        let due = match &self.buckets {
            None => len >= self.build_at,
            // Grown a lot since the build: buckets now hold too many values each.
            Some(b) => len >= b.built_at.saturating_mul(4),
        };
        if due {
            self.building = Some(Box::new(Build::Measuring {
                cursor: None,
                prev: None,
                seen: 0,
                buckets: [0; SHIFTS],
            }));
        }
    }

    /// Makes this empty dictionary ready to take the records of `from`: it has empty buckets of the
    /// same width from the start, if `from` has any. To build them on the way would cost many times
    /// what the records do. They stay until [`end_copy`](Self::end_copy).
    pub(crate) fn begin_copy(&mut self, from: &NumericDict) {
        self.keeps_buckets = true;
        let buckets = from.buckets.as_deref();
        self.buckets = buckets.map(|b| Box::new(Buckets::new(b.shift, b.built_at)));
    }

    /// The copy has all records: drops the buckets if it has too few values, and lets writes build
    /// them if `from` had none yet.
    pub(crate) fn end_copy(&mut self) {
        self.keeps_buckets = false;
        self.sync_buckets();
    }

    /// Runs the build to its end now (loads, and tests).
    fn finish_build(&mut self) {
        self.sync_buckets();
        while self.building.is_some() {
            self.step_build();
        }
    }

    /// Advances the build in progress by one bounded step: at most
    /// [`NumericDict::step_values`] entries, and about [`BUILD_STEP_HOLDS`] holds.
    ///
    /// The finest bucket width is the smallest shift in [`MIN_SHIFT`]`..=`[`MAX_SHIFT`]
    /// whose buckets hold at least [`NumericDict::per_bucket`] distinct values each on
    /// average (the largest shift if none does), found in pass 1 from per-shift counts.
    fn step_build(&mut self) {
        let Some(mut build) = self.building.take() else {
            return;
        };
        let (Build::Measuring { cursor, .. } | Build::Filling { cursor, .. }) = &*build;
        let cursor = *cursor;
        let from = cursor.map_or(Bound::Unbounded, Bound::Excluded);
        let mut taken = 0usize;
        let mut holds = 0u64;
        let mut last = cursor;
        for (&value, &id) in self.core.by_value.range((from, Bound::Unbounded)) {
            if taken >= self.step_values || holds >= BUILD_STEP_HOLDS {
                break;
            }
            taken += 1;
            let key = order_key(value);
            match &mut *build {
                Build::Measuring {
                    prev,
                    seen,
                    buckets,
                    ..
                } => {
                    *seen += 1;
                    for (count, shift) in buckets.iter_mut().zip(MIN_SHIFT..) {
                        if prev.is_none_or(|p| p >> shift != key >> shift) {
                            *count += 1;
                        }
                    }
                    *prev = Some(key);
                    holds += 1;
                }
                Build::Filling { buckets, .. } => {
                    if let Some(entry) = self.core.entry(id) {
                        holds += entry.payload.len();
                        buckets.add_set((key >> buckets.shift) as u32, &entry.payload);
                    }
                }
            }
            last = Some(value);
        }
        // Fewer entries than a full step means the pass reached the end.
        let exhausted = taken < self.step_values && holds < BUILD_STEP_HOLDS;
        match *build {
            Build::Measuring {
                ref mut cursor,
                seen,
                buckets,
                ..
            } => {
                *cursor = last;
                if !exhausted {
                    self.building = Some(build);
                } else if seen > 0 {
                    let at = buckets
                        .iter()
                        .position(|&n| seen >= n.saturating_mul(self.per_bucket));
                    let shift = MIN_SHIFT + at.map_or(SHIFTS as u32 - 1, |i| i as u32);
                    self.building = Some(Box::new(Build::Filling {
                        cursor: None,
                        buckets: Buckets::new(shift, 0),
                    }));
                }
            }
            Build::Filling {
                ref mut cursor,
                buckets: ref mut new,
            } => {
                *cursor = last;
                if exhausted {
                    let mut done = std::mem::replace(new, Buckets::new(MIN_SHIFT, 0));
                    done.built_at = self.core.len();
                    self.buckets = Some(Box::new(done));
                } else {
                    self.building = Some(build);
                }
            }
        }
    }

    /// Tests only: build buckets from `build_at` distinct values, aiming at `per_bucket`
    /// values per finest bucket, instead of the defaults.
    #[cfg(test)]
    fn with_buckets(build_at: usize, per_bucket: usize) -> Self {
        NumericDict {
            build_at,
            per_bucket,
            ..NumericDict::new()
        }
    }

    /// Tests only: look at `step_values` entries per build step instead of the default.
    #[cfg(test)]
    fn with_step(mut self, step_values: usize) -> Self {
        self.step_values = step_values;
        self
    }

    /// About how much memory the values (data), and their record sets and range buckets
    /// (index) take.
    pub(crate) fn memory_estimate(&self) -> MemoryEstimate {
        let (sampled, all) = (self.core.sampled(), self.len());
        let mut estimate = self
            .core
            .memory_estimate(&sampled, |_| 0, RecordSet::memory);
        if let Some(kept) = self.buckets.as_deref() {
            estimate += MemoryEstimate::new(0, kept.memory(&sampled, all, |_| true));
        }
        if let Some(Build::Filling { cursor, buckets }) = self.building.as_deref() {
            let is_in = |value| cursor.is_some_and(|cursor| value <= cursor);
            estimate += MemoryEstimate::new(0, buckets.memory(&sampled, all, is_in));
        }
        estimate
    }

    /// Whether range buckets are currently kept (tests only).
    #[cfg(test)]
    fn has_buckets(&self) -> bool {
        self.buckets.is_some()
    }

    /// Records that `record` holds `value` and returns the value's id. Creates the
    /// entry if the value is new (reusing a freed id if there is one). Adding a
    /// record the entry already holds changes nothing.
    ///
    /// Fails with [`Error::DictionaryFull`] only if the dictionary already holds
    /// 2³² entries.
    pub fn add(&mut self, value: Number, record: RecordId) -> Result<ValueId> {
        let id = match self.core.by_value.get(&value) {
            Some(&id) => id,
            None => {
                let id = self.core.insert(value, RecordSet::new())?;
                self.sync_buckets();
                id
            }
        };
        let held = self
            .core
            .entry(id)
            .is_some_and(|e| e.payload.contains(record.0));
        self.core.add_record(id, record);
        if !held {
            if let Some(buckets) = &mut self.buckets {
                let fine = buckets.fine_of(value);
                buckets.add(fine, record.0);
            }
            if let Some(Build::Filling { cursor, buckets }) = self.building.as_deref_mut() {
                if cursor.is_some_and(|c| value <= c) {
                    let fine = buckets.fine_of(value);
                    buckets.add(fine, record.0);
                }
            }
        }
        self.step_build();
        Ok(id)
    }

    /// Records that `record` no longer holds the value `id`. The entry is freed the
    /// moment its count reaches zero. Returns `false`, changing nothing, if there is
    /// no entry `id` or it does not hold `record`.
    pub fn remove(&mut self, id: ValueId, record: RecordId) -> bool {
        let Some(value) = self.get(id) else {
            return false;
        };
        if !self.core.remove_record(id, record) {
            return false;
        }
        if let Some(buckets) = &mut self.buckets {
            let fine = buckets.fine_of(value);
            buckets.remove(fine, record.0);
        }
        if let Some(Build::Filling { cursor, buckets }) = self.building.as_deref_mut() {
            if cursor.is_some_and(|c| value <= c) {
                let fine = buckets.fine_of(value);
                buckets.remove(fine, record.0);
            }
        }
        self.sync_buckets();
        self.step_build();
        true
    }

    /// The value of entry `id`, or `None` if there is no such entry.
    pub fn get(&self, id: ValueId) -> Option<Number> {
        self.core.entry(id).map(|e| e.value)
    }

    /// The reference count of entry `id`, or `None` if there is no such entry.
    pub fn count(&self, id: ValueId) -> Option<u64> {
        self.core.entry(id).map(|e| e.payload.len())
    }

    /// The id of `value`, or `None` if no record holds it.
    pub fn id(&self, value: Number) -> Option<ValueId> {
        self.core.by_value.get(&value).copied()
    }

    /// The set of the records that hold `value`, or `None` if no record holds it.
    pub fn bitmap(&self, value: Number) -> Option<&RecordSet> {
        let id = self.id(value)?;
        self.core.entry(id).map(|e| &e.payload)
    }

    /// All entries in ascending numeric order.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = EntryRef<'_, Number>> + '_ {
        self.core
            .by_value
            .values()
            .filter_map(|&id| self.core.entry_ref(id, |v| v))
    }

    /// The entries whose values lie in `range`, in ascending numeric order. An empty
    /// or inverted range (such as `10..5`) yields nothing.
    pub fn range<R: RangeBounds<Number>>(
        &self,
        range: R,
    ) -> impl DoubleEndedIterator<Item = EntryRef<'_, Number>> + '_ {
        let bounds = (range.start_bound().cloned(), range.end_bound().cloned());
        // `BTreeMap::range` panics on an inverted range; such a range is just empty.
        let entries = if is_valid_range(&bounds) {
            Some(self.core.by_value.range(bounds))
        } else {
            None
        };
        entries
            .into_iter()
            .flatten()
            .filter_map(|(_, &id)| self.core.entry_ref(id, |v| v))
    }

    /// The ids of the records whose value lies in `range` (the union of the bitmaps of
    /// [`NumericDict::range`]). An empty or inverted range yields an empty bitmap.
    ///
    /// On a dictionary with range buckets the
    /// buckets lying fully inside the range are merged whole (the coarsest that fit) and
    /// only the entries of the two end buckets one by one; the result is the same as the
    /// unbucketed path.
    pub fn range_records<R: RangeBounds<Number>>(&self, range: R) -> RoaringBitmap {
        self.range_records_until(range, crate::deadline::Deadline::default())
            .unwrap_or_default()
    }

    pub(crate) fn range_records_until<R: RangeBounds<Number>>(
        &self,
        range: R,
        deadline: crate::deadline::Deadline,
    ) -> crate::Result<RoaringBitmap> {
        deadline.check()?;
        let bounds = (range.start_bound().cloned(), range.end_bound().cloned());
        if !is_valid_range(&bounds) {
            return Ok(RoaringBitmap::new());
        }
        let Some(buckets) = &self.buckets else {
            return self.union_entries_until(bounds, deadline);
        };
        let first = match bounds.0 {
            Bound::Included(v) | Bound::Excluded(v) => Some(buckets.fine_of(v)),
            Bound::Unbounded => None,
        };
        let last = match bounds.1 {
            Bound::Included(v) | Bound::Excluded(v) => Some(buckets.fine_of(v)),
            Bound::Unbounded => None,
        };
        if first.zip(last).is_some_and(|(f, l)| f >= l) {
            // Both ends in one bucket: nothing to merge whole.
            return self.union_entries_until(bounds, deadline);
        }
        let mut matches = RoaringBitmap::new();
        // Entries of the first bucket at or after the start, and of the last bucket
        // before the end; a missing bound means that side has no partial bucket.
        if let Some(f) = first {
            for (i, (value, &id)) in self
                .core
                .by_value
                .range((bounds.0, Bound::Unbounded))
                .enumerate()
            {
                deadline.at(i)?;
                if buckets.fine_of(*value) != f {
                    break;
                }
                if let Some(entry) = self.core.entry(id) {
                    entry.payload.union_into(&mut matches);
                }
            }
        }
        if let Some(l) = last {
            for (i, (value, &id)) in self
                .core
                .by_value
                .range((Bound::Unbounded, bounds.1))
                .rev()
                .enumerate()
            {
                deadline.at(i)?;
                if buckets.fine_of(*value) != l {
                    break;
                }
                if let Some(entry) = self.core.entry(id) {
                    entry.payload.union_into(&mut matches);
                }
            }
        }
        // The buckets strictly between the two end buckets are whole.
        let lo = first.map_or(0, |f| i64::from(f) + 1);
        let hi = last.map_or(i64::from(buckets.max_id()), |l| i64::from(l) - 1);
        buckets.union_into(lo, hi, &mut matches, deadline)?;
        deadline.check()?;
        Ok(matches)
    }

    fn union_entries_until(
        &self,
        bounds: (Bound<Number>, Bound<Number>),
        deadline: crate::deadline::Deadline,
    ) -> crate::Result<RoaringBitmap> {
        if !deadline.limited() {
            return Ok(self.union_entries(bounds));
        }
        // Keep the multiway union bounded while walking a large range.
        let mut entries = self.range(bounds).peekable();
        let mut result = RoaringBitmap::new();
        while entries.peek().is_some() {
            deadline.check()?;
            let mut many = Vec::new();
            for entry in entries.by_ref().take(4096) {
                match &entry.records.0 {
                    Repr::One(id) => {
                        result.insert(*id);
                    }
                    Repr::Many(bitmap) => many.push(bitmap),
                }
            }
            result |= many.into_iter().union();
        }
        deadline.check()?;
        Ok(result)
    }

    /// The union of the record sets for the individual values in `bounds`.
    fn union_entries(&self, bounds: (Bound<Number>, Bound<Number>)) -> RoaringBitmap {
        // A multiway union combines overlapping containers before normalizing them.
        // Keep inline record ids inline until they enter the result bitmap.
        let mut singles = RoaringBitmap::new();
        let mut many = self
            .range(bounds)
            .filter_map(|entry| match &entry.records.0 {
                Repr::One(id) => {
                    singles.insert(*id);
                    None
                }
                Repr::Many(bitmap) => Some(bitmap),
            });
        // Pairwise union avoids the multiway setup cost for narrow ranges.
        let first = many.next();
        let second = many.next();
        let mut matches = match (first, second, many.next()) {
            (Some(a), Some(b), Some(c)) => [a, b, c].into_iter().chain(many).union(),
            _ => {
                for bitmap in first.into_iter().chain(second) {
                    singles |= bitmap;
                }
                return singles;
            }
        };
        if !singles.is_empty() {
            matches |= singles;
        }
        matches
    }

    /// Makes room for `entries` more entries.
    pub(crate) fn reserve(&mut self, entries: usize) {
        self.core.reserve(entries);
    }

    /// The bytes of its slots.
    pub(crate) fn room(&self) -> Room {
        self.core.room()
    }

    /// The number of entries (distinct values).
    pub fn len(&self) -> usize {
        self.core.len()
    }

    /// Whether the dictionary has no entries.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Default for NumericDict {
    fn default() -> Self {
        NumericDict::new()
    }
}

/// Whether `BTreeMap::range` accepts these bounds without panicking: it panics if the
/// start is after the end, or if they are equal and both excluded.
fn is_valid_range(bounds: &(Bound<Number>, Bound<Number>)) -> bool {
    match bounds {
        (Bound::Included(s), Bound::Included(e)) => s <= e,
        (Bound::Included(s), Bound::Excluded(e)) | (Bound::Excluded(s), Bound::Included(e)) => {
            s <= e
        }
        (Bound::Excluded(s), Bound::Excluded(e)) => s < e,
        _ => true,
    }
}

/// The shared store of a shard's unindexed values: each distinct value once, with a
/// reference count and no bitmap (unindexed fields cannot be filtered on).
///
/// Every reference counts, so a record that holds the same value in two fields
/// adds it twice and removes it twice.
///
/// ```
/// use rations::dict::PlainValues;
///
/// let mut values = PlainValues::new();
/// let id = values.add(b"hello")?;
/// assert_eq!(values.add(b"hello")?, id);
/// assert_eq!(values.count(id), Some(2));
///
/// assert!(values.remove(id));
/// assert!(values.remove(id)); // count reaches 0: entry freed
/// assert_eq!(values.get(id), None);
/// assert!(values.is_empty());
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Debug)]
pub struct PlainValues {
    /// The payload is the reference count, never zero.
    core: Core<Arc<[u8]>, u64>,
}

impl PlainValues {
    /// Tests only: allow at most `limit` entries (`None`: no limit); adding a new
    /// value beyond it fails with `DictionaryFull`, as when the id space is used up.
    #[cfg(test)]
    pub(crate) fn set_entry_limit(&mut self, limit: Option<usize>) {
        self.core.entry_limit = limit;
    }

    /// An empty store.
    pub fn new() -> Self {
        PlainValues {
            core: Core::new("plain"),
        }
    }

    /// Adds one reference to `value` and returns its id. Creates the entry if the
    /// value is new (reusing a freed id if there is one).
    ///
    /// Fails with [`Error::DictionaryFull`] only if the store already holds 2³²
    /// entries.
    pub fn add(&mut self, value: &[u8]) -> Result<ValueId> {
        let id = match self.core.by_value.get(value) {
            Some(&id) => id,
            None => self.core.insert(Arc::from(value), 0)?,
        };
        if let Some(entry) = self.core.entry_mut(id) {
            entry.payload += 1;
        }
        Ok(id)
    }

    /// Removes one reference to the value `id`. The entry is freed the moment its
    /// count reaches zero. Returns `false`, changing nothing, if there is no entry `id`.
    pub fn remove(&mut self, id: ValueId) -> bool {
        let Some(entry) = self.core.entry_mut(id) else {
            return false;
        };
        entry.payload -= 1;
        if entry.payload == 0 {
            self.core.free(id);
        }
        true
    }

    /// The value of entry `id`, or `None` if there is no such entry.
    pub fn get(&self, id: ValueId) -> Option<&[u8]> {
        self.core.entry(id).map(|e| &*e.value)
    }

    /// The reference count of entry `id`, or `None` if there is no such entry.
    pub fn count(&self, id: ValueId) -> Option<u64> {
        self.core.entry(id).map(|e| e.payload)
    }

    /// Makes room for `entries` more entries.
    pub(crate) fn reserve(&mut self, entries: usize) {
        self.core.reserve(entries);
    }

    /// The bytes of its slots.
    pub(crate) fn room(&self) -> Room {
        self.core.room()
    }

    /// The number of entries (distinct values).
    pub fn len(&self) -> usize {
        self.core.len()
    }

    /// Whether the store has no entries.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// About how much memory the values take, all of it data.
    pub(crate) fn memory_estimate(&self) -> MemoryEstimate {
        let estimate = self.core.memory_estimate(
            &self.core.sampled(),
            |value| memory::shared(value.len()),
            |_| 0,
        );
        estimate.as_data()
    }
}

impl Default for PlainValues {
    fn default() -> Self {
        PlainValues::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::collections::{BTreeMap, BTreeSet};

    fn num(v: f64) -> Number {
        Number::new(v).expect("finite")
    }

    #[test]
    fn a_growing_slab_has_little_spare_room() {
        let mut dict = PlainValues::new();
        for i in 0..20_000u32 {
            dict.add(&i.to_le_bytes()).unwrap();
            let (len, room) = (dict.core.slab.len(), dict.core.slab.capacity());
            assert!(len <= 1024 || (room - len) * 5 <= room, "{len} of {room}");
        }
    }

    #[test]
    fn text_entries_are_entered_at_a_value_from_either_side() -> Result<()> {
        let mut dict = TextDict::new();
        for (i, value) in [b"b", b"d", b"f"].into_iter().enumerate() {
            dict.add(value, RecordId(i as u32))?;
        }
        let from = |v| dict.starting_at(v).map(|e| e.value).collect::<Vec<_>>();
        let to = |v| dict.up_to(v).rev().map(|e| e.value).collect::<Vec<_>>();
        assert_eq!(from(None), [b"b", b"d", b"f"]);
        assert_eq!(from(Some(b"d")), [b"d", b"f"]);
        assert_eq!(from(Some(b"c")), [b"d", b"f"]);
        assert!(from(Some(b"g")).is_empty());
        assert_eq!(to(None), [b"f", b"d", b"b"]);
        assert_eq!(to(Some(b"d")), [b"d", b"b"]);
        assert_eq!(to(Some(b"e")), [b"d", b"b"]);
        assert!(to(Some(b"a")).is_empty());
        Ok(())
    }

    #[test]
    fn record_set_stays_inline_for_one_id_and_round_trips_through_a_bitmap() {
        let mut set = RecordSet::new();
        assert!(set.is_empty());
        assert!(set.insert(5));
        assert_eq!(set.iter().collect::<Vec<_>>(), [5]);
        assert_eq!(set, RecordSet::from_bitmap([5].into_iter().collect()));
        assert!(!set.insert(5));
        assert!(set.insert(3));
        assert_eq!(set.len(), 2);
        assert_eq!(set.iter().collect::<Vec<_>>(), [3, 5]);
        assert!(set.contains(3) && !set.contains(4));
        // Back to one id: inline again.
        assert!(!set.remove(4));
        assert!(set.remove(3));
        assert_eq!(set.iter().collect::<Vec<_>>(), [5]);
        assert_eq!(set, RecordSet::from_bitmap([5].into_iter().collect()));
        assert!(!set.remove(3));
        assert!(set.remove(5));
        assert!(set.is_empty());

        let mut other = RoaringBitmap::new();
        other.insert(5);
        other.insert(9);
        let mut two = RecordSet::from_bitmap(other.clone());
        assert_eq!(two.to_bitmap(), other);
        assert_eq!(
            RecordSet::from_bitmap([7].into_iter().collect()).0,
            Repr::One(7)
        );
        assert_eq!(
            two.intersection(&[9, 10].into_iter().collect())
                .iter()
                .collect::<Vec<_>>(),
            [9]
        );
        let single = RecordSet::from_bitmap([9].into_iter().collect());
        assert_eq!(single.intersection(&other).len(), 1);
        assert!(RecordSet::from_bitmap([1].into_iter().collect())
            .intersection(&other)
            .is_empty());
        // `push` only appends larger ids.
        assert!(two.push(11));
        assert!(!two.push(11));
        assert!(!RecordSet::from_bitmap([4].into_iter().collect()).push(4));
        let mut one = RecordSet::new();
        assert!(one.push(2) && one.push(3) && !one.push(1));
        assert_eq!(one.iter().collect::<Vec<_>>(), [2, 3]);
        assert!(matches!(single.as_bitmap(), Cow::Owned(_)));
        assert!(matches!(two.as_bitmap(), Cow::Borrowed(_)));
    }

    #[test]
    fn a_value_held_by_one_record_has_no_bitmap_and_grows_one_when_shared() {
        let mut d = TextDict::new();
        let id = d.add(b"a", RecordId(4)).unwrap();
        assert_eq!(d.bitmap(b"a").map(records), Some(vec![4]));
        assert!(matches!(
            d.bitmap(b"a").map(RecordSet::as_bitmap),
            Some(Cow::Owned(_))
        ));
        assert_eq!(d.add(b"a", RecordId(9)).unwrap(), id);
        assert!(matches!(
            d.bitmap(b"a").map(RecordSet::as_bitmap),
            Some(Cow::Borrowed(_))
        ));
        assert!(d.remove(id, RecordId(4)));
        assert_eq!(d.bitmap(b"a").map(records), Some(vec![9]));
        assert!(matches!(
            d.bitmap(b"a").map(RecordSet::as_bitmap),
            Some(Cow::Owned(_))
        ));
        assert_eq!(d.count(id), Some(1));
        d.core.check_counts();
    }

    fn records(set: &RecordSet) -> Vec<u32> {
        set.iter().collect()
    }

    #[test]
    fn the_estimate_reads_a_bounded_number_of_entries() {
        use std::cell::Cell;

        let mut dict = NumericDict::with_buckets(4096, 8);
        for i in 0..200_000u32 {
            // Two records a value, and values far enough apart for thousands of buckets.
            let value = num(f64::from(i / 2) * 1.5);
            dict.add(value, RecordId(i)).expect("room");
        }
        dict.finish_build();
        let read = |core: &Core<Number, RecordSet>| {
            let (values, sets) = (Cell::new(0), Cell::new(0));
            let count = |cell: &Cell<usize>| {
                cell.set(cell.get() + 1);
                0
            };
            core.memory_estimate(&core.sampled(), |_| count(&values), |_| count(&sets));
            (values.get(), sets.get())
        };
        assert_eq!(dict.len(), 100_000);
        assert_eq!(read(&dict.core), (SAMPLE, SAMPLE));
        let buckets = dict.buckets.as_deref().expect("buckets");
        assert!(buckets.levels[0].len() > SAMPLE);
        // The buckets are read for the sampled values only, and still tell about all of them.
        let sampled = dict.core.sampled();
        assert_eq!(sampled.len(), SAMPLE);
        let every: Vec<_> = dict.core.slab.iter().flatten().collect();
        let real = buckets.memory(&every, every.len(), |_| true);
        let held = buckets.levels.iter().flat_map(|level| level.values());
        let held: usize = held.map(memory::bitmap).sum();
        assert!(real.abs_diff(held) < real / 4, "{real} for {held}");
        let estimate = buckets.memory(&sampled, dict.len(), |_| true);
        assert!(estimate.abs_diff(real) < real / 10, "{estimate} for {real}");

        // Nearly every slot is vacant: still some are read, and never more.
        for id in 0..99_000 {
            for record in [2 * id, 2 * id + 1] {
                assert!(dict.remove(ValueId(id), RecordId(record)));
            }
        }
        assert_eq!(read(&dict.core), (1000, 1000));
        assert_eq!(read(&Core::new("numeric")), (0, 0));
    }

    #[test]
    fn a_nearly_vacant_slab_still_gives_a_sample() {
        // 2,000 live entries at the end of 200,000 slots, then the same spread over all of them.
        for step in [1, 100] {
            let mut dict = TextDict::new();
            for i in 0..200_000u32 {
                dict.add(format!("{i:06}").as_bytes(), RecordId(i)).unwrap();
            }
            for i in 0..200_000 {
                let stays = if step == 1 {
                    i >= 198_000
                } else {
                    i % step == 0
                };
                if !stays {
                    assert!(dict.remove(ValueId(i), RecordId(i)));
                }
            }
            assert_eq!(dict.len(), 2000);
            let sampled = dict.core.sampled();
            assert!((FEW..=SAMPLE).contains(&sampled.len()), "{}", sampled.len());
            // They are from all over the values, not only the lowest ones.
            let low = sampled.iter().filter(|e| {
                let middle = if step == 1 { "199000" } else { "100000" };
                &*e.value < middle.as_bytes()
            });
            let low = low.count() * 100 / sampled.len();
            assert!((40..=60).contains(&low), "{low}");
        }
    }

    #[test]
    fn buckets_being_filled_count_only_what_is_in_them() {
        // Close values with a record each, and one in the middle that 100,000 records hold.
        let entries = (0..5000u32).map(|i| {
            let mut records = RecordSet::new();
            records.insert(i);
            if i == 2500 {
                for record in 10_000..110_000 {
                    records.insert(record);
                }
            }
            (num(f64::from(1_000_000 + i)), records)
        });
        let mut dict = NumericDict {
            core: Core::from_sorted("numeric", entries).expect("room"),
            ..NumericDict::new()
        };
        dict.sync_buckets();
        let mut steps = 0;
        while dict.building.is_some() {
            if let Some(Build::Filling { cursor, buckets }) = dict.building.as_deref() {
                steps += 1;
                let every: Vec<_> = dict.core.slab.iter().flatten().collect();
                let is_in = |value| cursor.is_some_and(|cursor| value <= cursor);
                let estimate = buckets.memory(&every, every.len(), is_in);
                let held = buckets.levels.iter().flat_map(|level| level.values());
                let real: usize = held.map(memory::bitmap).sum();
                assert!(estimate <= 2 * real + 4096, "{estimate} for {real}");
                assert!(real <= 2 * estimate + 4096, "{estimate} for {real}");
                // The estimate of the dictionary goes by the same rule.
                let with = dict.memory_estimate().index_bytes as usize;
                let sets =
                    dict.core
                        .memory_estimate(&dict.core.sampled(), |_| 0, RecordSet::memory);
                let without = sets.index_bytes as usize;
                assert!(with - without <= 2 * real + 4096, "{with} for {real}");
            }
            dict.step_build();
        }
        assert!(steps > 50, "{steps}");
        assert!(dict.has_buckets());
    }

    #[test]
    fn text_add_remove_readd() -> Result<()> {
        let mut d = TextDict::new();
        let a = d.add(b"a", RecordId(1))?;
        assert_eq!(d.add(b"a", RecordId(2))?, a);
        assert_eq!(d.count(a), Some(2));
        assert_eq!(d.bitmap(b"a").map(records), Some(vec![1, 2]));

        assert!(d.remove(a, RecordId(1)));
        assert_eq!(d.count(a), Some(1));
        assert_eq!(d.bitmap(b"a").map(records), Some(vec![2]));

        // Re-adding a record puts it back in the same entry.
        assert_eq!(d.add(b"a", RecordId(1))?, a);
        assert_eq!(d.count(a), Some(2));
        d.core.check_counts();
        Ok(())
    }

    /// The buckets of a copy are those of the original, or go if it stayed small.
    #[test]
    fn a_copy_has_buckets_from_the_start() -> Result<()> {
        let mut from = NumericDict::with_buckets(8, 2);
        for i in 0..100u32 {
            from.add(num(f64::from(i)), RecordId(i))?;
        }
        from.finish_build();
        for kept in [100u32, 2] {
            let mut copy = NumericDict::with_buckets(8, 2);
            copy.begin_copy(&from);
            for i in 0..kept {
                copy.add(num(f64::from(i)), RecordId(i))?;
                assert!(copy.has_buckets() && copy.building.is_none());
            }
            if kept == 100 {
                assert_eq!(copy.buckets, from.buckets);
            }
            copy.end_copy();
            assert_eq!(copy.has_buckets(), kept == 100);
        }
        // One whose original has none builds them like any other, once it is complete.
        let mut copy = NumericDict::with_buckets(8, 2);
        copy.begin_copy(&NumericDict::new());
        for i in 0..100u32 {
            copy.add(num(f64::from(i)), RecordId(i))?;
        }
        assert!(copy.building.is_none());
        copy.end_copy();
        assert!(copy.building.is_some());
        Ok(())
    }

    #[test]
    fn adding_a_record_twice_counts_once() -> Result<()> {
        let mut d = TextDict::new();
        let a = d.add(b"a", RecordId(7))?;
        assert_eq!(d.add(b"a", RecordId(7))?, a);
        assert_eq!(d.count(a), Some(1));
        assert!(d.remove(a, RecordId(7)));
        assert!(d.is_empty());
        Ok(())
    }

    #[test]
    fn entry_freed_at_zero() -> Result<()> {
        let mut d = TextDict::new();
        let a = d.add(b"a", RecordId(1))?;
        d.add(b"b", RecordId(1))?;
        assert!(d.remove(a, RecordId(1)));
        assert_eq!(d.get(a), None);
        assert_eq!(d.count(a), None);
        assert_eq!(d.id(b"a"), None);
        assert!(d.bitmap(b"a").is_none());
        assert_eq!(d.len(), 1);
        d.core.check_counts();
        Ok(())
    }

    #[test]
    fn remove_of_absent_record_or_entry_changes_nothing() -> Result<()> {
        let mut d = TextDict::new();
        let a = d.add(b"a", RecordId(1))?;
        assert!(!d.remove(a, RecordId(2)));
        assert!(!d.remove(ValueId(99), RecordId(1)));
        assert_eq!(d.count(a), Some(1));
        assert!(d.remove(a, RecordId(1)));
        // A freed id is not an entry any more.
        assert!(!d.remove(a, RecordId(1)));
        d.core.check_counts();
        Ok(())
    }

    #[test]
    fn value_ids_are_reused() -> Result<()> {
        let mut d = TextDict::new();
        let a = d.add(b"a", RecordId(1))?;
        let b = d.add(b"b", RecordId(1))?;
        assert_ne!(a, b);
        assert!(d.remove(a, RecordId(1)));
        let c = d.add(b"c", RecordId(2))?;
        assert_eq!(c, a, "freed id is reused");
        assert_eq!(d.get(c), Some(&b"c"[..]));
        assert_eq!(d.get(b), Some(&b"b"[..]));
        // No free id left: the next value gets a fresh one.
        let e = d.add(b"e", RecordId(3))?;
        assert!(e != a && e != b);
        d.core.check_counts();
        Ok(())
    }

    #[test]
    fn text_iterates_in_byte_order() -> Result<()> {
        let mut d = TextDict::new();
        let values: [&[u8]; 7] = [b"b", b"a", b"B", b"ab", b"", b"\xff", b"10"];
        for (i, v) in values.iter().enumerate() {
            d.add(v, RecordId(i as u32))?;
        }
        d.add(b"9", RecordId(10))?;
        let got: Vec<&[u8]> = d.iter().map(|e| e.value).collect();
        let want: [&[u8]; 8] = [b"", b"10", b"9", b"B", b"a", b"ab", b"b", b"\xff"];
        assert_eq!(got, want);
        let back: Vec<&[u8]> = d.iter().rev().map(|e| e.value).collect();
        assert_eq!(back.first(), Some(&&b"\xff"[..]));
        for e in d.iter() {
            assert_eq!(d.get(e.id), Some(e.value));
            assert_eq!(e.count, e.records.len());
        }
        Ok(())
    }

    #[test]
    fn numeric_add_remove_reuse() -> Result<()> {
        let mut d = NumericDict::new();
        let ten = d.add(num(10.0), RecordId(1))?;
        // 10, 10.0 and 1e1 are the same number, so the same entry.
        assert_eq!(d.add(Number::parse(b"1e1")?, RecordId(2))?, ten);
        assert_eq!(d.count(ten), Some(2));
        assert_eq!(d.get(ten), Some(num(10.0)));
        assert!(d.remove(ten, RecordId(1)));
        assert!(d.remove(ten, RecordId(2)));
        assert_eq!(d.get(ten), None);
        assert!(d.bitmap(num(10.0)).is_none());
        let nine = d.add(num(9.0), RecordId(1))?;
        assert_eq!(nine, ten, "freed id is reused");
        d.core.check_counts();
        Ok(())
    }

    #[test]
    fn numeric_iterates_in_numeric_order() -> Result<()> {
        let mut d = NumericDict::new();
        for (i, v) in [10.0, 9.0, -1.0, 100.0, 0.5, -0.0, 1e300]
            .iter()
            .enumerate()
        {
            d.add(num(*v), RecordId(i as u32))?;
        }
        let got: Vec<f64> = d.iter().map(|e| e.value.get()).collect();
        assert_eq!(got, [-1.0, 0.0, 0.5, 9.0, 10.0, 100.0, 1e300]);
        Ok(())
    }

    #[test]
    fn numeric_range() -> Result<()> {
        let mut d = NumericDict::new();
        for (i, v) in [1.0, 5.0, 9.0, 10.0, 20.0].iter().enumerate() {
            d.add(num(*v), RecordId(i as u32))?;
        }
        let vals = |it: Vec<EntryRef<'_, Number>>| -> Vec<f64> {
            it.into_iter().map(|e| e.value.get()).collect()
        };
        assert_eq!(vals(d.range(num(5.0)..num(10.0)).collect()), [5.0, 9.0]);
        assert_eq!(
            vals(d.range(num(5.0)..=num(10.0)).collect()),
            [5.0, 9.0, 10.0]
        );
        assert_eq!(vals(d.range(num(9.5)..).collect()), [10.0, 20.0]);
        assert_eq!(vals(d.range(..=num(1.0)).collect()), [1.0]);
        assert_eq!(vals(d.range(..).collect()), [1.0, 5.0, 9.0, 10.0, 20.0]);
        let excl = (Bound::Excluded(num(5.0)), Bound::Excluded(num(10.0)));
        assert_eq!(vals(d.range(excl).collect()), [9.0]);
        // Empty and inverted ranges yield nothing instead of panicking.
        assert!(d.range(num(10.0)..num(5.0)).next().is_none());
        assert!(d.range(num(5.0)..num(5.0)).next().is_none());
        let same = (Bound::Excluded(num(5.0)), Bound::Excluded(num(5.0)));
        assert!(d.range(same).next().is_none());
        let inverted = (Bound::Excluded(num(10.0)), Bound::Included(num(5.0)));
        assert!(d.range(inverted).next().is_none());
        assert_eq!(vals(d.range(num(5.0)..=num(5.0)).collect()), [5.0]);
        Ok(())
    }

    #[test]
    fn numeric_range_unions_inline_ids_and_multi_record_sets() -> Result<()> {
        let mut dict = NumericDict::new();
        // Alternate singletons and multi-record values across bitmap containers.
        for value in 0..7 {
            dict.add(num(f64::from(value)), RecordId(value))?;
            if value % 2 == 1 {
                dict.add(num(f64::from(value)), RecordId(65536 + value))?;
            }
        }
        for last in 0..7 {
            let expected: RoaringBitmap = (0..=last)
                .chain((0..=last).filter(|v| v % 2 == 1).map(|v| 65536 + v))
                .collect();
            assert_eq!(dict.range_records(..=num(f64::from(last))), expected);
        }
        Ok(())
    }

    #[test]
    fn plain_values_count_references() -> Result<()> {
        let mut p = PlainValues::new();
        let a = p.add(b"a")?;
        assert_eq!(p.add(b"a")?, a);
        let b = p.add(b"b")?;
        assert_eq!(p.count(a), Some(2));
        assert!(p.remove(a));
        assert_eq!(p.count(a), Some(1));
        assert!(p.remove(a));
        assert_eq!(p.get(a), None);
        assert!(!p.remove(a));
        assert_eq!(p.len(), 1);
        // The freed id is reused, and re-adding a freed value works.
        assert_eq!(p.add(b"a")?, a);
        assert_eq!(p.get(b), Some(&b"b"[..]));
        p.core.check_layout();
        Ok(())
    }

    #[test]
    fn an_indexed_entry_holds_no_count() {
        fn slot<K>() -> usize {
            size_of::<Option<Entry<K, RecordSet>>>()
        }
        let set = size_of::<RecordSet>();
        assert_eq!(slot::<Number>(), size_of::<Number>() + set);
        assert_eq!(slot::<Arc<[u8]>>(), size_of::<Arc<[u8]>>() + set);
    }

    /// Random adds and removes on `dict`, against a map from value to the records that hold it.
    fn follow<D: Indexed>(mut dict: D) -> Result<()> {
        let mut held: BTreeMap<D::Key, BTreeSet<u32>> = BTreeMap::new();
        let mut random = 7u64;
        let mut next = |n: u64| {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (random >> 33) % n
        };
        let mut freed = 0;
        for _ in 0..5000 {
            let key = D::key(next(8) as u8);
            let record = next(6) as u32;
            if next(5) < 2 {
                dict.add(&key, RecordId(record))?;
                held.entry(key).or_default().insert(record);
            } else if let Some(id) = dict.id_of(&key) {
                let records = held.get_mut(&key).expect("an entry has records");
                assert_eq!(dict.remove(id, RecordId(record)), records.remove(&record));
                if records.is_empty() {
                    held.remove(&key);
                    freed += 1;
                    assert_eq!((dict.get(id), dict.count_of(id)), (None, None));
                }
            }
            let entries = dict.snapshot();
            assert!(entries.iter().map(|(key, ..)| key).eq(held.keys()));
            for ((_, id, count, _), records) in entries.iter().zip(held.values()) {
                assert_eq!(*count, records.len() as u64);
                assert_eq!(dict.count_of(*id), Some(*count));
            }
        }
        assert!(freed > 50, "{freed}");
        dict.check();
        Ok(())
    }

    #[test]
    fn counts_follow_the_record_sets() -> Result<()> {
        follow(TextDict::new())?;
        follow(NumericDict::new())
    }

    #[test]
    fn text_entry_refs_are_copy() -> Result<()> {
        let mut d = TextDict::new();
        d.add(b"a", RecordId(1))?;
        let e = d.iter().next().ok_or(Error::UnknownField("a".into()))?;
        fn cloned<T: Clone>(t: &T) -> T {
            t.clone()
        }
        let copy = e; // `e` is still usable: `EntryRef<[u8]>` is `Copy`
        assert_eq!(e.value, cloned(&copy).value);
        Ok(())
    }

    #[test]
    fn defaults_are_empty() {
        assert!(TextDict::default().is_empty());
        assert!(NumericDict::default().is_empty());
        assert!(PlainValues::default().is_empty());
    }

    #[derive(Clone, Debug)]
    enum Op {
        /// Add value number `v` for record `r`.
        Add(u8, u32),
        /// Remove record `r` from the entry with id `id` (which may not exist).
        Remove(u32, u32),
        /// Remove record `r` from the entry of value number `v`, if it exists.
        RemoveValue(u8, u32),
    }

    fn op() -> impl Strategy<Value = Op> {
        prop_oneof![
            (0u8..8, 0u32..12).prop_map(|(v, r)| Op::Add(v, r)),
            (0u32..10, 0u32..12).prop_map(|(id, r)| Op::Remove(id, r)),
            (0u8..8, 0u32..12).prop_map(|(v, r)| Op::RemoveValue(v, r)),
        ]
    }

    /// The operations the property tests drive on [`TextDict`] and [`NumericDict`].
    trait Indexed {
        type Key: Ord + Clone + std::fmt::Debug;
        fn key(v: u8) -> Self::Key;
        fn add(&mut self, k: &Self::Key, r: RecordId) -> Result<ValueId>;
        fn remove(&mut self, id: ValueId, r: RecordId) -> bool;
        fn get(&self, id: ValueId) -> Option<Self::Key>;
        fn id_of(&self, k: &Self::Key) -> Option<ValueId>;
        fn count_of(&self, id: ValueId) -> Option<u64>;
        fn snapshot(&self) -> Vec<(Self::Key, ValueId, u64, Vec<u32>)>;
        fn check(&self);
    }

    impl Indexed for TextDict {
        type Key = Vec<u8>;
        fn key(v: u8) -> Vec<u8> {
            vec![b'a' + v; usize::from(v % 3)]
        }
        fn add(&mut self, k: &Vec<u8>, r: RecordId) -> Result<ValueId> {
            TextDict::add(self, k, r)
        }
        fn remove(&mut self, id: ValueId, r: RecordId) -> bool {
            TextDict::remove(self, id, r)
        }
        fn get(&self, id: ValueId) -> Option<Vec<u8>> {
            TextDict::get(self, id).map(<[u8]>::to_vec)
        }
        fn id_of(&self, k: &Vec<u8>) -> Option<ValueId> {
            self.id(k)
        }
        fn count_of(&self, id: ValueId) -> Option<u64> {
            self.count(id)
        }
        fn snapshot(&self) -> Vec<(Vec<u8>, ValueId, u64, Vec<u32>)> {
            self.iter()
                .map(|e| (e.value.to_vec(), e.id, e.count, records(e.records)))
                .collect()
        }
        fn check(&self) {
            self.core.check_counts();
        }
    }

    impl Indexed for NumericDict {
        type Key = Number;
        fn key(v: u8) -> Number {
            num(f64::from(v) * 2.5 - 5.0)
        }
        fn add(&mut self, k: &Number, r: RecordId) -> Result<ValueId> {
            NumericDict::add(self, *k, r)
        }
        fn remove(&mut self, id: ValueId, r: RecordId) -> bool {
            NumericDict::remove(self, id, r)
        }
        fn get(&self, id: ValueId) -> Option<Number> {
            NumericDict::get(self, id)
        }
        fn id_of(&self, k: &Number) -> Option<ValueId> {
            self.id(*k)
        }
        fn count_of(&self, id: ValueId) -> Option<u64> {
            self.count(id)
        }
        fn snapshot(&self) -> Vec<(Number, ValueId, u64, Vec<u32>)> {
            self.iter()
                .map(|e| (*e.value, e.id, e.count, records(e.records)))
                .collect()
        }
        fn check(&self) {
            self.core.check_counts();
        }
    }

    /// Runs `ops` on `d`, checking it against a model after every step.
    fn run_indexed<D: Indexed>(d: &mut D, ops: &[Op]) -> std::result::Result<(), TestCaseError> {
        type K<D> = <D as Indexed>::Key;
        let key = D::key;
        let mut model: BTreeMap<K<D>, BTreeSet<u32>> = BTreeMap::new();
        for op in ops {
            match *op {
                Op::Add(v, r) => {
                    let k = key(v);
                    let id = d
                        .add(&k, RecordId(r))
                        .map_err(|e| TestCaseError::fail(e.to_string()))?;
                    prop_assert_eq!(d.get(id), Some(k.clone()));
                    model.entry(k).or_default().insert(r);
                }
                Op::Remove(id, r) => {
                    let id = ValueId(id);
                    let value = d.get(id);
                    let expected = value
                        .as_ref()
                        .and_then(|k| model.get(k))
                        .is_some_and(|s| s.contains(&r));
                    prop_assert_eq!(d.remove(id, RecordId(r)), expected);
                    if expected {
                        if let Some(k) = value {
                            if let Some(set) = model.get_mut(&k) {
                                set.remove(&r);
                                if set.is_empty() {
                                    model.remove(&k);
                                }
                            }
                        }
                    }
                }
                Op::RemoveValue(v, r) => {
                    let k = key(v);
                    if let Some(id) = d.id_of(&k) {
                        let expected = model.get(&k).is_some_and(|s| s.contains(&r));
                        prop_assert_eq!(d.remove(id, RecordId(r)), expected);
                        if let Some(set) = model.get_mut(&k) {
                            set.remove(&r);
                            if set.is_empty() {
                                model.remove(&k);
                            }
                        }
                    } else {
                        prop_assert!(!model.contains_key(&k));
                    }
                }
            }
            d.check();
            let entries = d.snapshot();
            // Ordered, every count equals its bitmap length, and no count is zero.
            for (k, id, count, bitmap) in &entries {
                prop_assert_eq!(*count, bitmap.len() as u64);
                prop_assert!(*count > 0);
                prop_assert_eq!(d.get(*id), Some(k.clone()));
            }
            let got: Vec<(K<D>, Vec<u32>)> =
                entries.into_iter().map(|(k, _, _, b)| (k, b)).collect();
            let want: Vec<(K<D>, Vec<u32>)> = model
                .iter()
                .map(|(k, s)| (k.clone(), s.iter().copied().collect()))
                .collect();
            prop_assert_eq!(got, want);
        }
        Ok(())
    }

    /// The buckets of every level recomputed from the entries, to compare with the kept ones.
    fn expected_buckets(d: &NumericDict) -> [BTreeMap<u32, RoaringBitmap>; LEVELS] {
        let shift = d.buckets.as_ref().expect("buckets").shift;
        let mut out: [BTreeMap<u32, RoaringBitmap>; LEVELS] = Default::default();
        for e in d.iter() {
            for (level, map) in out.iter_mut().enumerate() {
                *map.entry(Buckets::id_at((order_key(*e.value) >> shift) as u32, level))
                    .or_default() |= e.records.to_bitmap();
            }
        }
        out
    }

    /// The buckets of every level for the entries up to `cursor` only, at width `shift`.
    fn expected_filling(
        d: &NumericDict,
        shift: u32,
        cursor: Option<Number>,
    ) -> [BTreeMap<u32, RoaringBitmap>; LEVELS] {
        let mut out: [BTreeMap<u32, RoaringBitmap>; LEVELS] = Default::default();
        for e in d
            .iter()
            .take_while(|e| cursor.is_some_and(|c| *e.value <= c))
        {
            for (level, map) in out.iter_mut().enumerate() {
                *map.entry(Buckets::id_at((order_key(*e.value) >> shift) as u32, level))
                    .or_default() |= e.records.to_bitmap();
            }
        }
        out
    }

    /// Values from a wide pool: both signs, several magnitudes, close neighbours (same
    /// bucket) and far ones (different buckets), zero.
    fn wide_value() -> impl Strategy<Value = Number> {
        let base = prop_oneof![
            Just(0.0),
            (-40i32..40).prop_map(|i| f64::from(i) * 0.5),
            (-30i32..30).prop_map(|i| f64::from(i) * 1e6),
            (-30i32..30).prop_map(|i| f64::from(i) * 1e-6),
            (0i32..30).prop_map(|i| 1e9 + f64::from(i)),
            (0i32..30).prop_map(|i| -1e9 - f64::from(i) * 1e-3),
            Just(f64::MAX),
            Just(f64::MIN),
            Just(f64::MIN_POSITIVE),
            Just(5e-324),
        ];
        base.prop_map(num)
    }

    fn bound() -> impl Strategy<Value = Bound<Number>> {
        prop_oneof![
            Just(Bound::Unbounded),
            wide_value().prop_map(Bound::Included),
            wide_value().prop_map(Bound::Excluded),
        ]
    }

    #[test]
    fn buckets_are_built_and_dropped_at_the_thresholds() {
        let mut d = NumericDict::with_buckets(8, 1);
        for i in 0..7u32 {
            d.add(num(f64::from(i)), RecordId(i)).unwrap();
        }
        d.finish_build();
        assert!(!d.has_buckets());
        d.add(num(7.0), RecordId(7)).unwrap();
        d.finish_build();
        assert!(d.has_buckets());
        // Hovering around the limit keeps the buckets (they drop only below half).
        let id = d.id(num(7.0)).unwrap();
        assert!(d.remove(id, RecordId(7)));
        assert!(d.has_buckets());
        for i in 0..4u32 {
            let id = d.id(num(f64::from(i))).unwrap();
            d.remove(id, RecordId(i));
        }
        assert!(!d.has_buckets());
        assert_eq!(d.len(), 3);
    }

    #[test]
    fn a_surplus_hold_survives_the_build_and_later_releases() {
        // Record 1 holds 1.0 and 1.0000001 (one bucket) while the third entry triggers the build.
        let mut d = NumericDict::with_buckets(3, 1);
        let a = d.add(num(1.0), RecordId(1)).unwrap();
        let b = d.add(num(1.000_000_1), RecordId(1)).unwrap();
        d.add(num(500.0), RecordId(2)).unwrap();
        d.finish_build();
        assert!(d.has_buckets());
        assert_eq!(
            d.buckets.as_ref().map(|x| &x.levels),
            Some(&expected_buckets(&d))
        );
        assert!(d.remove(b, RecordId(1)));
        assert_eq!(
            d.buckets.as_ref().map(|x| &x.levels),
            Some(&expected_buckets(&d))
        );
        assert!(d.range_records(num(0.0)..num(2.0)).contains(1));
        assert!(d.remove(a, RecordId(1)));
        assert!(d.range_records(num(0.0)..num(2.0)).is_empty());
    }

    #[test]
    fn clustered_values_use_the_coarse_levels_and_match_the_unbucketed_path() {
        // Epoch-second-like values: all in one power of two, 13 s apart.
        let n = 20_000u32;
        let mut d = NumericDict::new();
        for i in 0..n {
            d.add(num(1.6e9 + f64::from(i) * 13.0), RecordId(i))
                .unwrap();
        }
        d.finish_build();
        assert!(d.has_buckets());
        let bounds = [
            (Bound::Included(1.6e9 + 1e5), Bound::Excluded(1.6e9 + 2.1e5)),
            (Bound::Excluded(1.6e9), Bound::Unbounded),
            (Bound::Unbounded, Bound::Included(1.6e9 + 1.3e5)),
            (
                Bound::Included(1.6e9 + 3.0),
                Bound::Included(1.6e9 + 1_000.0),
            ),
            (Bound::Included(0.0), Bound::Included(1e10)),
            (
                Bound::Included(1.6e9 + 50_000.0),
                Bound::Included(1.6e9 + 50_000.0),
            ),
        ];
        for (lo, hi) in bounds {
            let b = (lo.map(num), hi.map(num));
            assert_eq!(d.range_records(b), d.union_entries(b), "{lo:?}..{hi:?}");
        }
    }

    #[test]
    fn a_build_runs_in_bounded_steps_and_ranges_stay_exact_meanwhile() {
        // 600 distinct values; the build starts at 64 and takes many 3-value steps.
        let mut d = NumericDict::with_buckets(64, 4).with_step(3);
        let bounds = [
            (Bound::Unbounded, Bound::Unbounded),
            (Bound::Included(50.0), Bound::Excluded(4000.0)),
            (Bound::Excluded(10.0), Bound::Unbounded),
        ];
        let mut steps_in_progress = 0;
        for i in 0..600u32 {
            d.add(num(f64::from(i) * 7.0), RecordId(i)).unwrap();
            if d.building.is_some() {
                steps_in_progress += 1;
            }
            for (lo, hi) in bounds {
                let b = (lo.map(num), hi.map(num));
                assert_eq!(d.range_records(b), d.union_entries(b), "after {i}");
            }
        }
        // It was spread over many writes, not done in the one that crossed the threshold.
        assert!(steps_in_progress > 50, "{steps_in_progress}");
        // Writes alone finish a build: two passes of 3 values per write over 600 values.
        for _ in 0..2 * 600 / 3 + 2 {
            d.add(num(0.0), RecordId(0)).unwrap();
        }
        assert!(d.building.is_none() && d.has_buckets());
        d.finish_build();
        assert!(d.has_buckets());
        assert_eq!(
            d.buckets.as_ref().map(|b| &b.levels),
            Some(&expected_buckets(&d))
        );
    }

    #[test]
    fn from_sorted_builds_buckets_for_a_large_dictionary() {
        let n = u32::try_from(BUCKET_BUILD_AT).unwrap();
        let d = NumericDict::from_sorted((0..n).map(|i| {
            let mut b = RecordSet::new();
            b.insert(i);
            (num(f64::from(i)), b)
        }))
        .unwrap();
        assert!(d.has_buckets());
        assert_eq!(
            d.buckets.as_ref().map(|b| &b.levels),
            Some(&expected_buckets(&d))
        );
        let got = d.range_records(num(10.0)..num(3000.0));
        assert_eq!(got.len(), 2990);
    }

    proptest! {
        /// Range results are identical with and without buckets, and the buckets stay
        /// exact after every write (insert, overwrite, delete).
        #[test]
        fn range_buckets_match_the_unbucketed_path(
            ops in prop::collection::vec(
                (0u32..40, prop::option::of(wide_value()), any::<bool>()),
                0..120,
            ),
            ranges in prop::collection::vec((bound(), bound()), 1..8),
            build_at in 2usize..12,
            per_bucket in 1usize..4,
            step in 1usize..4,
        ) {
            let mut d = NumericDict::with_buckets(build_at, per_bucket).with_step(step);
            let mut held: BTreeMap<u32, Number> = BTreeMap::new();
            for (record, value, undo) in ops {
                // Like the shard: a failed write adds the new value and releases it
                // again; a good one adds the new value first, then releases the old.
                // (The shard never rewrites a value a record already holds.)
                if let Some(v) = value.filter(|v| held.get(&record) != Some(v)) {
                    let id = d
                        .add(v, RecordId(record))
                        .map_err(|e| TestCaseError::fail(e.to_string()))?;
                    if undo && held.contains_key(&record) {
                        prop_assert!(d.remove(id, RecordId(record)));
                        // The record still holds its old value.
                        prop_assert!(d.range_records(..).contains(record));
                    } else {
                        if let Some(old) = held.remove(&record) {
                            let old_id = d.id(old).expect("held value has an entry");
                            prop_assert!(d.remove(old_id, RecordId(record)));
                        }
                        held.insert(record, v);
                    }
                } else if value.is_none() && held.contains_key(&record) {
                    let old = held.remove(&record).expect("checked");
                    let id = d.id(old).expect("held value has an entry");
                    prop_assert!(d.remove(id, RecordId(record)));
                }
                // Buckets are dropped below half of `build_at`; those kept and those being
                // built (up to the cursor) are exact after every write.
                prop_assert!(d.len() >= build_at / 2 || (!d.has_buckets() && d.building.is_none()));
                if let Some(buckets) = &d.buckets {
                    prop_assert_eq!(&buckets.levels, &expected_buckets(&d));
                }
                if let Some(Build::Filling { cursor, buckets }) = d.building.as_deref() {
                    prop_assert_eq!(&buckets.levels, &expected_filling(&d, buckets.shift, *cursor));
                }
                for &(lo, hi) in &ranges {
                    let mut naive = RoaringBitmap::new();
                    for (r, v) in &held {
                        let above = match lo {
                            Bound::Included(b) => *v >= b,
                            Bound::Excluded(b) => *v > b,
                            Bound::Unbounded => true,
                        };
                        let below = match hi {
                            Bound::Included(b) => *v <= b,
                            Bound::Excluded(b) => *v < b,
                            Bound::Unbounded => true,
                        };
                        if above && below {
                            naive.insert(*r);
                        }
                    }
                    prop_assert_eq!(d.range_records((lo, hi)), naive);
                }
            }
            // Finishing the build leaves exact buckets, present from `build_at` values.
            d.finish_build();
            prop_assert!(d.len() < build_at || d.has_buckets());
            if let Some(buckets) = &d.buckets {
                prop_assert_eq!(&buckets.levels, &expected_buckets(&d));
            }
        }
    }

    proptest! {
        #[test]
        fn text_dict_invariants(ops in prop::collection::vec(op(), 0..200)) {
            run_indexed(&mut TextDict::new(), &ops)?;
        }

        #[test]
        fn numeric_dict_invariants(ops in prop::collection::vec(op(), 0..200)) {
            run_indexed(&mut NumericDict::new(), &ops)?;
        }

        #[test]
        fn plain_values_invariants(ops in prop::collection::vec((any::<bool>(), 0u8..6), 0..200)) {
            let mut p = PlainValues::new();
            let mut model: BTreeMap<Vec<u8>, u64> = BTreeMap::new();
            for (is_add, v) in ops {
                let k = vec![b'a' + v; usize::from(v % 3)];
                if is_add {
                    let id = p.add(&k).map_err(|e| TestCaseError::fail(e.to_string()))?;
                    prop_assert_eq!(p.get(id), Some(&k[..]));
                    *model.entry(k).or_default() += 1;
                } else if let Some(&id) = p.core.by_value.get(&k[..]) {
                    prop_assert!(p.remove(id));
                    if let Some(c) = model.get_mut(&k) {
                        *c -= 1;
                        if *c == 0 {
                            model.remove(&k);
                        }
                    }
                } else {
                    prop_assert!(!model.contains_key(&k));
                }
                p.core.check_layout();
                let got: BTreeMap<Vec<u8>, u64> = p.core.slab.iter().flatten()
                    .map(|e| (e.value.to_vec(), e.payload))
                    .collect();
                prop_assert_eq!(&got, &model);
                prop_assert_eq!(p.len(), model.len());
            }
        }
    }
}
