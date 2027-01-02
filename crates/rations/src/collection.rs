//! Collections: named sets of records with their own schema, split across shards.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::hash::{BuildHasher, RandomState};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use parking_lot::Mutex;

use rayon::prelude::*;

use crate::bulk::{BatchOptions, LoadReport};
use crate::deadline::{fan_out, Deadline};
use crate::expiry::{duration_millis, to_millis, Clock, DueRule, MAX_MILLIS};
use crate::leaving::{LeavingRule, View};
use crate::lock::{self, ShardLock, ShardWrite};
use crate::log::{LogLink, LogOp};
use crate::query::group::{self, GroupAcc, GroupPlan, GroupValues};
use crate::query::parts::{Meter, QueryParts};
use crate::query::sort::{self, Candidate, SortField};
use crate::query::{Position, Projection, Query, QueryResult, Row, ScoreSpec};
use crate::schema::{FieldNames, FieldType, ResolvedSchema};
use crate::score::{DocTerms, ScoreStats};
use crate::shard::{ExportedRecord, RowFields, Shard, StoredValue};
use crate::{Error, FieldId, Number, RecordId, Result};

mod within;

/// One buffered input record of [`Collection::insert_batch`]: its input position,
/// key, fields and expiry time (milliseconds since the Unix epoch).
type BatchItem<K, N, V> = (usize, K, Vec<(N, V)>, Option<u64>);

/// One shard's share of a bulk-load chunk: records written, and rejected records
/// with their input positions.
type ShardLoad = (usize, Vec<(usize, String, Error)>);

/// A key and its borrowed field/value pairs for [`Collection::insert_many`].
pub type RecordInput<'a> = (&'a str, &'a [(&'a str, &'a [u8])]);

/// Where [`Collection::scan_keys`] goes on in a shard. The default is the start of any shard.
/// A position that `scan_keys` returned is good for that shard of that collection, until the
/// shard's [unused memory is freed](crate::db::Database::free_unused_memory).
#[derive(Debug, Clone, Copy, Default)]
pub struct KeyPosition {
    record: u32,
    /// The shard's numbering that `record` belongs to; `None` for one that is never refused.
    numbering: Option<u64>,
}

impl KeyPosition {
    /// The position of a record id, never refused: for tests that measure how far the ids go.
    #[doc(hidden)]
    pub fn at_record(record: u32) -> Self {
        KeyPosition {
            record,
            numbering: None,
        }
    }
}

/// The name and value of a field, each borrowed or owned.
pub(crate) type FieldBytes<'a> = (Cow<'a, [u8]>, Cow<'a, [u8]>);

pub use crate::memory::MemoryEstimate;

/// The owned field names and values returned for a record.
pub type RecordFields = Vec<(Arc<str>, Vec<u8>)>;

/// How long writes wait for one step of a shard's copy at first, about.
const COPY_STEP: Duration = Duration::from_millis(2);

/// How long they wait for one at most, about. A write also waits for the writes before it, and has
/// to be done within 2 s.
const LONGEST_STEP: Duration = Duration::from_secs(1);

/// How long the steps of a shard's copy take. Writes go on between two steps, and change records
/// that are copied already. If they are faster than the copy, the steps get longer, and never
/// shorter again: so the records left get fewer from some step on, and the copy ends.
struct Pace {
    step: Duration,
    /// The records left after the last step, and those that it copied.
    last: Option<(usize, usize)>,
}

impl Pace {
    fn new() -> Self {
        Pace {
            step: COPY_STEP,
            last: None,
        }
    }

    /// How long the next step takes, with `left` records to copy and `writes` since the last step
    /// ended; `None` if the copy falls behind with the longest steps too.
    fn next(&mut self, left: usize, writes: Duration) -> Option<Duration> {
        let behind = self
            .last
            .is_some_and(|(rest, copied)| left.saturating_sub(rest) > copied / 2);
        if behind && self.step >= LONGEST_STEP {
            return None;
        }
        // Many small writes of the same records leave little to copy, but take the time.
        if behind || writes > self.step * 2 {
            self.step = (self.step * 2).min(LONGEST_STEP);
        }
        Some(self.step)
    }

    /// Notes that a step left `rest` of `left` records.
    fn stepped(&mut self, left: usize, rest: usize) {
        self.last = Some((rest, left.saturating_sub(rest)));
    }
}

/// What [`Collection::free_unused_room`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Freed {
    /// The shard has no unused room any more.
    Done,
    /// Nothing: there was too little to free, or it was told to stop.
    Nothing,
    /// Nothing: writes changed the shard faster than it can be copied.
    Behind,
}

/// How many leaving records one lock acquisition removes at most.
const LEAVING_BATCH: usize = 256;

/// Gives the copy of a shard up when dropped, unless it took the place of the shard.
struct Begun<'a>(Option<&'a ShardLock>);

impl Drop for Begun<'_> {
    fn drop(&mut self) {
        if let Some(lock) = self.0 {
            lock.write().drop_copy();
        }
    }
}

/// A cheap, cloneable handle to a collection. Clones share its records and indexes.
#[derive(Clone, Debug)]
pub struct Collection {
    inner: Arc<Inner>,
    /// Whether reads through this handle see the records that are leaving.
    sees_leaving: bool,
    /// Whether what is written through this handle was logged or saved by another database, so
    /// that due records are kept while [`Inner::due`] says so.
    from_log: bool,
}

#[derive(Debug)]
struct Inner {
    /// Seed of the key-to-shard hash (see [`shard_of`]); saved in snapshots.
    seed: u64,
    schema: ResolvedSchema,
    names: Arc<FieldNames>,
    shards: Box<[ShardLock]>,
    /// For each shard the newest LSN whose changes it holds from a loaded snapshot, which the log
    /// may not have reached yet; 0 for none.
    reflected: Box<[AtomicU64]>,
    /// For each shard the keys of records that a loaded snapshot had, but that had expired when it
    /// was loaded: a snapshot written before the log has caught up names them. Each lock is taken
    /// alone or under the lock of its shard, never around it.
    expired: Box<[Mutex<HashSet<String>>]>,
    clock: Arc<dyn Clock>,
    /// Which due records are kept, shared by all collections.
    due: Arc<DueRule>,
    /// Present only when the database's write log is on.
    log: Option<LogLink>,
}

/// One shard of a collection, write-locked for a run of writes.
pub(crate) struct ShardWriter<'a> {
    collection: &'a Collection,
    shard: ShardWrite<'a>,
}

impl ShardWriter<'_> {
    /// Replaces the record `key`, which must be of this shard, and logs it. Returns its LSN, or
    /// an error, with nothing changed, if the shard refuses the record.
    pub(crate) fn replace(
        &mut self,
        key: &str,
        fields: &[(&str, &[u8])],
        expires_at: Option<u64>,
    ) -> Result<Option<u64>> {
        self.shard.insert(key, fields)?;
        if expires_at.is_some() {
            self.shard.set_expiry(key, expires_at);
        }
        Ok(self.collection.log_put(key, fields, expires_at))
    }

    /// The expiry of the record `key` in milliseconds since the Unix epoch, the inner `None` for
    /// one that never expires; `None` if there is no record.
    pub(crate) fn expiry(&self, key: &str) -> Option<Option<u64>> {
        self.shard.expiry(key)
    }
}

/// A query after stage 6: the paged rows, or the groups of every shard, not reduced.
enum Run {
    /// Groups of each shard with partial aggregates, and the query's grouping plan.
    Groups(Vec<Vec<(GroupValues, GroupAcc)>>, GroupPlan),
    /// The total and the page's candidates (rows copied), each with its shard index.
    Sorted(u64, Vec<(usize, Candidate)>),
    /// The total and the page's rows of an unsorted query.
    Rows(u64, Vec<Row>),
    /// The total and the page's rows of a query ordered by score, and the statistics it was
    /// scored with.
    Scored(u64, Vec<Row>, Arc<ScoreStats>),
}

struct ShardRows {
    total: u64,
    /// Unsorted rows (neither sort fields nor an order by key).
    rows: Vec<Row>,
    /// Sorted candidates with their sort values (T008); rows are copied later (T019).
    sorted: Vec<Candidate>,
    /// Unsorted matches whose rows are copied later, only for the page (T022).
    ids: Vec<RecordId>,
    /// The shard's write counter when it was read (see `Shard::epoch`).
    epoch: u64,
    /// Groups with partial aggregates (T009); only for grouped queries.
    groups: Vec<(GroupValues, GroupAcc)>,
}

/// The shard of `key` among `shards`, for a collection whose hash seed is `seed`.
///
/// The algorithm is fixed (a seeded multiply-and-rotate hash of the key's bytes) and part
/// of the snapshot format: a snapshot stores the seed and shard count, so that
/// [`Database::restore`](crate::db::Database::restore) can tell which shard of the
/// snapshotted collection any key belonged to, even a key that was never stored. The
/// seed is random per collection but is not secret: it is written to every snapshot, so
/// whoever can read a snapshot can craft keys that share a shard (slower, never wrong).
/// The hash is not a cryptographic PRF.
pub(crate) fn shard_of(seed: u64, shards: usize, key: &str) -> usize {
    const K: u64 = 0x9E37_79B9_7F4A_7C15;
    let bytes = key.as_bytes();
    let mut h = seed ^ (bytes.len() as u64).wrapping_mul(K);
    let (words, rest) = bytes.as_chunks::<8>();
    for word in words {
        h = (h ^ u64::from_le_bytes(*word))
            .wrapping_mul(K)
            .rotate_left(29);
    }
    if !rest.is_empty() {
        let mut word = [0u8; 8];
        word[..rest.len()].copy_from_slice(rest);
        h = (h ^ u64::from_le_bytes(word))
            .wrapping_mul(K)
            .rotate_left(29);
    }
    // Finalizer (splitmix64) so that every output bit depends on every input bit.
    h = (h ^ (h >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    h ^= h >> 31;
    // `shards` is at least 1 for a collection; 0 maps to shard 0 instead of dividing.
    usize::try_from(h % (shards.max(1) as u64)).unwrap_or(0)
}

impl Collection {
    pub(crate) fn new(
        schema: ResolvedSchema,
        names: Arc<FieldNames>,
        shard_count: NonZeroUsize,
        seed: Option<u64>,
        clock: Arc<dyn Clock>,
        due: Arc<DueRule>,
        log: Option<LogLink>,
    ) -> Self {
        let shards = (0..shard_count.get())
            .map(|_| ShardLock::new(Shard::new(schema.clone(), Arc::clone(&names))))
            .collect();
        let reflected = (0..shard_count.get()).map(|_| AtomicU64::new(0)).collect();
        let expired = (0..shard_count.get()).map(|_| Mutex::default()).collect();
        Self {
            inner: Arc::new(Inner {
                seed: seed.unwrap_or_else(|| RandomState::new().hash_one(0u8)),
                schema,
                names,
                shards,
                reflected,
                expired,
                clock,
                due,
                log,
            }),
            sees_leaving: false,
            from_log: false,
        }
    }

    /// Logs `op(collection name)` if the write log is on. Called with the written
    /// shard's lock held, so that LSNs of one key follow the order of its writes.
    fn log_with(&self, op: impl FnOnce(&str) -> LogOp) -> Option<u64> {
        let link = self.inner.log.as_ref()?;
        link.record(&op(link.name()))
    }

    /// Logs the creation of this collection.
    pub(crate) fn log_created(&self) {
        if let Some(link) = &self.inner.log {
            let fields = self
                .schema()
                .into_iter()
                .map(|(name, field_type)| (name.to_string(), field_type))
                .collect();
            link.created(fields);
        }
    }

    /// Logs the drop of this collection; its handles log nothing afterwards.
    pub(crate) fn log_dropped(&self) {
        if let Some(link) = &self.inner.log {
            link.drop_collection();
        }
    }

    /// Whether the writes to this collection are logged from now on. Turning it on or off is not
    /// logged itself.
    pub(crate) fn set_logged(&self, on: bool) {
        if let Some(link) = &self.inner.log {
            link.set_live(on);
        }
    }

    /// The fields as logged: the same pairs, with numbers of `Numeric` fields in
    /// canonical form. Only called after the write accepted them.
    fn logged_fields(&self, fields: &[(&str, &[u8])]) -> Vec<(String, Vec<u8>)> {
        fields
            .iter()
            .map(|&(name, value)| {
                let id = self.inner.names.get(name);
                let value = self
                    .canonical_number(id, value)
                    .unwrap_or_else(|| value.to_vec());
                (name.to_owned(), value)
            })
            .collect()
    }

    /// The canonical form of `value` if the field `id` is `Numeric` and it is a number.
    fn canonical_number(&self, id: Option<FieldId>, value: &[u8]) -> Option<Vec<u8>> {
        if id.and_then(|id| self.inner.schema.field_type(id)) != Some(FieldType::Numeric) {
            return None;
        }
        let number = Number::parse(value).ok()?;
        Some(number.to_string().into_bytes())
    }

    /// Logs a record written with `fields` and `expires_at`, if the log is on.
    fn log_put(&self, key: &str, fields: &[(&str, &[u8])], expires_at: Option<u64>) -> Option<u64> {
        // Once it is off nothing is logged, so nothing need be encoded.
        let link = self.inner.log.as_ref().filter(|link| link.is_live())?;
        let fields = fields.iter().map(|&(name, value)| {
            let id = self.inner.names.get(name);
            let value = self
                .canonical_number(id, value)
                .map_or(Cow::Borrowed(value), Cow::Owned);
            (name, value)
        });
        link.record_put(key, fields, expires_at)
    }

    /// Sets or clears the expiry of the record `key` in `shard` and logs it. Returns
    /// whether the record had an expiry and the LSN, or `None` if there is no record.
    fn change_expiry(
        &self,
        shard: &mut Shard,
        key: &str,
        expires_at: Option<u64>,
    ) -> Option<(bool, Option<u64>)> {
        let previous = shard.set_expiry(key, expires_at)?;
        let lsn = match expires_at {
            Some(expires_at) => self.log_with(|collection| LogOp::Expire {
                collection: collection.to_owned(),
                key: key.to_owned(),
                expires_at,
            }),
            // Removing an expiry that is not there changes nothing.
            None if previous.is_some() => self.log_with(|collection| LogOp::Persist {
                collection: collection.to_owned(),
                key: key.to_owned(),
            }),
            None => None,
        };
        Some((previous.is_some(), lsn))
    }

    /// Sets (`Some`) or clears (`None`) the expiry of the live record `key`, given as
    /// an absolute time in milliseconds since the Unix epoch. Returns whether there
    /// was a live record. Used to apply log entries.
    pub(crate) fn set_expires_at(&self, key: &str, expires_at: Option<u64>) -> bool {
        self.write_key(key, |shard, _| {
            self.change_expiry(shard, key, expires_at).is_some()
        })
    }

    pub(crate) fn shard_index(&self, key: &str) -> usize {
        shard_of(self.inner.seed, self.inner.shards.len(), key)
    }

    /// The seed of this collection's key-to-shard hash, for snapshots.
    pub(crate) fn hash_seed(&self) -> u64 {
        self.inner.seed
    }

    /// The clock's current time in whole milliseconds since the Unix epoch.
    pub(crate) fn now(&self) -> u64 {
        to_millis(self.inner.clock.now())
    }

    /// What a read through this handle that starts now sees.
    fn view(&self) -> View {
        View {
            now: self.now(),
            leaving: self.sees_leaving,
        }
    }

    /// The expiry time `ttl` from `now`, capped at the end of the year 9999.
    fn expires_at(now: u64, ttl: Duration) -> u64 {
        now.saturating_add(duration_millis(ttl)).min(MAX_MILLIS)
    }

    fn read_key<T>(&self, key: &str, read: impl FnOnce(&Shard, View) -> T) -> T {
        read(
            &self.inner.shards[self.shard_index(key)].query_read(),
            self.view(),
        )
    }

    pub(crate) fn read_key_until<T>(
        &self,
        key: &str,
        deadline: Deadline,
        read: impl FnOnce(&Shard, View) -> T,
    ) -> Result<T> {
        let shard = self.inner.shards[self.shard_index(key)].query_read_until(deadline)?;
        Ok(read(&shard, self.view()))
    }

    /// Write-locks the key's shard and first removes the shard's due records, so the
    /// write sees a due record as missing.
    fn write_key<T>(&self, key: &str, write: impl FnOnce(&mut Shard, u64) -> T) -> T {
        let mut shard = self.inner.shards[self.shard_index(key)].write();
        // Read the clock only once the lock is held, so a record that became due
        // while this write waited is removed first.
        let now = self.now();
        self.remove_due_before_write(&mut shard, now);
        write(&mut shard, now)
    }

    /// Leaves every record whose key matches `rule` out of every read, now and when it is
    /// written later, until [`clear_leaving`](Self::clear_leaving). Reads, counts, scores and
    /// lists answer as if the collection never had those records. A new rule replaces the
    /// one before.
    ///
    /// Only [`with_leaving`](Self::with_leaving) still sees them. Writes work on them as on any
    /// record (`delete` returns `true`), they expire, and snapshots keep them. The rule itself is
    /// in no snapshot and no log entry. It must always answer the same for the same key; it runs
    /// under a shard's lock, so it must be quick and not use the collection.
    ///
    /// Each shard is marked in one step under its write lock, one shard after the other. A read
    /// that runs meanwhile can see the leaving records of some shards.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config::default());
    /// let items = db.create_collection("items", Schema::new())?;
    /// items.insert("old:1", &[])?;
    /// items.insert("new:1", &[])?;
    ///
    /// items.set_leaving(|key| key.starts_with("old:"));
    /// assert_eq!((items.len(), items.exists("old:1")), (1, false));
    /// assert!(items.with_leaving().exists("old:1"));
    ///
    /// while items.remove_leaving(100) > 0 {}
    /// items.clear_leaving();
    /// assert!(!items.exists("old:1"));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn set_leaving(&self, rule: impl Fn(&str) -> bool + Send + Sync + 'static) {
        self.set_leaving_rule(Arc::new(rule));
    }

    /// [`set_leaving`](Self::set_leaving) with a rule another collection may share.
    pub(crate) fn set_leaving_rule(&self, rule: LeavingRule) {
        for shard in &self.inner.shards {
            shard.write().set_leaving(Some(Arc::clone(&rule)));
        }
    }

    /// The rule of [`set_leaving`](Self::set_leaving), if one is set.
    pub(crate) fn leaving_rule(&self) -> Option<LeavingRule> {
        self.inner.shards.first()?.read().leaving_rule()
    }

    /// Forgets the rule of [`set_leaving`](Self::set_leaving): reads see the records again that
    /// it left out and that are still stored.
    pub fn clear_leaving(&self) {
        for shard in &self.inner.shards {
            shard.write().set_leaving(None);
        }
    }

    /// A handle to the same collection whose reads also see the records that are
    /// [leaving](Self::set_leaving).
    pub fn with_leaving(&self) -> Collection {
        Collection {
            sees_leaving: true,
            ..self.clone()
        }
    }

    /// A handle to the same collection for writes that come from the log or a snapshot of another
    /// database: they find the records that are due but [kept](crate::db::Database::keep_due).
    pub(crate) fn as_logged(&self) -> Collection {
        Collection {
            from_log: true,
            ..self.clone()
        }
    }

    /// The records that are due at this time may be removed; those due later are kept.
    fn removal_time(&self) -> u64 {
        self.inner.due.removal_time(self.now())
    }

    /// Removes every record that is due at `time`, whatever the clock says by now, at most `batch`
    /// under one lock. Each shard is locked once at least, so every write that runs now, and has
    /// read the clock already, is logged afterwards.
    pub(crate) fn remove_due_at(&self, time: u64, batch: usize) {
        for shard in &self.inner.shards {
            while shard.read().has_due(time) {
                shard.write().remove_due(time, batch.max(1));
            }
        }
    }

    /// Removes the due records of `shard` before a write through this handle, unless they are
    /// kept and the write is one that must find them.
    fn remove_due_before_write(&self, shard: &mut Shard, now: u64) {
        let now = if self.from_log {
            self.removal_time()
        } else {
            now
        };
        shard.remove_due(now, usize::MAX);
    }

    /// Write-locks shard number `shard`, removing nothing.
    pub(crate) fn lock_shard(&self, shard: usize) -> ShardWrite<'_> {
        self.inner.shards[shard].write()
    }

    /// As [`lock_shard`](Self::lock_shard), but `None` if a snapshot holds the shard.
    pub(crate) fn lock_shard_unless_snapshot(&self, shard: usize) -> Option<ShardWrite<'_>> {
        self.inner.shards[shard].write_unless_snapshot()
    }

    /// Holds shard `shard` as a snapshot does.
    #[cfg(test)]
    pub(crate) fn hold_as_snapshot(
        &self,
        shard: usize,
    ) -> impl std::ops::Deref<Target = Shard> + '_ {
        self.inner.shards[shard].snapshot_read()
    }

    /// Whether its writes are logged.
    pub(crate) fn is_logged(&self) -> bool {
        self.inner.log.as_ref().is_some_and(LogLink::is_live)
    }

    /// What every write of a logged change does first in its shard.
    pub(crate) fn remove_due_before_logged_write(&self, shard: &mut Shard) {
        shard.remove_due(self.removal_time(), usize::MAX);
    }

    /// Deletes at most `budget` of the records that are [leaving](Self::set_leaving) and returns
    /// how many: less than `budget` once none is left. Each is an ordinary delete, in the write
    /// log too. A shard's write lock is held for a small batch at a time, so reads and writes go
    /// on in between.
    pub fn remove_leaving(&self, budget: usize) -> usize {
        let mut removed = 0;
        for shard in &self.inner.shards {
            while removed < budget && shard.read().has_leaving() {
                let mut shard = shard.write();
                for key in shard.leaving_keys(LEAVING_BATCH.min(budget - removed)) {
                    self.delete_logged(&mut shard, &key);
                    removed += 1;
                }
            }
        }
        removed
    }

    /// The bytes that nothing uses in the tables of each shard, for the shards where a copy
    /// without them [is worth it](crate::shard::Room::worth_freeing), with the shard's index.
    pub(crate) fn unused_room(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let shards = self.inner.shards.iter().enumerate();
        shards.filter_map(|(index, shard)| Some((shard.read().room().worth_freeing()?, index)))
    }

    /// Replaces shard `index` by a copy without unused room, if that is
    /// [worth it](crate::shard::Room::worth_freeing), and returns whether it did; it gives up when
    /// `stop` says so. Reads go on. Writes wait for a step of the copy, which takes a few milliseconds,
    /// or [longer](Pace) if there are so many that the copy would not end.
    pub(crate) fn free_unused_room(&self, index: usize, stop: impl Fn() -> bool) -> Freed {
        self.free_at_pace(index, stop, Pace::new())
    }

    /// [`free_unused_room`](Self::free_unused_room) with steps as long as `pace` says.
    fn free_at_pace(&self, index: usize, stop: impl Fn() -> bool, mut pace: Pace) -> Freed {
        let Some(lock) = self.inner.shards.get(index) else {
            return Freed::Nothing;
        };
        let Some(mut copy) = lock.write().begin_copy() else {
            return Freed::Nothing;
        };
        // Also after a panic: the shard would note its changes forever.
        let mut begun = Begun(Some(lock));
        let mut released = Instant::now();
        loop {
            let shard = lock.copy_read();
            let left = copy.left(&shard);
            let Some(time) = pace.next(left, released.elapsed()) else {
                return Freed::Behind;
            };
            let started = Instant::now();
            let all = loop {
                if stop() {
                    return Freed::Nothing;
                }
                match copy.step(&shard, COPY_STEP) {
                    Err(_) => return Freed::Nothing,
                    Ok(true) => break true,
                    Ok(false) if started.elapsed() >= time => break false,
                    Ok(false) => {}
                }
            };
            if !all {
                pace.stepped(left, copy.left(&shard));
                shard.release();
                released = Instant::now();
                continue;
            }
            // No write comes in between, so nothing is left to copy.
            let mut shard = shard.into_write();
            let Ok(old) = copy.finish(&mut shard) else {
                drop(shard);
                return Freed::Nothing;
            };
            drop(shard);
            begun.0 = None;
            // This takes a while, and nothing waits for it.
            drop(old);
            return Freed::Done;
        }
    }

    /// The key of some leaving record, if there is one.
    pub(crate) fn leaving_key(&self) -> Option<Arc<str>> {
        let mut shards = self.inner.shards.iter();
        shards.find_map(|shard| shard.read().leaving_keys(1).pop())
    }

    /// The collection's declared schema: its indexed fields and their types, in the
    /// order they were declared. Fields that are only stored are not part of
    /// the schema. Works for a collection restored from a snapshot too.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::{FieldType, Schema};
    ///
    /// let db = Database::new(Config::default());
    /// let items = db.create_collection("items", Schema::new().text("color").numeric("price"))?;
    /// let schema = items.schema();
    /// assert_eq!(schema.len(), 2);
    /// assert_eq!((&*schema[0].0, schema[0].1.clone()), ("color", FieldType::Text));
    /// assert_eq!((&*schema[1].0, schema[1].1.clone()), ("price", FieldType::Numeric));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn schema(&self) -> Vec<(Arc<str>, FieldType)> {
        self.inner
            .schema
            .fields()
            .filter_map(|(id, field_type)| Some((self.inner.names.name(id)?, field_type)))
            .collect()
    }

    /// The number of shards.
    pub fn shard_count(&self) -> usize {
        self.inner.shards.len()
    }

    /// A page of the collection's keys, for a scan that must return every key present for
    /// its whole duration. Looks at the live records of shard `shard` from position `from` on,
    /// at most `limit` of them (one at least), and returns the keys of those not expired, with
    /// the position to continue from in that shard (`None` once the shard has no more).
    /// Continuing from the returned position until every shard is done returns each key that
    /// existed throughout exactly once; a key written or deleted meanwhile may or may not be
    /// returned. A shard out of range has nothing.
    ///
    /// Fails with [`Error::OutdatedPosition`] if the shard's
    /// [unused memory was freed](crate::db::Database::free_unused_memory) since `from` was
    /// returned. Then drop the keys that you have of this shard, and begin it again from
    /// [`KeyPosition::default`], which is never refused.
    /// [`matching_keys`](Self::matching_keys) does so by itself.
    ///
    /// ```
    /// use rations::collection::KeyPosition;
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    /// use rations::Error;
    ///
    /// let db = Database::new(Config::default());
    /// let c = db.create_collection("c", Schema::new())?;
    /// for i in 0..100 {
    ///     c.insert(&format!("k{i}"), &[])?;
    /// }
    /// let mut seen = Vec::new();
    /// for shard in 0..c.shard_count() {
    ///     let mut of_shard = Vec::new();
    ///     let mut from = Some(KeyPosition::default());
    ///     while let Some(at) = from {
    ///         match c.scan_keys(shard, at, 7) {
    ///             Ok((keys, next)) => {
    ///                 of_shard.extend(keys);
    ///                 from = next;
    ///             }
    ///             Err(Error::OutdatedPosition) => {
    ///                 of_shard.clear();
    ///                 from = Some(KeyPosition::default());
    ///             }
    ///             Err(other) => return Err(other),
    ///         }
    ///     }
    ///     seen.append(&mut of_shard);
    /// }
    /// seen.sort();
    /// assert_eq!(seen.len(), 100);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn scan_keys(
        &self,
        shard: usize,
        from: KeyPosition,
        limit: usize,
    ) -> Result<(Vec<String>, Option<KeyPosition>)> {
        let Some(lock) = self.inner.shards.get(shard) else {
            return Ok((Vec::new(), None));
        };
        // One lock for the check and the page: no copy can come in between.
        let shard = lock.query_read();
        let numbering = shard.numbering();
        if from.numbering.is_some_and(|old| old != numbering) {
            return Err(Error::OutdatedPosition);
        }
        let (keys, next) = shard.scan_keys_at(from.record, limit, self.view());
        drop(shard);
        let next = next.map(|record| KeyPosition {
            record,
            numbering: Some(numbering),
        });
        Ok((keys.iter().map(|k| k.to_string()).collect(), next))
    }

    /// The keys of shard `shard` that `matches`, in record id order: each one that existed for the
    /// whole call exactly once, also if the shard's
    /// [unused memory is freed](crate::db::Database::free_unused_memory) meanwhile; a key written
    /// or deleted meanwhile may or may not be returned. A shard out of range has none.
    ///
    /// Takes the shard's read lock for a few thousand records at a time. `matches` is called
    /// outside of it.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config::default());
    /// let c = db.create_collection("c", Schema::new())?;
    /// for i in 0..100 {
    ///     c.insert(&format!("k{i}"), &[])?;
    /// }
    /// let shards = 0..c.shard_count();
    /// let found = shards.flat_map(|shard| c.matching_keys(shard, |key| key.ends_with('7')));
    /// assert_eq!(found.count(), 10);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn matching_keys(&self, shard: usize, matches: impl Fn(&str) -> bool) -> Vec<String> {
        // No key listing takes more than `usize::MAX` bytes, so it cannot fail.
        self.matching_keys_within(shard, matches, usize::MAX)
            .unwrap_or_default()
    }

    /// [`matching_keys`](Self::matching_keys) that fails with [`Error::ReplyTooLarge`] as soon as
    /// the keys found take more than `max_bytes`. To hold the keys of several shards to one
    /// limit, give each call what the ones before it left.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config { shards_per_collection: 1.try_into()?, ..Config::default() });
    /// let c = db.create_collection("c", Schema::new())?;
    /// c.insert("key", &[])?;
    /// assert_eq!(c.matching_keys_within(0, |_| true, 3)?, ["key"]);
    /// assert!(c.matching_keys_within(0, |_| true, 2).is_err());
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn matching_keys_within(
        &self,
        shard: usize,
        matches: impl Fn(&str) -> bool,
        max_bytes: usize,
    ) -> Result<Vec<String>> {
        const PAGE: usize = 4096;
        let Some(lock) = self.inner.shards.get(shard) else {
            return Ok(Vec::new());
        };
        let mut found = Vec::new();
        let mut meter = Meter::new(max_bytes);
        let mut from = Some(0);
        let mut numbering = None;
        while let Some(at) = from {
            let shard = lock.query_read();
            if *numbering.get_or_insert(shard.numbering()) != shard.numbering() {
                // `at` names another record now.
                found.clear();
                meter = Meter::new(max_bytes);
                numbering = None;
                from = Some(0);
                continue;
            }
            let (keys, next) = shard.scan_keys_at(at, PAGE, self.view());
            drop(shard);
            let keys = keys.iter().filter(|key| matches(key));
            for key in keys {
                meter.add(key.len())?;
                found.push(key.to_string());
            }
            from = next;
        }
        Ok(found)
    }

    /// The distinct tokens of the [tag](crate::schema::FieldType::Tag) field `field` that
    /// the records hold, in byte-wise order: each as the field's index keeps it, so folded
    /// to lower case unless the field is [case-sensitive](crate::schema::TagOptions::case_sensitive), and
    /// the whole value for a [whole-value](crate::schema::TagOptions::whole) field
    /// (T116). The list is exact, as queries are: a token goes as soon as no live record
    /// holds it, also when its last record has expired but is not removed yet.
    /// Each shard is read at one consistent moment under its read lock.
    ///
    /// Fails with [`Error::UnknownField`] for a field that is
    /// not indexed, and [`Error::WrongFieldType`] for one
    /// that is not a tag field.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::{Schema, TagOptions};
    ///
    /// let db = Database::new(Config::default());
    /// let items = db.create_collection("items", Schema::new().tag("colors", TagOptions::default()))?;
    /// items.insert("a", &[("colors", b"Red, blue")])?;
    /// items.insert("b", &[("colors", b"red,green")])?;
    /// assert_eq!(items.tag_tokens("colors")?, [&b"blue"[..], b"green", b"red"]);
    /// items.delete("b");
    /// assert_eq!(items.tag_tokens("colors")?, [&b"blue"[..], b"red"]);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn tag_tokens(&self, field: &str) -> Result<Vec<Vec<u8>>> {
        let view = self.view();
        let mut tokens = BTreeSet::new();
        for shard in &self.inner.shards {
            tokens.extend(shard.query_read().tag_tokens_at(field, view)?);
        }
        Ok(tokens.into_iter().collect())
    }

    /// Visits the live records of shard `index`, and those that are due but
    /// [kept](crate::db::Database::keep_due), under that shard's read lock only
    ///: no other shard is locked, and readers are never blocked. Returns the
    /// LSN the visited state reflects (0 with the log off): entries are logged under the
    /// shard's write lock, so every entry for this shard up to it is in the visited
    /// records and none after it. While the log has not reached what the shard holds from a
    /// loaded snapshot ([`set_reflected`](Self::set_reflected)), it is the LSN of that.
    pub(crate) fn export_shard(&self, index: usize, visit: impl FnMut(&ExportedRecord<'_>)) -> u64 {
        self.export_shard_and_expired(index, visit).0
    }

    /// [`export_shard`](Self::export_shard), which also returns the keys of this shard that
    /// [`add_expired`](Self::add_expired) named and that `visit` was given no record of: there is
    /// none, or it is due and left out.
    pub(crate) fn export_shard_and_expired(
        &self,
        index: usize,
        visit: impl FnMut(&ExportedRecord<'_>),
    ) -> (u64, Vec<String>) {
        let Some(shard) = self.inner.shards.get(index) else {
            return (0, Vec::new());
        };
        let shard = shard.snapshot_read();
        // Before the log: it has reached this LSN by the time the mark is taken away.
        let reflected = self.inner.reflected.get(index);
        let reflected = reflected.map_or(0, |lsn| lsn.load(Ordering::Acquire));
        let lsn = self.inner.log.as_ref().map_or(0, LogLink::latest);
        let removal_time = self.removal_time();
        shard.export(removal_time, 1, visit);
        let expired = self.inner.expired.get(index).map_or_else(Vec::new, |keys| {
            let keys = keys.lock();
            let left_out = |expiry: Option<u64>| expiry.is_some_and(|at| at <= removal_time);
            let gone = keys
                .iter()
                .filter(|key| shard.expiry(key).is_none_or(left_out));
            gone.cloned().collect()
        });
        (lsn.max(reflected), expired)
    }

    /// Says that a loaded snapshot had a record `key` that had expired when it was loaded.
    pub(crate) fn add_expired(&self, key: &str) {
        if let Some(keys) = self.inner.expired.get(self.shard_index(key)) {
            keys.lock().insert(key.to_owned());
        }
    }

    /// Takes away what [`add_expired`](Self::add_expired) kept for `key`.
    pub(crate) fn forget_expired(&self, key: &str) {
        if let Some(keys) = self.inner.expired.get(self.shard_index(key)) {
            keys.lock().remove(key);
        }
    }

    /// Takes away everything that [`add_expired`](Self::add_expired) kept.
    pub(crate) fn clear_expired(&self) {
        for keys in &self.inner.expired {
            std::mem::take(&mut *keys.lock());
        }
    }

    /// Gives this collection what [`add_expired`](Self::add_expired) kept in `old`.
    pub(crate) fn take_over_expired(&self, old: &Self) {
        for keys in &old.inner.expired {
            for key in keys.lock().iter() {
                self.add_expired(key);
            }
        }
    }

    /// Says that each shard `i` holds changes up to `lsns[i]` from a loaded snapshot, or with no
    /// `lsns` that there is nothing of that kind any more.
    pub(crate) fn set_reflected(&self, lsns: &[u64]) {
        for (index, reflected) in self.inner.reflected.iter().enumerate() {
            let lsn = lsns.get(index).copied().unwrap_or(0);
            reflected.store(lsn, Ordering::Release);
        }
    }

    /// Visits an evenly spread sample of about `samples` record slots of shard `index`
    /// under its read lock (free slots and due records are skipped, so fewer records may
    /// be visited) and returns how many records the shard stores, so a snapshot can size
    /// its buffer before the real export (T061).
    pub(crate) fn sample_shard(
        &self,
        index: usize,
        samples: usize,
        visit: impl FnMut(&ExportedRecord<'_>),
    ) -> usize {
        let Some(shard) = self.inner.shards.get(index) else {
            return 0;
        };
        let shard = shard.snapshot_read();
        shard.export(self.now(), shard.sample_step(samples), visit);
        shard.len()
    }

    /// [`export_shard`](Self::export_shard) through the old, allocating export (tests
    /// only, as the reference for byte-identical snapshots).
    #[cfg(test)]
    pub(crate) fn export_shard_owned(
        &self,
        index: usize,
        visit: impl FnMut(&str, Vec<(Arc<str>, Vec<u8>)>, Option<u64>),
    ) -> u64 {
        let Some(shard) = self.inner.shards.get(index) else {
            return 0;
        };
        let shard = shard.snapshot_read();
        let lsn = self.inner.log.as_ref().map_or(0, LogLink::latest);
        shard.export_owned(self.now(), visit);
        lsn
    }

    /// Inserts a record read from a snapshot, with its absolute expiry time in
    /// milliseconds since the Unix epoch. The caller has already dropped expired ones.
    pub(crate) fn restore(
        &self,
        key: &str,
        fields: &[(&str, &[u8])],
        expires_at: Option<u64>,
    ) -> Result<()> {
        self.write_key(key, |shard, _| {
            shard.insert(key, fields)?;
            shard.set_expiry(key, expires_at);
            self.log_put(key, fields, expires_at);
            Ok(())
        })
    }

    /// Bulk-builds each destination shard once, retaining absolute snapshot expiries.
    pub(crate) fn restore_records(
        &self,
        records: impl Iterator<Item = crate::snapshot::ParsedRecord>,
    ) -> Result<()> {
        let mut groups: Vec<Vec<_>> = (0..self.shard_count()).map(|_| Vec::new()).collect();
        for (position, record) in records.enumerate() {
            let shard = self.shard_index(&record.key);
            self.inner.shards[shard]
                .read()
                .intern_new_names(&record.fields);
            groups[shard].push((position, record.key, record.fields, record.expires_at));
        }
        let rejected = self
            .load_shards(groups)
            .into_iter()
            .flat_map(|(_, rejected)| rejected)
            .min_by_key(|(position, _, _)| *position);
        match rejected {
            Some((_, _, error)) => Err(error),
            None => Ok(()),
        }
    }

    /// Inserts records read from a snapshot file, with their absolute expiry times. Those of several
    /// shards are inserted side by side on `pool`; without it, or if they are all of one shard, the
    /// calling thread does it. It never needs the global pool, whose threads may all wait for the load.
    pub(crate) fn restore_batch(
        &self,
        batch: &crate::snapshot::Batch,
        pool: Option<&rayon::ThreadPool>,
    ) -> Result<()> {
        let fields = batch.fields();
        let mut groups: Vec<(Vec<RecordInput<'_>>, Vec<Option<u64>>)> = Vec::new();
        groups.resize_with(self.shard_count(), Default::default);
        let mut before: &[(&str, &[u8])] = &[];
        for (key, expires_at, range) in batch.records() {
            let fields = &fields[range];
            let shard = self.shard_index(key);
            // Most records have the names of the one before.
            if !fields.iter().map(|f| f.0).eq(before.iter().map(|f| f.0)) {
                let known = |(name, _): &(&str, _)| self.inner.names.get(name).is_some();
                // Only then the lock, which another thread that loads may hold for long.
                if !fields.iter().all(known) {
                    self.inner.shards[shard].read().intern_new_names(fields);
                }
                before = fields;
            }
            groups[shard].0.push((key, fields));
            groups[shard].1.push(expires_at);
        }
        let filled: Vec<_> = (groups.into_iter().enumerate())
            .filter(|(_, (inputs, _))| !inputs.is_empty())
            .collect();
        let load = |(shard, (inputs, expiries)): (usize, (Vec<_>, Vec<_>))| {
            let outcomes = self.load_inputs(shard, &inputs, &expiries);
            outcomes.into_iter().collect()
        };
        match pool.filter(|_| filled.len() > 1) {
            Some(pool) => pool.install(|| filled.into_par_iter().try_for_each(load)),
            None => filled.into_iter().try_for_each(load),
        }
    }

    /// About how much memory the collection takes: its records, and what only searches use.
    ///
    /// It is an estimate, made when it is asked for from a sample of at most about 1,024 entries
    /// of each dictionary of each shard. With 100,000 records or more it is usually within 15% of
    /// the real memory, and with few records it can be far off. If only one or two entries in a
    /// thousand are very large, they count only where the sample meets them, so the estimate can
    /// be too low by the memory of the others. Records that are due or
    /// [leaving](Self::set_leaving) count until they are deleted. The write log and the field
    /// names are left out.
    ///
    /// Each shard is read-locked once, for a short time.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config::default());
    /// let items = db.create_collection("items", Schema::new().text("name"))?;
    /// assert_eq!(items.memory_estimate().data_bytes, 0);
    /// items.insert("a", &[("name", b"red")])?;
    /// items.insert("b", &[("name", b"red")])?;
    /// let size = items.memory_estimate();
    /// assert!(size.data_bytes > 0 && size.index_bytes > 0);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn memory_estimate(&self) -> MemoryEstimate {
        let mut total = MemoryEstimate::default();
        for shard in &self.inner.shards {
            total += shard.query_read().memory_estimate();
        }
        total
    }

    /// Records stored, due or not (tests only).
    #[cfg(test)]
    pub(crate) fn stored_len(&self) -> usize {
        self.inner.shards.iter().map(|s| s.read().len()).sum()
    }

    /// Removes records due now, at most `batch` per shard-lock acquisition, taking
    /// each shard's write lock only briefly. Returns how many were removed. Used by
    /// the database's expiry thread; it reads only the shards' expiry queues. Removes none while
    /// they are [kept](crate::db::Database::keep_due).
    pub(crate) fn remove_due(&self, batch: usize) -> usize {
        let batch = batch.max(1);
        let mut removed = 0;
        for shard in self.inner.shards.iter() {
            while shard.read().has_due(self.removal_time()) {
                let done = shard.write().remove_due(self.removal_time(), batch);
                removed += done;
                if done == 0 {
                    break; // the clock stepped back, or the records are kept now
                }
            }
        }
        removed
    }

    /// Like [`insert`](Self::insert), and the record expires `ttl` from now.
    ///
    /// A `ttl` of zero makes the record expired at once. Expiry times are whole
    /// milliseconds and are capped at the end of the year 9999.
    pub fn insert_with_ttl(
        &self,
        key: &str,
        fields: &[(&str, &[u8])],
        ttl: Duration,
    ) -> Result<()> {
        self.insert_with_ttl_lsn(key, fields, ttl).map(|_| ())
    }

    /// Like [`Self::insert_with_ttl`], also reporting the LSN assigned by this write.
    /// The LSN is `None` when this call appends no log entry.
    pub fn insert_with_ttl_lsn(
        &self,
        key: &str,
        fields: &[(&str, &[u8])],
        ttl: Duration,
    ) -> Result<Option<u64>> {
        self.write_key(key, |shard, now| {
            shard.insert(key, fields)?;
            let expires_at = Some(Self::expires_at(now, ttl));
            shard.set_expiry(key, expires_at);
            Ok(self.log_put(key, fields, expires_at))
        })
    }

    /// Like [`insert`](Self::insert), and the record expires at the absolute time `at`
    ///.
    ///
    /// A time that is not in the future makes the record expired at once. `at` is
    /// stored as whole milliseconds since the Unix epoch, exactly as given and not
    /// measured against the collection's clock; times before the epoch read as the
    /// epoch, and times past the end of the year 9999 are capped there.
    pub fn insert_expiring_at(
        &self,
        key: &str,
        fields: &[(&str, &[u8])],
        at: SystemTime,
    ) -> Result<()> {
        self.insert_expiring_at_lsn(key, fields, at).map(|_| ())
    }

    /// Like [`Self::insert_expiring_at`], also reporting the LSN assigned by this write.
    /// The LSN is `None` when this call appends no log entry.
    pub fn insert_expiring_at_lsn(
        &self,
        key: &str,
        fields: &[(&str, &[u8])],
        at: SystemTime,
    ) -> Result<Option<u64>> {
        self.write_key(key, |shard, _| {
            shard.insert(key, fields)?;
            let expires_at = Some(to_millis(at));
            shard.set_expiry(key, expires_at);
            Ok(self.log_put(key, fields, expires_at))
        })
    }

    /// Makes the record expire at the absolute time `at`, replacing any earlier expiry.
    /// Returns `false`, changing nothing, if there is no live record `key`.
    ///
    /// The time is stored as given (see [`Self::insert_expiring_at`] for the rounding
    /// and the cap); a time that is not in the future makes the record expired at once.
    pub fn expire_at(&self, key: &str, at: SystemTime) -> bool {
        self.expire_at_lsn(key, at).0
    }

    /// Like [`Self::expire_at`], also reporting the LSN assigned by this write.
    /// The LSN is `None` when this call appends no log entry.
    pub fn expire_at_lsn(&self, key: &str, at: SystemTime) -> (bool, Option<u64>) {
        self.write_key(key, |shard, _| {
            self.change_expiry(shard, key, Some(to_millis(at)))
                .map_or((false, None), |(_, lsn)| (true, lsn))
        })
    }

    /// Makes the record expire `ttl` from now, replacing any earlier expiry. Returns
    /// `false`, changing nothing, if there is no live record `key`.
    pub fn expire(&self, key: &str, ttl: Duration) -> bool {
        self.expire_lsn(key, ttl).0
    }

    /// Like [`Self::expire`], also reporting the LSN assigned by this write.
    /// The LSN is `None` when this call appends no log entry.
    pub fn expire_lsn(&self, key: &str, ttl: Duration) -> (bool, Option<u64>) {
        self.write_key(key, |shard, now| {
            self.change_expiry(shard, key, Some(Self::expires_at(now, ttl)))
                .map_or((false, None), |(_, lsn)| (true, lsn))
        })
    }

    /// Removes the record's expiry. Returns `true` only if a live record had one.
    pub fn persist(&self, key: &str) -> bool {
        self.persist_lsn(key).0
    }

    /// Like [`Self::persist`], also reporting the LSN assigned by this write.
    /// The LSN is `None` when this call appends no log entry.
    pub fn persist_lsn(&self, key: &str) -> (bool, Option<u64>) {
        self.write_key(key, |shard, _| {
            self.change_expiry(shard, key, None).unwrap_or_default()
        })
    }

    /// The time left before the record expires: `None` if there is no live record,
    /// `Some(None)` if it never expires, `Some(Some(left))` otherwise (whole
    /// milliseconds, never zero: a record due now is missing).
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::{Duration, UNIX_EPOCH};
    /// use rations::db::{Config, Database};
    /// use rations::expiry::ManualClock;
    /// use rations::schema::Schema;
    ///
    /// let clock = Arc::new(ManualClock::new(UNIX_EPOCH));
    /// let db = Database::new(Config { clock: clock.clone(), ..Config::default() });
    /// let items = db.create_collection("items", Schema::new())?;
    /// items.insert_with_ttl("lamp", &[], Duration::from_secs(10))?;
    /// assert_eq!(items.ttl("lamp"), Some(Some(Duration::from_secs(10))));
    /// clock.advance(Duration::from_secs(10));
    /// assert!(!items.exists("lamp")); // gone to every read, even before removal
    /// assert_eq!(items.ttl("lamp"), None);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn ttl(&self, key: &str) -> Option<Option<Duration>> {
        self.read_key(key, |shard, view| {
            let expiry = shard.expiry_at(key, view)?;
            Some(expiry.map(|at| Duration::from_millis(at.saturating_sub(view.now))))
        })
    }

    /// Inserts the given fields, replacing any existing record under `key`.
    ///
    /// See [`Shard::insert`] for field validation and duplicate names.
    pub fn insert(&self, key: &str, fields: &[(&str, &[u8])]) -> Result<()> {
        self.insert_lsn(key, fields).map(|_| ())
    }

    /// Like [`Self::insert`], also reporting the LSN assigned by this write.
    /// The LSN is `None` when this call appends no log entry.
    pub fn insert_lsn(&self, key: &str, fields: &[(&str, &[u8])]) -> Result<Option<u64>> {
        self.write_key(key, |shard, _| {
            shard.insert(key, fields)?;
            Ok(self.log_put(key, fields, None))
        })
    }

    /// Merges the fields into the record under `key`, creating it if missing.
    ///
    /// See [`Shard::set_fields`] for field validation and duplicate names.
    pub fn set_fields(&self, key: &str, fields: &[(&str, &[u8])]) -> Result<()> {
        self.set_fields_lsn(key, fields).map(|_| ())
    }

    /// Like [`Self::set_fields`], also reporting the LSN assigned by this write.
    /// The LSN is `None` when this call appends no log entry.
    pub fn set_fields_lsn(&self, key: &str, fields: &[(&str, &[u8])]) -> Result<Option<u64>> {
        self.write_key(key, |shard, _| {
            let is_new = !shard.exists(key);
            if is_new && self.from_log && self.inner.due.refuses_missing() {
                return Err(Error::MissingRecord(key.to_owned()));
            }
            shard.set_fields(key, fields)?;
            if is_new {
                // Whoever applies this may still have a record that was due here: it must not
                // merge into that one.
                return Ok(self.log_put(key, fields, None));
            }
            Ok(self.log_with(|collection| LogOp::SetFields {
                collection: collection.to_owned(),
                key: key.to_owned(),
                fields: self.logged_fields(fields),
            }))
        })
    }

    /// Removes the named fields and returns how many distinct requested fields were
    /// present. The record remains even if its last field is removed.
    pub fn remove_fields(&self, key: &str, names: &[&str]) -> usize {
        self.remove_fields_lsn(key, names).0
    }

    /// Like [`Self::remove_fields`], also reporting the LSN assigned by this write.
    /// The LSN is `None` when this call appends no log entry.
    pub fn remove_fields_lsn(&self, key: &str, names: &[&str]) -> (usize, Option<u64>) {
        self.write_key(key, |shard, _| {
            let removed = shard.remove_fields(key, names);
            let lsn = if removed > 0 {
                self.log_with(|collection| LogOp::RemoveFields {
                    collection: collection.to_owned(),
                    key: key.to_owned(),
                    names: names.iter().map(|&name| name.to_owned()).collect(),
                })
            } else {
                None
            };
            (removed, lsn)
        })
    }

    /// Gets the record's fields, with numeric values in canonical form. Returns `None`
    /// for a missing record and an empty vector for an existing record with no fields.
    /// Field order is unspecified and can differ across replicas.
    pub fn get(&self, key: &str) -> Option<RecordFields> {
        self.read_key(key, |shard, view| shard.get_at(key, view))
    }

    /// Reads one live record field without copying a stored byte value.
    pub(crate) fn with_field<T>(
        &self,
        key: &str,
        name: &str,
        read: impl FnOnce(&[u8]) -> T,
    ) -> Option<T> {
        self.with_field_until(key, name, Deadline::default(), read)
            .ok()
            .flatten()
    }

    pub(crate) fn with_field_until<T>(
        &self,
        key: &str,
        name: &str,
        deadline: Deadline,
        read: impl FnOnce(&[u8]) -> T,
    ) -> Result<Option<T>> {
        let field = self.inner.names.get(name);
        self.read_key_until(key, deadline, |shard, view| {
            let value = shard.field_at(key, field, view)?;
            Some(match value {
                Some(StoredValue::Bytes(bytes)) => read(bytes),
                Some(number) => read(&number.to_bytes()),
                None => read(&[]),
            })
        })
    }

    /// What a BM25 score needs from this collection (T167): its live documents, the lengths of
    /// their words over the word fields `fields` (name and weight each), and how many documents
    /// hold each of `tokens` in any of those fields. Statistics of several partitions add up
    /// with [`ScoreStats::merge`].
    pub fn score_stats(&self, fields: &[(&str, f64)], tokens: &[Vec<u8>]) -> ScoreStats {
        self.stats_over(fields, tokens, false, Deadline::default())
            .unwrap_or_default()
    }

    /// [`score_stats`](Self::score_stats), with `holders_only` over the records that have one of
    /// `fields`.
    fn stats_over(
        &self,
        fields: &[(&str, f64)],
        tokens: &[Vec<u8>],
        holders_only: bool,
        deadline: Deadline,
    ) -> Result<ScoreStats> {
        deadline.check()?;
        let view = self.view();
        let mut stats = ScoreStats::new();
        let mut holders = vec![0; tokens.len()];
        for shard in self.inner.shards.iter() {
            stats.merge(&shard.read_until(deadline)?.score_stats_at(
                fields,
                tokens,
                holders_only,
                view,
                &mut holders,
                deadline,
            )?);
        }
        for (i, (token, docs)) in tokens.iter().zip(holders).enumerate() {
            deadline.at(i)?;
            stats.add_term(token, docs);
        }
        deadline.check()?;
        Ok(stats)
    }

    /// The words of the record `key` over the word fields `fields` (name and weight each), as
    /// a BM25 score counts them (T167). `None` if there is no such record.
    pub fn doc_terms(&self, key: &str, fields: &[(&str, f64)]) -> Option<DocTerms> {
        self.read_key(key, |shard, view| shard.doc_terms_at(key, fields, view))
    }

    /// Deletes the record and returns whether it existed.
    pub fn delete(&self, key: &str) -> bool {
        self.delete_lsn(key).0
    }

    /// Like [`Self::delete`], also reporting the LSN assigned by this write.
    /// The LSN is `None` when this call appends no log entry.
    pub fn delete_lsn(&self, key: &str) -> (bool, Option<u64>) {
        self.write_key(key, |shard, _| self.delete_logged(shard, key))
    }

    /// Deletes `key` from `shard` and logs it if it existed.
    fn delete_logged(&self, shard: &mut Shard, key: &str) -> (bool, Option<u64>) {
        let deleted = shard.delete(key);
        let lsn = if deleted {
            self.log_with(|collection| LogOp::Delete {
                collection: collection.to_owned(),
                key: key.to_owned(),
            })
        } else {
            None
        };
        (deleted, lsn)
    }

    /// Returns whether the record exists.
    pub fn exists(&self, key: &str) -> bool {
        self.read_key(key, |shard, view| shard.exists_at(key, view))
    }

    /// Inserts or replaces records, returning one result per input in input order.
    ///
    /// Each affected shard is write-locked once. The batch is not atomic:
    /// failures do not stop other inserts, and for repeated keys the last successful
    /// insert wins.
    pub fn insert_many(&self, records: &[RecordInput<'_>]) -> Vec<Result<()>> {
        let mut outcomes = Vec::with_capacity(records.len());
        outcomes.resize_with(records.len(), || Ok(()));
        for (shard, positions) in self.batch_positions(records.iter().map(|(key, _)| *key)) {
            let mut shard = self.inner.shards[shard].write();
            shard.remove_due(self.now(), usize::MAX);
            for i in positions {
                let (key, fields) = records[i];
                outcomes[i] = shard.insert(key, fields);
                if outcomes[i].is_ok() {
                    self.log_put(key, fields, None);
                }
            }
        }
        outcomes
    }

    /// Loads many records fast, with the same result as calling
    /// [`insert`](Self::insert) for each record in input order. One difference: a
    /// record rejected with [`Error::DictionaryFull`] can leave its new field names
    /// interned, where `insert` adds none.
    ///
    /// Records are read in chunks of [`BatchOptions::chunk_size`]. Each chunk is split
    /// by shard and the shards are loaded in parallel, each under one write-lock
    /// acquisition; a shard that has never held a record is built in bulk. A rejected
    /// record (for example a bad number) does not stop the rest and is reported in
    /// [`LoadReport::rejected`]. For repeated keys the last accepted record wins. The
    /// load is not atomic: readers may see some records before others.
    ///
    /// Each record is `(key, fields, ttl)`: with a `ttl` it expires that long after it
    /// is read from the iterator (the clock is read once per chunk), as with [`insert_with_ttl`](Self::insert_with_ttl);
    /// with `None` it never expires (any expiry of a record it replaces is cleared).
    ///
    /// ```
    /// use rations::bulk::BatchOptions;
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config::default());
    /// let items = db.create_collection("items", Schema::new().numeric("price"))?;
    /// let records = (0..1000).map(|n| (format!("item:{n}"), [("price", n.to_string())], None));
    /// let report = items.insert_batch(records, BatchOptions::default());
    /// assert_eq!(report.loaded, 1000);
    ///
    /// let report = items.insert_batch([("bad", [("price", "cheap")], None)], BatchOptions::default());
    /// assert_eq!(report.loaded, 0);
    /// assert_eq!(report.rejected[0].0, "bad");
    /// assert_eq!(items.len(), 1000);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn insert_batch<I, K, F, N, V>(&self, records: I, options: BatchOptions) -> LoadReport
    where
        I: IntoIterator<Item = (K, F, Option<Duration>)>,
        K: AsRef<str> + Send,
        F: IntoIterator<Item = (N, V)>,
        N: AsRef<str> + Send,
        V: AsRef<[u8]> + Send,
    {
        let mut report = LoadReport::default();
        let mut records = records.into_iter();
        let mut position = 0usize;
        loop {
            let mut groups: Vec<Vec<BatchItem<K, N, V>>> =
                (0..self.inner.shards.len()).map(|_| Vec::new()).collect();
            let mut read = 0usize;
            let now = self.now();
            for (key, fields, ttl) in records.by_ref().take(options.chunk_size.get()) {
                let shard = self.shard_index(key.as_ref());
                let fields: Vec<(N, V)> = fields.into_iter().collect();
                self.inner.shards[shard].read().intern_new_names(&fields);
                let expires_at = ttl.map(|ttl| Self::expires_at(now, ttl));
                groups[shard].push((position, key, fields, expires_at));
                position += 1;
                read += 1;
            }
            if read == 0 {
                break;
            }
            let mut rejected = Vec::new();
            for (loaded, shard_rejected) in self.load_shards(groups) {
                report.loaded += loaded;
                rejected.extend(shard_rejected);
            }
            rejected.sort_unstable_by_key(|(position, _, _)| *position);
            report
                .rejected
                .extend(rejected.into_iter().map(|(_, key, error)| (key, error)));
        }
        report
    }

    /// Loads each non-empty group into its shard, the shards in parallel on the
    /// rayon thread pool.
    fn load_shards<K, N, V>(&self, groups: Vec<Vec<BatchItem<K, N, V>>>) -> Vec<ShardLoad>
    where
        K: AsRef<str> + Send,
        N: AsRef<str> + Send,
        V: AsRef<[u8]> + Send,
    {
        groups
            .into_par_iter()
            .enumerate()
            .filter(|(_, group)| !group.is_empty())
            .map(|(shard, group)| self.load_shard(shard, group))
            .collect()
    }

    /// Loads one shard's part of a chunk under a single write lock. Returns how many
    /// records were written and the rejected ones with their input positions.
    fn load_shard<K, N, V>(&self, shard: usize, group: Vec<BatchItem<K, N, V>>) -> ShardLoad
    where
        K: AsRef<str>,
        N: AsRef<str>,
        V: AsRef<[u8]>,
    {
        let fields: Vec<Vec<(&str, &[u8])>> = group
            .iter()
            .map(|(_, _, fields, _)| {
                fields
                    .iter()
                    .map(|(name, value)| (name.as_ref(), value.as_ref()))
                    .collect()
            })
            .collect();
        let inputs: Vec<RecordInput<'_>> = group
            .iter()
            .zip(&fields)
            .map(|((_, key, _, _), fields)| (key.as_ref(), fields.as_slice()))
            .collect();
        let expiries: Vec<_> = group
            .iter()
            .map(|&(_, _, _, expires_at)| expires_at)
            .collect();
        let outcomes = self.load_inputs(shard, &inputs, &expiries);
        let mut loaded = 0;
        let mut rejected = Vec::new();
        for ((position, key, _, _), outcome) in group.iter().zip(outcomes) {
            match outcome {
                Ok(()) => loaded += 1,
                Err(error) => rejected.push((*position, key.as_ref().to_owned(), error)),
            }
        }
        (loaded, rejected)
    }

    /// Writes `inputs`, all of the shard number `shard`, under a single write lock, each with its expiry
    /// of `expiries`. Returns one outcome per record.
    fn load_inputs(
        &self,
        shard: usize,
        inputs: &[RecordInput<'_>],
        expiries: &[Option<u64>],
    ) -> Vec<Result<()>> {
        let mut shard = self.inner.shards[shard].write();
        self.remove_due_before_write(&mut shard, self.now());
        let outcomes = shard.insert_batch(inputs);
        // In input order, so for a repeated key the last accepted record's expiry wins.
        let any_expiry = expiries.iter().any(Option::is_some);
        for ((&(key, fields), &expires_at), outcome) in inputs.iter().zip(expiries).zip(&outcomes) {
            if outcome.is_ok() {
                if any_expiry {
                    shard.set_expiry(key, expires_at);
                }
                self.log_put(key, fields, expires_at);
            }
        }
        outcomes
    }

    /// Gets one result per key in input order, with `None` for a missing record.
    ///
    /// Takes one read lock per affected shard, not a snapshot across shards.
    pub fn get_many(&self, keys: &[&str]) -> Vec<Option<RecordFields>> {
        let mut outcomes = vec![None; keys.len()];
        let view = self.view();
        for (shard, positions) in self.batch_positions(keys.iter().copied()) {
            let shard = self.inner.shards[shard].query_read();
            for i in positions {
                outcomes[i] = shard.get_at(keys[i], view);
            }
        }
        outcomes
    }

    /// Adds the field names `names` to the database's table, all or none; the error is the one
    /// of a write that brings them.
    pub(crate) fn intern_names(&self, names: &[&str]) -> Result<()> {
        self.inner.names.intern_all(names).map(|_| ())
    }

    /// `fields` as [`get`](Self::get) would return them after an insert: in the order of the
    /// stored record, with numbers in canonical form. The names must be in the table.
    pub(crate) fn stored_form<'a>(&self, fields: &[FieldBytes<'a>]) -> Vec<FieldBytes<'a>> {
        let mut stored: Vec<_> = fields
            .iter()
            .map(|(name, value)| {
                let id = std::str::from_utf8(name)
                    .ok()
                    .and_then(|name| self.inner.names.get(name));
                let value = self
                    .canonical_number(id, value)
                    .map_or_else(|| value.clone(), Cow::Owned);
                (id, (name.clone(), value))
            })
            .collect();
        stored.sort_by_key(|&(id, _)| id);
        stored.into_iter().map(|(_, field)| field).collect()
    }

    /// The expiry of the live record `key` in milliseconds since the Unix epoch, the inner
    /// `None` for one that never expires; `None` if there is no live record.
    pub(crate) fn expiry(&self, key: &str) -> Option<Option<u64>> {
        self.read_key(key, |shard, view| shard.expiry_at(key, view))
    }

    /// Write-locks shard number `shard` (see [`batch_positions`](Self::batch_positions)) for a
    /// run of writes, its due records removed.
    pub(crate) fn write_shard(&self, shard: usize) -> ShardWriter<'_> {
        let mut shard = self.inner.shards[shard].write();
        shard.remove_due(self.now(), usize::MAX);
        ShardWriter {
            collection: self,
            shard,
        }
    }

    /// Deletes records and returns one boolean per key in input order.
    ///
    /// Takes one write lock per affected shard. A repeated key reports `false`
    /// after its first successful deletion.
    pub fn delete_many(&self, keys: &[&str]) -> Vec<bool> {
        self.delete_many_lsn(keys).0
    }

    /// Like [`Self::delete_many`], also reporting the LSN of the last delete, `None` when this
    /// call appends no log entry.
    pub(crate) fn delete_many_lsn(&self, keys: &[&str]) -> (Vec<bool>, Option<u64>) {
        let mut lsn = None;
        let mut outcomes = vec![false; keys.len()];
        for (shard, positions) in self.batch_positions(keys.iter().copied()) {
            let mut shard = self.inner.shards[shard].write();
            shard.remove_due(self.now(), usize::MAX);
            for i in positions {
                let (deleted, at) = self.delete_logged(&mut shard, keys[i]);
                outcomes[i] = deleted;
                lsn = lsn.max(at);
            }
        }
        (outcomes, lsn)
    }

    /// Runs a query across all shards in parallel and returns the total and the page.
    ///
    /// The stages are described in [`crate::query`]. The filter is validated first,
    /// so an unknown field or an invalid numeric operand fails with an error even
    /// when no rows are requested. `total` counts every match before paging. Each
    /// shard is read at one consistent moment under its read lock, but the query is
    /// not a snapshot across shards. (A sorted query reads a shard twice, to pick and to
    /// copy the page's rows; if the shard was written to in between it runs again, so
    /// each shard's contribution still comes from one moment.) Without a sort, a score or
    /// [`Query::sort_by_key`], row order is unspecified.
    pub fn query(&self, query: &Query) -> Result<QueryResult> {
        match self.run(query)? {
            Run::Groups(shards, plan) => {
                // Grouped (T009): merge the groups exactly, sort and page them.
                let (total, groups) = group::merge_groups(
                    shards,
                    &plan,
                    query.offset,
                    query.page_limit(),
                    query.deadline,
                )?;
                Ok(QueryResult {
                    total,
                    rows: Vec::new(),
                    groups,
                    position: None,
                })
            }
            Run::Sorted(total, page) => {
                let position = page
                    .last()
                    .map(|(_, last)| Position::sorted(&last.values, &last.key));
                let rows = page.into_iter().filter_map(|(_, c)| c.row).collect();
                Ok(QueryResult {
                    total,
                    // Stage 7: project.
                    rows: query.project(rows),
                    groups: Vec::new(),
                    position,
                })
            }
            Run::Rows(total, rows) => Ok(QueryResult {
                total,
                rows: query.project(rows),
                groups: Vec::new(),
                position: None,
            }),
            Run::Scored(total, rows, stats) => Ok(QueryResult {
                total,
                position: Position::of_scored(query, &rows, Some(&stats)),
                rows: query.project(rows),
                groups: Vec::new(),
            }),
        }
    }

    /// Runs a query like [`query`](Self::query) but returns this collection's share of
    /// the result in a form that can be merged with the shares of other databases:
    /// [`QueryParts::merge`] of the parts of several databases gives the result of the
    /// same query on one database holding all their records. For a sorted query the
    /// parts hold the first `offset + limit` rows with their sort values, for a grouped
    /// query every group with its partial aggregates, otherwise up to `offset + limit`
    /// rows; each with the total. For a query that continues [after](Query::after) a
    /// position these are the first `limit` rows after it. Validation is as for `query`.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::query::{group::Reducer, parts::QueryParts, Query};
    /// use rations::schema::Schema;
    ///
    /// let query = Query::new().group_by(["color"]).reduce([Reducer::count()]);
    /// let mut parts = Vec::new();
    /// for key in ["a", "b"] {
    ///     let db = Database::new(Config::default());
    ///     let items = db.create_collection("items", Schema::new().text("color"))?;
    ///     items.insert(key, &[("color", b"red")])?;
    ///     parts.push(items.query_parts(&query)?);
    /// }
    /// assert_eq!(QueryParts::merge(parts, &query)?.groups.len(), 1);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn query_parts(&self, query: &Query) -> Result<QueryParts> {
        // Checked before the offset is taken out below.
        query.check_after()?;
        // Only the first `offset + limit` rows of a database can reach the merged page,
        // so this database pages from the start to that bound.
        let mut local = query.clone();
        local.offset = 0;
        local.limit = match query.rows_per_shard() {
            usize::MAX => None,
            take => Some(take),
        };
        Ok(match self.run(&local)? {
            Run::Groups(shards, plan) => {
                QueryParts::groups(group::combine_groups(shards, &plan, query.deadline)?)
            }
            Run::Sorted(total, page) => {
                QueryParts::sorted(total, page.into_iter().map(|(_, c)| c).collect())
            }
            Run::Rows(total, rows) | Run::Scored(total, rows, _) => {
                QueryParts::rows(total, local.project(rows))
            }
        })
    }

    /// Stages 1-6: validates, filters, sorts or groups, merges the shards and pages.
    fn run(&self, query: &Query) -> Result<Run> {
        query.deadline.check()?;
        let (plan, sort_fields) = self.checked(query)?;

        // One reading of the clock for the whole query, so every shard agrees on
        // which records are due.
        let view = self.view();
        self.run_checked(query, plan, sort_fields, view)
    }

    /// Stage 1: validates the query, and resolves its grouping or its sort fields.
    fn checked(&self, query: &Query) -> Result<(Option<GroupPlan>, Vec<SortField>)> {
        // Stage 1: validate.
        query.filter.validate_fields(&|name| {
            let id = self.inner.names.get(name)?;
            self.inner.schema.field_type(id)
        })?;
        // Stage 1 (T009): group-by, reducer and group-sort fields. Grouped queries
        // ignore the row sort, so it is not resolved either.
        let plan = self.group_plan(query)?;
        // Stage 1 (T008): sort fields must be indexed.
        let sort_fields = if plan.is_some() {
            Vec::new()
        } else {
            sort::resolve(&query.sort, |name| {
                let id = self.inner.names.get(name)?;
                self.inner.schema.field_type(id).map(|_| id)
            })?
        };

        // Stage 1: a position to continue after must fit the query.
        query.check_after()?;
        query.check_after_types(|name| {
            let id = self.inner.names.get(name)?;
            self.inner.schema.field_type(id)
        })?;
        Ok((plan, sort_fields))
    }

    /// Stages 2-6 of a checked query.
    fn run_checked(
        &self,
        query: &Query,
        plan: Option<GroupPlan>,
        sort_fields: Vec<SortField>,
        view: View,
    ) -> Result<Run> {
        // Stages 2-4 run per shard, in parallel; each read lock is dropped when
        // its closure returns, before the merge. A sorted query leaves the copying of
        // rows to stage 6 (T019).
        let sorted = query.is_sorted();
        // A scored query without a sort ranks by score (T175).
        if let (Some(spec), None, false) = (&query.score, &plan, sorted) {
            return self.run_scored(query, spec, view);
        }
        // An unsorted query with a limit does the same (T022); without one every
        // match is on the page, so copying early is no waste.
        let lazy = plan.is_none() && (sorted || query.limit.is_some());
        let shards = self.run_shards(query, &sort_fields, plan.as_ref(), view, !lazy)?;

        // Stage 5: merge. Unsorted results are concatenated in shard order; sorted
        // ones are k-way merged up to the page end (T008).
        if let Some(plan) = plan {
            return Ok(Run::Groups(
                shards.into_iter().map(|shard| shard.groups).collect(),
                plan,
            ));
        }
        // Stage 6: page.
        Ok(if sorted {
            let (total, mut page) = self.sorted_page(query, &sort_fields, view, shards)?;
            if let Some(spec) = &query.score {
                let rows = page.iter_mut().filter_map(|(_, c)| c.row.as_mut());
                self.score_page(query, spec, view, rows.collect())?;
            }
            Run::Sorted(total, page)
        } else if lazy {
            let (total, rows) = self.unsorted_page(query, view, shards)?;
            Run::Rows(total, rows)
        } else {
            let total: u64 = shards.iter().map(|shard| shard.total).sum();
            Run::Rows(
                total,
                query.page(shards.into_iter().flat_map(|shard| shard.rows)),
            )
        })
    }

    /// Stages 2-4 on every shard, in parallel. `eager_rows` makes a sorted query copy
    /// the rows of its picks under the shard's lock (otherwise `sorted_page` does,
    /// for the page only).
    fn run_shards(
        &self,
        query: &Query,
        sort_fields: &[SortField],
        plan: Option<&GroupPlan>,
        view: View,
        eager_rows: bool,
    ) -> Result<Vec<ShardRows>> {
        // Inside a write session, other threads' reads would wait for the session, which
        // waits for them: read the shards on this thread instead.
        let in_session = lock::in_session();
        if query.deadline.limited() && !in_session {
            let (this, query) = (self.clone(), query.clone());
            let (sort_fields, plan) = (sort_fields.to_vec(), plan.cloned());
            return fan_out(self.inner.shards.len(), move |i| {
                let plan = plan.as_ref();
                this.run_shard(i, &query, &sort_fields, plan, view, eager_rows)
            });
        }
        let run = |i| self.run_shard(i, query, sort_fields, plan, view, eager_rows);
        let shards = 0..self.inner.shards.len();
        if in_session {
            shards.map(run).collect()
        } else {
            // Keep the parallel iterator indexed so unlimited queries can fill one vector.
            shards
                .into_par_iter()
                .map(run)
                .collect::<Vec<_>>()
                .into_iter()
                .collect()
        }
    }

    /// The part of `run_shards` for shard `i`.
    fn run_shard(
        &self,
        i: usize,
        query: &Query,
        sort_fields: &[SortField],
        plan: Option<&GroupPlan>,
        view: View,
        eager_rows: bool,
    ) -> Result<ShardRows> {
        let shard = self.inner.shards[i].query_read_until(query.deadline)?;
        // Resolve projected names under the lock, so a name added by a
        // write this shard already shows is never missed.
        Self::query_shard(
            &shard,
            query,
            sort_fields,
            plan,
            &self.row_fields(query),
            view,
            eager_rows,
        )
    }

    /// Stages 5-6 of a sorted query (T019): merges the shards' candidates, keeps the
    /// page, and builds its rows. Keys-only rows use the candidates' captured keys.
    /// Field projections take one more short read lock per contributing shard.
    ///
    /// A shard's candidates and rows must come from the same moment. If a shard was
    /// written to in between (its epoch moved), the query is run again with every
    /// pick's row copied under the same lock as the pick, as before T019.
    fn sorted_page(
        &self,
        query: &Query,
        sort_fields: &[SortField],
        view: View,
        shards: Vec<ShardRows>,
    ) -> Result<(u64, Vec<(usize, Candidate)>)> {
        let mut shards = shards;
        loop {
            query.deadline.check()?;
            let total: u64 = shards.iter().map(|shard| shard.total).sum();
            let epochs: Vec<u64> = shards.iter().map(|shard| shard.epoch).collect();
            let streams = shards.into_iter().map(|shard| shard.sorted).collect();
            let merged =
                sort::merge_until(streams, sort_fields, query.rows_per_shard(), query.deadline)?;
            let mut page = query.page_of(merged.into_iter());
            if matches!(query.projection, Projection::KeysOnly) {
                // Ranking captured each key under its shard lock. The page is complete.
                for (i, (_, candidate)) in page.iter_mut().enumerate() {
                    query.deadline.at(i)?;
                    candidate.row = Some(Row {
                        key: Arc::clone(&candidate.key),
                        fields: Vec::new(),
                        score: None,
                        explain: None,
                    });
                }
                return Ok((total, page));
            }
            if self.copy_page_rows(query, &epochs, &mut page)? {
                page.retain(|(_, c)| c.row.is_some());
                return Ok((total, page));
            }
            shards = self.run_shards(query, sort_fields, None, view, true)?;
        }
    }

    /// Stages 5-6 of an unsorted query with a limit (T022): concatenates the shards'
    /// ids in shard order, keeps the page, and copies only its rows, with one short
    /// read lock on each shard that supplied some.
    ///
    /// Like `sorted_page`, a shard written to since its ids were taken makes the
    /// query run again with rows copied under the same lock as the ids.
    fn unsorted_page(
        &self,
        query: &Query,
        view: View,
        shards: Vec<ShardRows>,
    ) -> Result<(u64, Vec<Row>)> {
        {
            let total: u64 = shards.iter().map(|shard| shard.total).sum();
            let epochs: Vec<u64> = shards.iter().map(|shard| shard.epoch).collect();
            let all = shards
                .into_iter()
                .enumerate()
                .flat_map(|(index, shard)| shard.ids.into_iter().map(move |rid| (index, rid)));
            let page = query.page_of(all);
            let mut by_shard = BTreeMap::<usize, Vec<usize>>::new();
            for (at, (index, _)) in page.iter().enumerate() {
                query.deadline.at(at)?;
                by_shard.entry(*index).or_default().push(at);
            }
            let fields = self.row_fields(query);
            let mut rows: Vec<Option<Row>> =
                std::iter::repeat_with(|| None).take(page.len()).collect();
            let mut fresh = true;
            for (index, positions) in by_shard {
                let shard = self.inner.shards[index].query_read_until(query.deadline)?;
                if epochs.get(index) != Some(&shard.epoch()) {
                    fresh = false;
                    break;
                }
                for (i, at) in positions.into_iter().enumerate() {
                    query.deadline.at(i)?;
                    rows[at] = shard.query_row(page[at].1, &fields);
                }
            }
            if fresh {
                return Ok((total, rows.into_iter().flatten().collect()));
            }
            let eager = self.run_shards(query, &[], None, view, true)?;
            let total: u64 = eager.iter().map(|shard| shard.total).sum();
            let page = query.page(eager.into_iter().flat_map(|shard| shard.rows));
            Ok((total, page))
        }
    }

    /// Fills in the rows of the page's candidates that have none. Returns `false`,
    /// leaving the page incomplete, if a shard changed since its epoch in `epochs`.
    fn copy_page_rows(
        &self,
        query: &Query,
        epochs: &[u64],
        page: &mut [(usize, Candidate)],
    ) -> Result<bool> {
        let mut by_shard = BTreeMap::<usize, Vec<usize>>::new();
        for (at, (shard, candidate)) in page.iter().enumerate() {
            query.deadline.at(at)?;
            if candidate.row.is_none() {
                by_shard.entry(*shard).or_default().push(at);
            }
        }
        for (index, positions) in by_shard {
            let shard = self.inner.shards[index].query_read_until(query.deadline)?;
            if epochs.get(index) != Some(&shard.epoch()) {
                return Ok(false);
            }
            let fields = self.row_fields(query);
            for (i, at) in positions.into_iter().enumerate() {
                query.deadline.at(i)?;
                let (_, candidate) = &mut page[at];
                candidate.row = shard.query_row(candidate.rid, &fields);
            }
        }
        Ok(true)
    }

    /// Resolves the grouping of a query, if it has any (T009).
    fn group_plan(&self, query: &Query) -> Result<Option<GroupPlan>> {
        if !query.is_grouped() {
            return Ok(None);
        }
        let lookup = |name: &str| {
            let id = self.inner.names.get(name)?;
            self.inner.schema.field_type(id).map(|kind| (id, kind))
        };
        let group_by = query.group_by.as_deref().unwrap_or(&[]);
        let totals_only = matches!(query.projection, Projection::CountOnly);
        GroupPlan::resolve(
            group_by,
            &query.reducers,
            &query.group_sort,
            lookup,
            totals_only,
        )
        .map(Some)
    }

    /// Which fields the shards copy for each row: only those the projection keeps,
    /// so stage 7 never has to copy or drop values.
    /// What the BM25 scores of `query` read from this collection (T175): the statistics of
    /// [`score_stats`](Self::score_stats) over the words the query looks for (a prefix or fuzzy
    /// term as the words it expands to here, in any scored field) and the fields of its
    /// [`ScoreSpec`]. A routing node adds up the statistics of every partition with
    /// [`ScoreStats::merge`] and hands the sum back with [`ScoreSpec::stats`], so that a document
    /// scores the same wherever it is stored. A query that is not [scored](Query::scored) has no
    /// words and no fields: the statistics are empty.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::query::{filter::Filter, Query, ScoreSpec};
    /// use rations::schema::{Schema, TagOptions};
    ///
    /// let words = TagOptions { words: true, ..TagOptions::default() };
    /// let query = Query::new()
    ///     .filter(Filter::eq("body", "fox"))
    ///     .scored(ScoreSpec::new([("body", 1.0)]));
    /// let mut stats = rations::score::ScoreStats::new();
    /// for docs in [["a fox", "b dog"], ["c fox fox", "d fox"]] {
    ///     let db = Database::new(Config::default());
    ///     let part = db.create_collection("p", Schema::new().tag("body", words.clone()))?;
    ///     for (i, text) in docs.iter().enumerate() {
    ///         part.insert(&format!("k{i}"), &[("body", text.as_bytes())])?;
    ///     }
    ///     stats.merge(&part.score_stats_for(&query)?);
    /// }
    /// assert_eq!((stats.docs(), stats.term_docs(b"fox")), (4, 3));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn score_stats_for(&self, query: &Query) -> Result<ScoreStats> {
        self.checked_stats(query, true)
    }

    /// [`score_stats_for`](Self::score_stats_for) a query that is scored with the statistics of
    /// this collection alone: they are not to be added to those of another.
    pub(crate) fn own_score_stats_for(&self, query: &Query) -> Result<ScoreStats> {
        self.checked_stats(query, false)
    }

    fn checked_stats(&self, query: &Query, merged: bool) -> Result<ScoreStats> {
        query.deadline.check()?;
        query.filter.validate_fields(&|name| {
            let id = self.inner.names.get(name)?;
            self.inner.schema.field_type(id)
        })?;
        let Some(spec) = &query.score else {
            return Ok(self.score_stats(&[], &[]));
        };
        self.local_stats(query, spec, merged)
    }

    /// The statistics of this collection for the words of `query` and the fields of `spec`. If
    /// they are to be `merged` with those of other partitions, they also count the words that a
    /// pattern may find there but does not find here in its own field. The shards of a collection
    /// need no such thing: each is asked for the words that any of them finds.
    fn local_stats(&self, query: &Query, spec: &ScoreSpec, merged: bool) -> Result<ScoreStats> {
        let mut tokens: BTreeSet<Vec<u8>> = BTreeSet::new();
        let (fields, filter) = (spec.field_refs(), spec.filter_of(query));
        // Only a pattern stands for other words on another shard.
        let shards = match filter.has_pattern() {
            true => self.inner.shards.len(),
            false => 1,
        };
        for shard in self.inner.shards.iter().take(shards) {
            let shard = shard.query_read_until(query.deadline)?;
            tokens.extend(shard.score_tokens_until(filter, query.deadline)?);
            if merged {
                tokens.extend(shard.other_field_tokens_until(filter, &fields, query.deadline)?);
            }
        }
        let tokens: Vec<Vec<u8>> = tokens.into_iter().collect();
        self.stats_over(&fields, &tokens, spec.words.is_some(), query.deadline)
    }

    /// The statistics `query` is scored against: the ones it brings, or this collection's.
    fn stats_of(&self, query: &Query, spec: &ScoreSpec) -> Result<Arc<ScoreStats>> {
        match query.given_stats() {
            Some(stats) => Ok(Arc::clone(stats)),
            None => self.local_stats(query, spec, false).map(Arc::new),
        }
    }

    /// Stages 5-6 of a scored query without a sort (T175): each shard ranks its matches by score,
    /// highest first and then by key, and gives the best `offset + limit`; the shards' rows are
    /// merged the same way and paged.
    fn run_scored(&self, query: &Query, spec: &ScoreSpec, view: View) -> Result<Run> {
        let stats = self.stats_of(query, spec)?;
        let fields = self.row_fields(query);
        let take = query.rows_per_shard();
        let in_session = lock::in_session();
        let parts: Result<Vec<_>> = if query.deadline.limited() && !in_session {
            let (this, query, spec) = (self.clone(), query.clone(), spec.clone());
            let (stats, fields) = (stats.clone(), self.row_fields(&query));
            fan_out(self.inner.shards.len(), move |i| {
                this.inner.shards[i]
                    .query_read_until(query.deadline)?
                    .score_scan(&query, &spec, &stats, &fields, view, take)
            })
        } else {
            let scan = |shard: &ShardLock| {
                shard
                    .query_read_until(query.deadline)?
                    .score_scan(query, spec, &stats, &fields, view, take)
            };
            if in_session {
                self.inner.shards.iter().map(scan).collect()
            } else {
                self.inner
                    .shards
                    .par_iter()
                    .map(scan)
                    .collect::<Vec<_>>()
                    .into_iter()
                    .collect()
            }
        };
        let parts = parts?;
        let total = parts.iter().map(|(total, _)| total).sum();
        let mut rows: Vec<Row> = query
            .deadline
            .walk(parts.into_iter().flat_map(|(_, rows)| rows))
            .collect();
        rank_rows_until(&mut rows, query.deadline)?;
        Ok(Run::Scored(total, query.page(rows.into_iter()), stats))
    }

    /// Fills in the scores of the rows of a sorted page (T175), a row being scored by the shard
    /// that holds its record.
    fn score_page(
        &self,
        query: &Query,
        spec: &ScoreSpec,
        view: View,
        rows: Vec<&mut Row>,
    ) -> Result<()> {
        let stats = self.stats_of(query, spec)?;
        let mut by_shard: BTreeMap<usize, Vec<&mut Row>> = BTreeMap::new();
        for (i, row) in rows.into_iter().enumerate() {
            query.deadline.at(i)?;
            by_shard
                .entry(self.shard_index(&row.key))
                .or_default()
                .push(row);
        }
        for (index, mut rows) in by_shard {
            self.inner.shards[index]
                .query_read_until(query.deadline)?
                .score_rows(query, spec, &stats, view, &mut rows)?;
        }
        Ok(())
    }

    fn row_fields(&self, query: &Query) -> RowFields {
        match query.projected_names() {
            None if query.needs_fields() => RowFields::All,
            None => RowFields::None,
            Some(names) => RowFields::Named(
                names
                    .iter()
                    .filter_map(|name| Some((self.inner.names.get(name)?, Arc::clone(name))))
                    .collect(),
            ),
        }
    }

    /// Stages 2-4 for one shard, under its read lock.
    fn query_shard(
        shard: &Shard,
        query: &Query,
        sort_fields: &[SortField],
        plan: Option<&GroupPlan>,
        fields: &RowFields,
        view: View,
        eager_rows: bool,
    ) -> Result<ShardRows> {
        // Stage 2: filter to a bitmap.
        let mut matches = shard.evaluate_until(&query.filter, query.deadline)?;
        // Stage 3: subtract the records due now that are not removed yet, read from the front
        // of the shard's expiry queue, and those that are leaving. Done before counting,
        // sorting, grouping, reducing and paging, so none of them sees such a record.
        shard.subtract_hidden_until(&mut matches, view, query.deadline)?;
        let total = matches.len();
        // Stage 4 (T008, T009): sort or group the matches here. Only the first
        // `offset + limit` rows of a shard can reach the page. An unsorted query
        // copies them now, while the lock is held; a sorted one picks candidates and
        // copies rows here only when `eager_rows` is set (the rerun after a write
        // between the picks and the copy, see `sorted_page`).
        if let Some(plan) = plan {
            return Ok(ShardRows {
                total,
                rows: Vec::new(),
                sorted: Vec::new(),
                ids: Vec::new(),
                epoch: shard.epoch(),
                groups: group::group_shard(shard, &matches, plan, query.deadline)?,
            });
        }
        if query.is_sorted() {
            let sorted = sort::sort_shard(
                shard,
                &matches,
                sort_fields,
                query.after_place(),
                query.rows_per_shard(),
                eager_rows.then_some(fields),
                query.deadline,
            )?;
            return Ok(ShardRows {
                total,
                rows: Vec::new(),
                sorted,
                ids: Vec::new(),
                epoch: shard.epoch(),
                groups: Vec::new(),
            });
        }
        let picked = query
            .deadline
            .walk(matches.iter().take(query.rows_per_shard()));
        // A limited query copies rows later, for the page only (T022).
        let (rows, ids) = if eager_rows {
            let rows = picked
                .filter_map(|id| shard.query_row(RecordId(id), fields))
                .collect();
            (rows, Vec::new())
        } else {
            (Vec::new(), picked.map(RecordId).collect())
        };
        query.deadline.check()?;
        Ok(ShardRows {
            total,
            rows,
            sorted: Vec::new(),
            ids,
            epoch: shard.epoch(),
            groups: Vec::new(),
        })
    }

    /// The positions of `keys` by the number of the shard each is in.
    pub(crate) fn batch_positions<'a>(
        &self,
        keys: impl Iterator<Item = &'a str>,
    ) -> BTreeMap<usize, Vec<usize>> {
        let mut positions = BTreeMap::<usize, Vec<usize>>::new();
        for (i, key) in keys.enumerate() {
            positions.entry(self.shard_index(key)).or_default().push(i);
        }
        positions
    }

    /// Counts records across the shards. With concurrent writes the counts can
    /// reflect different points in time for different shards.
    ///
    /// Exact like [`get`](Self::get): a record past its expiry is not counted.
    pub fn len(&self) -> usize {
        let view = self.view();
        self.inner
            .shards
            .iter()
            .map(|shard| shard.query_read().len_at(view))
            .sum()
    }

    /// Returns whether all shards were observed to be empty. This is not a snapshot
    /// across shards if concurrent writes are in progress.
    pub fn is_empty(&self) -> bool {
        let view = self.view();
        self.inner
            .shards
            .iter()
            .all(|shard| shard.query_read().len_at(view) == 0)
    }
}

/// Orders rows by score, highest first, then by key ascending: a row with no score comes last
/// (T175).
pub(crate) fn rank_rows_until(rows: &mut Vec<Row>, deadline: Deadline) -> Result<()> {
    crate::deadline::sort(
        rows,
        usize::MAX,
        |a, b| {
            let score = |row: &Row| row.score.unwrap_or(f64::NEG_INFINITY);
            score(b)
                .total_cmp(&score(a))
                .then_with(|| a.key.cmp(&b.key))
        },
        deadline,
        true,
    )
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::num::NonZeroUsize;
    use std::sync::Barrier;
    use std::thread;

    use std::ops::Bound;

    use super::*;
    use crate::db::{Config, Database};
    use crate::query::filter::Filter;
    use crate::schema::Schema;
    use crate::Number;

    fn collection() -> Collection {
        Database::new(Config {
            shards_per_collection: NonZeroUsize::new(8).expect("nonzero"),
            ..Config::default()
        })
        .create_collection("items", Schema::new().text("color").numeric("price"))
        .expect("valid collection")
    }

    #[test]
    fn every_loop_looks_at_the_limit() -> Result<()> {
        use crate::query::filter::Pattern;
        use crate::query::{group::Reducer, Order};

        fn expired<T>(result: Result<T>) {
            assert!(matches!(result, Err(Error::QueryTimeout(1))));
        }

        let coll = collection();
        coll.insert("first", &[("color", b"red"), ("price", b"1")])?;
        coll.insert("second", &[("color", b"blue"), ("price", b"2")])?;
        let sorted = Query::new().sort_by("price", Order::Desc);
        let verify_sorted = || -> Result<()> {
            let result = coll.query(&sorted)?;
            assert_eq!(result.total, 2);
            assert_eq!(
                result
                    .rows
                    .iter()
                    .map(|r| r.key.as_ref())
                    .collect::<Vec<_>>(),
                ["second", "first"]
            );
            Ok(())
        };
        verify_sorted()?;

        let deadline = Deadline::expired();
        let mut query = sorted.clone();
        let (mut page, epochs) = {
            let (_, fields) = coll.checked(&sorted)?;
            let picked = coll.run_shards(&sorted, &fields, None, coll.view(), false)?;
            let epochs = picked.iter().map(|shard| shard.epoch).collect::<Vec<_>>();
            let page = sort::merge(
                picked.into_iter().map(|shard| shard.sorted).collect(),
                &fields,
                usize::MAX,
            );
            (page, epochs)
        };
        query.deadline = deadline;
        expired(coll.copy_page_rows(&query, &epochs, &mut page));
        expired(coll.within(&query, usize::MAX)?.check_size());
        expired(coll.query_parts(&query));
        let (_, fields) = coll.checked(&query)?;
        expired(sort::merge_until(Vec::new(), &fields, usize::MAX, deadline));
        let grouped = Query::new().group_by(["color"]).reduce([Reducer::count()]);
        let plan = coll.group_plan(&grouped)?.expect("grouped query");
        let shard = coll.inner.shards[coll.shard_index("first")].query_read();
        let matches = shard.evaluate(&Filter::All);
        for pattern in [
            Pattern::Contains(b"red".to_vec()),
            Pattern::Fuzzy {
                word: b"rod".to_vec(),
                edits: 1,
            },
        ] {
            let filter = Filter::Pattern("color".to_owned(), pattern);
            assert_eq!(shard.evaluate(&filter).len(), 1);
            expired(shard.evaluate_until(&filter, deadline));
            expired(shard.score_tokens_until(&filter, deadline));
        }
        expired(shard.evaluate_until(&Filter::All, deadline));
        expired(shard.score_stats_at(&[], &[], false, coll.view(), &mut [], deadline));
        let spec = ScoreSpec::new([("color", 1.0)]);
        expired(shard.score_scan(
            &query,
            &spec,
            &ScoreStats::new(),
            &RowFields::All,
            coll.view(),
            1,
        ));
        expired(sort::sort_shard(
            &shard, &matches, &fields, None, 1, None, deadline,
        ));
        expired(group::group_shard(&shard, &matches, &plan, deadline));
        expired(group::combine_groups(Vec::new(), &plan, deadline));
        expired(crate::aggregate::run_steps_until(
            &[],
            0,
            Vec::new(),
            deadline,
        ));
        // Reducers over a group of two records, computed without a limit first.
        let groups = group::group_shard(&shard, &matches, &plan, Deadline::default())?;
        assert!(!groups.is_empty());
        expired(group::merge_groups(
            vec![groups],
            &plan,
            0,
            usize::MAX,
            deadline,
        ));
        group::check_reducers_look_at_the_limit();
        crate::aggregate::check_steps_look_at_the_limit();
        assert_eq!(deadline.walk(0..3).count(), 0);
        drop(shard);
        verify_sorted()?;

        let mut values: Vec<_> = (0..9000).map(|i| (i % 5, i)).collect();
        let mut expected = values.clone();
        expected.sort_by_key(|item| item.0);
        let by = |a: &(i32, i32), b: &(i32, i32)| a.0.cmp(&b.0);
        expired(crate::deadline::sort(
            &mut values,
            usize::MAX,
            by,
            deadline,
            true,
        ));
        crate::deadline::sort(
            &mut values,
            usize::MAX,
            by,
            Deadline::new(Some(30_000)),
            true,
        )?;
        assert_eq!(values, expected);
        Ok(())
    }

    /// Snapshots depend on the hash: these shards must never change.
    #[test]
    fn the_shard_of_a_key_is_fixed() {
        const SEED: u64 = 0x0123_4567_89AB_CDEF;
        // Keys of 0, 1, 7, 8, 9 and 17 bytes: the key, its shard of 8 and its shard of 1009.
        let known = [
            ("", 4, 978),
            ("a", 4, 818),
            ("abcdefg", 4, 82),
            ("abcdefgh", 6, 497),
            ("abcdefghi", 5, 209),
            ("abcdefghijklmnopq", 0, 434),
        ];
        for (key, of_8, of_1009) in known {
            assert_eq!(shard_of(SEED, 8, key), of_8, "{key:?} among 8");
            assert_eq!(shard_of(SEED, 1009, key), of_1009, "{key:?} among 1009");
        }
    }

    #[test]
    fn clones_route_the_same_key_to_the_same_shard() -> Result<()> {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Collection>();
        let coll = collection();
        let handle = coll.clone();
        assert!(coll.is_empty());
        coll.insert("key", &[("color", b"red")])?;
        let index = coll.shard_index("key");
        assert_eq!(handle.shard_index("key"), index);
        for (i, shard) in coll.inner.shards.iter().enumerate() {
            assert_eq!(shard.read().exists("key"), i == index);
        }
        handle.set_fields("key", &[("price", b"10.50")])?;
        assert_eq!(coll.remove_fields("key", &["color"]), 1);
        assert_eq!(
            handle.get("key"),
            Some(vec![("price".into(), b"10.5".to_vec())])
        );
        assert_eq!(coll.len(), 1);
        assert!(handle.delete("key"));
        assert!(!coll.exists("key"));
        assert!(coll.is_empty());
        Ok(())
    }

    // Pins an implementation detail `docs/SPEC.md` does not promise (unsorted order is
    // unspecified): with no writes in between, unsorted pages are stable slices.
    #[test]
    fn consecutive_unsorted_pages_partition_an_unchanged_collection() -> Result<()> {
        use crate::query::{filter::Filter, Query};
        let coll = collection();
        for i in 0..100 {
            let color: &[u8] = if i % 3 == 0 { b"red" } else { b"blue" };
            coll.insert(&format!("k{i}"), &[("color", color)])?;
        }
        let query = Query::new().filter(Filter::eq("color", "blue")).keys_only();
        let mut all: Vec<_> = coll
            .query(&query)?
            .rows
            .into_iter()
            .map(|r| r.key)
            .collect();
        let mut walked = Vec::new();
        for page in 0.. {
            let result = coll.query(&query.clone().offset(page * 7).limit(7))?;
            assert_eq!(result.total, 66);
            if result.rows.is_empty() {
                break;
            }
            walked.extend(result.rows.into_iter().map(|r| r.key));
        }
        // Without writes in between, pages follow the unpaged order exactly.
        assert_eq!(walked, all);
        all.sort_unstable();
        all.dedup();
        assert_eq!(all.len(), 66);
        Ok(())
    }

    /// A load with bad numbers, repeated keys, unindexed fields and record-free rows.
    fn bulk_input() -> Vec<(String, Vec<(&'static str, String)>)> {
        (0..2000)
            .map(|n: u32| {
                let key = format!("k{}", n % 1500); // keys 0..500 repeat
                let mut fields = vec![("color", ["red", "green", "blue"][n as usize % 3].into())];
                if !n.is_multiple_of(4) {
                    fields.push(("price", format!("{}.50", n % 37)));
                }
                if n % 97 == 5 {
                    fields.push(("price", "not-a-number".into()));
                }
                if n.is_multiple_of(5) {
                    fields.push(("note", format!("note {}", n % 7)));
                }
                if n.is_multiple_of(11) {
                    fields.clear();
                }
                (key, fields)
            })
            .collect()
    }

    fn matching_keys(coll: &Collection, filter: &Filter) -> Vec<String> {
        let mut keys: Vec<String> = coll
            .inner
            .shards
            .iter()
            .flat_map(|shard| shard.read().matching_keys(filter))
            .collect();
        keys.sort_unstable();
        keys
    }

    #[test]
    fn insert_batch_matches_one_by_one_inserts() {
        let input = bulk_input();
        let single = collection();
        // Pre-existing data: some shards take the normal path from the start.
        single.insert("k3", &[("color", b"old")]).expect("valid");
        let mut expected_rejected = Vec::new();
        let mut expected_loaded = 0;
        for (key, fields) in &input {
            let fields: Vec<(&str, &[u8])> =
                fields.iter().map(|(n, v)| (*n, v.as_bytes())).collect();
            match single.insert(key, &fields) {
                Ok(()) => expected_loaded += 1,
                Err(error) => expected_rejected.push((key.clone(), error.to_string())),
            }
        }
        assert!(!expected_rejected.is_empty());

        for chunk_size in [1, 7, 64, 100_000] {
            let bulk = collection();
            bulk.insert("k3", &[("color", b"old")]).expect("valid");
            let report = bulk.insert_batch(
                input
                    .iter()
                    .cloned()
                    .map(|(key, fields)| (key, fields, None)),
                BatchOptions {
                    chunk_size: NonZeroUsize::new(chunk_size).expect("nonzero"),
                },
            );
            assert_eq!(report.loaded, expected_loaded, "chunk {chunk_size}");
            let rejected: Vec<(String, String)> = report
                .rejected
                .iter()
                .map(|(key, error)| (key.clone(), error.to_string()))
                .collect();
            assert_eq!(rejected, expected_rejected, "chunk {chunk_size}");
            for shard in &bulk.inner.shards {
                assert_eq!(shard.read().check_invariants(), Ok(()));
            }
            assert_eq!(bulk.len(), single.len());
            for n in 0..1500 {
                let key = format!("k{n}");
                assert_eq!(bulk.get(&key), single.get(&key), "key {key}");
            }
            for filter in [
                Filter::All,
                Filter::eq("color", "red"),
                Filter::eq("color", "old"),
                Filter::eq("price", "3.5"),
                Filter::range(
                    "price",
                    Bound::Included(Number::new(10.0).expect("finite")),
                    Bound::Unbounded,
                ),
                Filter::Exists("price".into()),
                Filter::Missing("color".into()),
                Filter::Not(Box::new(Filter::eq("color", "blue"))),
            ] {
                assert_eq!(
                    matching_keys(&bulk, &filter),
                    matching_keys(&single, &filter)
                );
            }
        }
    }

    #[test]
    fn insert_batch_accepts_borrowed_and_empty_input() {
        let coll = collection();
        let fields: &[(&str, &[u8])] = &[("color", b"red")];
        let records = [("a", fields), ("b", &[])];
        let report = coll.insert_batch(
            records
                .iter()
                .map(|(key, fields)| (*key, fields.iter().copied(), None)),
            BatchOptions::default(),
        );
        assert_eq!(report.loaded, 2);
        assert!(report.rejected.is_empty());
        assert_eq!(coll.get("b"), Some(vec![]));
        let none = std::iter::empty::<(&str, [(&str, &str); 1], Option<Duration>)>();
        let report = coll.insert_batch(none, BatchOptions::default());
        assert_eq!(report.loaded, 0);
        assert_eq!(coll.len(), 2);
    }

    #[derive(Clone, Copy)]
    enum Op {
        Insert,
        Merge,
        Remove,
        Delete,
    }

    #[test]
    fn batches_preserve_order_duplicates_and_per_record_errors() {
        let coll = collection();
        assert_eq!(coll.inner.shards.len(), 8);
        let other = (0..1024)
            .map(|n| n.to_string())
            .find(|key| coll.shard_index(key) != coll.shard_index("a"))
            .expect("a key on another shard");
        let inputs: [RecordInput<'_>; 5] = [
            ("a", &[("color", b"red")]),
            (&other, &[("price", b"NaN")]),
            ("a", &[("color", b"blue")]),
            (&other, &[("price", b"10.50")]),
            ("a", &[("price", b"NaN")]),
        ];
        let outcomes = coll.insert_many(&inputs);
        assert_eq!(outcomes.len(), inputs.len());
        for (i, result) in outcomes.into_iter().enumerate() {
            if i == 1 || i == 4 {
                assert!(matches!(result, Err(crate::Error::InvalidNumber(_))));
            } else {
                assert!(result.is_ok());
            }
        }
        let other_fields: RecordFields = vec![("price".into(), b"10.5".to_vec())];
        let a_fields: RecordFields = vec![("color".into(), b"blue".to_vec())];
        assert_eq!(
            coll.get_many(&[&other, "missing", "a", &other]),
            vec![
                Some(other_fields.clone()),
                None,
                Some(a_fields),
                Some(other_fields)
            ]
        );
        assert_eq!(
            coll.delete_many(&["a", &other, "a", "missing", &other]),
            vec![true, true, false, false, false]
        );
        assert!(coll.is_empty());
        assert!(coll.insert_many(&[]).is_empty());
        assert!(coll.get_many(&[]).is_empty());
        assert!(coll.delete_many(&[]).is_empty());
    }

    #[test]
    fn overlapping_writes_match_serial_replay() {
        const THREADS: usize = 8;
        const WRITES: usize = 10_000;
        const KEYS: usize = 97;
        let coll = collection();
        let start = Barrier::new(THREADS);
        let next = std::sync::atomic::AtomicUsize::new(0);
        let mut history = thread::scope(|scope| {
            (0..THREADS)
                .map(|worker| {
                    let (coll, start, next) = (coll.clone(), &start, &next);
                    scope.spawn(move || {
                        let mut history = Vec::with_capacity(WRITES);
                        start.wait();
                        for i in 0..WRITES {
                            let index = (i * 31 + worker * 11) % KEYS;
                            let key = index.to_string();
                            let worker_color = format!("worker-{worker}");
                            let price = (i % 128).to_string();
                            let op = match (i / KEYS + i + worker) % 4 {
                                0 => Op::Insert,
                                1 => Op::Merge,
                                2 => Op::Remove,
                                _ => Op::Delete,
                            };
                            coll.write_key(&key, |shard, _| {
                                match op {
                                    Op::Insert => shard
                                        .insert(&key, &[("color", worker_color.as_bytes())])
                                        .expect("valid text"),
                                    Op::Merge => shard
                                        .set_fields(&key, &[("price", price.as_bytes())])
                                        .expect("valid number"),
                                    Op::Remove => {
                                        shard.remove_fields(&key, &["color"]);
                                    }
                                    Op::Delete => {
                                        shard.delete(&key);
                                    }
                                }
                                // Stamp inside the actual shard lock so conflicting writes
                                // are replayed in their real order, not their attempt order.
                                let seq = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                                history.push((seq, index, op, worker_color, price));
                            });
                        }
                        history
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .flat_map(|thread| thread.join().expect("writer"))
                .collect::<Vec<_>>()
        });
        assert_eq!(history.len(), THREADS * WRITES);
        history.sort_unstable_by_key(|entry| entry.0);
        let mut expected = BTreeMap::<usize, BTreeMap<&str, String>>::new();
        for (_, key, op, color, price) in history {
            match op {
                Op::Insert => {
                    expected.insert(key, BTreeMap::from([("color", color)]));
                }
                Op::Merge => {
                    expected.entry(key).or_default().insert("price", price);
                }
                Op::Remove => {
                    if let Some(fields) = expected.get_mut(&key) {
                        fields.remove("color");
                    }
                }
                Op::Delete => {
                    expected.remove(&key);
                }
            }
        }
        for shard in &coll.inner.shards {
            assert_eq!(shard.read().check_invariants(), Ok(()));
        }
        assert_eq!(coll.len(), expected.len());
        for key in 0..KEYS {
            let actual = coll.get(&key.to_string()).map(|fields| {
                fields
                    .into_iter()
                    .map(|(name, value)| {
                        (name.to_string(), String::from_utf8(value).expect("UTF-8"))
                    })
                    .collect::<BTreeMap<_, _>>()
            });
            let expected = expected.remove(&key).map(|fields| {
                fields
                    .into_iter()
                    .map(|(name, value)| (name.to_owned(), value))
                    .collect::<BTreeMap<_, _>>()
            });
            assert_eq!(actual, expected, "key {key}");
        }
    }

    /// T019: the page's rows are copied in a second read; if a shard was written to
    /// in between, the query runs again and still returns a consistent, correct page.
    #[test]
    fn sorted_page_survives_a_write_between_picking_and_copying() -> Result<()> {
        let db = Database::new(Config {
            shards_per_collection: NonZeroUsize::new(4).expect("nonzero"),
            ..Config::default()
        });
        let coll = db.create_collection("items", Schema::new().numeric("n"))?;
        for i in 0..40u32 {
            coll.insert(&format!("k{i:02}"), &[("n", i.to_string().as_bytes())])?;
        }
        let query = Query::new().sort_by("n", crate::query::Order::Asc).limit(5);
        let sort_fields = sort::resolve(&query.sort, |name| coll.inner.names.get(name))?;
        let view = coll.view();

        // Pick candidates without rows and check the copy step on its own.
        let shards = coll.run_shards(&query, &sort_fields, None, view, false)?;
        let epochs: Vec<u64> = shards.iter().map(|shard| shard.epoch).collect();
        let streams = shards.into_iter().map(|shard| shard.sorted).collect();
        let mut page = query.page_of(sort::merge(streams, &sort_fields, 5).into_iter());
        assert_eq!(page.len(), 5);
        assert!(
            coll.copy_page_rows(&query, &epochs, &mut page)?,
            "unchanged"
        );
        assert!(page.iter().all(|(_, candidate)| candidate.row.is_some()));

        // A write lands between the picks and the copy: the copy step refuses, and
        // `sorted_page` reruns and returns the page of the new state, rows included.
        let stale = coll.run_shards(&query, &sort_fields, None, view, false)?;
        let keys_only = query.clone().keys_only();
        let key_picks = coll.run_shards(&keys_only, &sort_fields, None, view, false)?;
        coll.insert("k00", &[("n", b"-1")])?;
        coll.insert("k01", &[("n", b"-2")])?;
        // The keys-only page is complete at pick time, even if a winner changes rank.
        let (total, page) = coll.sorted_page(&keys_only, &sort_fields, view, key_picks)?;
        assert_eq!(total, 40);
        let rows: Vec<_> = page
            .into_iter()
            .map(|(_, c)| c.row.expect("key row"))
            .collect();
        assert!(rows.iter().all(|row| row.fields.is_empty()));
        let keys: Vec<_> = rows.iter().map(|row| row.key.as_ref()).collect();
        assert_eq!(keys, ["k00", "k01", "k02", "k03", "k04"]);

        let (total, page) = coll.sorted_page(&query, &sort_fields, view, stale)?;
        assert_eq!(total, 40);
        let rows: Vec<Row> = page.into_iter().filter_map(|(_, c)| c.row).collect();
        let keys: Vec<&str> = rows.iter().map(|row| &*row.key).collect();
        assert_eq!(keys, ["k01", "k00", "k02", "k03", "k04"]);

        // The public query reflects the latest state.
        let keys: Vec<String> = coll
            .query(&query.clone().keys_only())?
            .rows
            .iter()
            .map(|row| row.key.to_string())
            .collect();
        assert_eq!(keys, ["k01", "k00", "k02", "k03", "k04"]);
        Ok(())
    }

    #[test]
    fn the_steps_of_a_copy_get_longer_while_writes_undo_them() {
        let mut pace = Pace::new();
        assert_eq!(pace.next(1000, Duration::ZERO), Some(COPY_STEP));
        // Half of what was copied changes: that is no reason yet.
        pace.stepped(1000, 900);
        assert_eq!(pace.next(950, Duration::ZERO), Some(COPY_STEP));
        pace.stepped(950, 850);
        assert_eq!(pace.next(901, Duration::ZERO), Some(COPY_STEP * 2));
        // It stays so when the writes get fewer, and grows when they take most of the time.
        pace.stepped(901, 700);
        assert_eq!(pace.next(700, Duration::ZERO), Some(COPY_STEP * 2));
        pace.stepped(700, 500);
        assert_eq!(pace.next(500, COPY_STEP * 5), Some(COPY_STEP * 4));
        let mut steps = 0;
        while let Some(step) = pace.next(1000, Duration::ZERO) {
            assert!(step <= LONGEST_STEP);
            pace.stepped(1000, 900);
            steps += 1;
            assert!(steps < 20);
        }
        assert_eq!(pace.step, LONGEST_STEP);
        // Slow writes alone do not end the copy.
        pace.stepped(1000, 900);
        assert_eq!(pace.next(900, LONGEST_STEP * 9), Some(LONGEST_STEP));
    }

    /// A copy that falls behind says so, so that the caller waits before the next one, and leaves
    /// the shard as it was: new records take the places of deleted ones again.
    #[test]
    fn a_copy_that_falls_behind_is_given_up() -> Result<()> {
        let db = Database::new(Config {
            shards_per_collection: NonZeroUsize::MIN,
            ..Config::default()
        });
        let coll = db.create_collection("items", Schema::new())?;
        for i in 0..1000 {
            coll.insert(&format!("k{i}"), &[])?;
        }
        for i in 100..1000 {
            coll.delete(&format!("k{i}"));
        }
        let places = || coll.inner.shards[0].read().room();
        let before = places();
        // As after the longest step, when the writes changed more than it copied.
        let behind = Pace {
            step: LONGEST_STEP,
            last: Some((0, 0)),
        };
        assert_eq!(coll.free_at_pace(0, || false, behind), Freed::Behind);
        assert_eq!(places(), before);
        coll.insert("new", &[])?;
        coll.delete("new");
        assert_eq!(places(), before, "a free place was used");
        assert_eq!(coll.free_unused_room(0, || false), Freed::Done);
        assert_eq!(coll.len(), 100);
        Ok(())
    }

    /// The memory of a shard is freed between the picks and the copy of the rows, which gives the
    /// records new ids: the page has the rows that were picked.
    #[test]
    fn a_page_survives_freed_memory_between_picking_and_copying() -> Result<()> {
        let db = Database::new(Config {
            shards_per_collection: NonZeroUsize::new(2).expect("nonzero"),
            ..Config::default()
        });
        let coll = db.create_collection("items", Schema::new().numeric("n"))?;
        for i in 0..4000u32 {
            coll.insert(&format!("k{i:04}"), &[("n", i.to_string().as_bytes())])?;
        }
        for i in (0..4000u32).filter(|i| i % 4 != 0) {
            coll.delete(&format!("k{i:04}"));
        }
        let view = coll.view();
        let sorted = Query::new()
            .sort_by("n", crate::query::Order::Desc)
            .limit(5);
        let sort_fields = sort::resolve(&sorted.sort, |name| coll.inner.names.get(name))?;
        let unsorted = Query::new().offset(700).limit(5);
        let wanted = coll.query(&unsorted)?.rows;
        let picked = coll.run_shards(&sorted, &sort_fields, None, view, false)?;
        let ids = coll.run_shards(&unsorted, &[], None, view, false)?;
        while db.free_unused_memory() {}
        for shard in coll.inner.shards.iter() {
            assert_eq!(shard.read().check_invariants(), Ok(()));
        }
        let (total, page) = coll.sorted_page(&sorted, &sort_fields, view, picked)?;
        assert_eq!(total, 1000);
        let rows: Vec<Row> = page.into_iter().filter_map(|(_, c)| c.row).collect();
        let keys: Vec<&str> = rows.iter().map(|row| &*row.key).collect();
        assert_eq!(keys, ["k3996", "k3992", "k3988", "k3984", "k3980"]);
        assert!(rows
            .iter()
            .all(|row| *row.key == *format!("k{}", String::from_utf8_lossy(&row.fields[0].1))));
        assert_eq!(coll.unsorted_page(&unsorted, view, ids)?, (1000, wanted));
        Ok(())
    }

    /// The same for an order by key, which has no sort fields: the rerun keeps that order and
    /// the position.
    #[test]
    fn page_by_key_survives_a_write_between_picking_and_copying() -> Result<()> {
        let db = Database::new(Config {
            shards_per_collection: NonZeroUsize::new(4).expect("nonzero"),
            ..Config::default()
        });
        let coll = db.create_collection("items", Schema::new().numeric("n"))?;
        for i in (0..40u32).rev() {
            coll.insert(&format!("k{i:02}"), &[("n", b"1")])?;
        }
        let query = Query::new().sort_by_key().limit(5);
        let position = coll.query(&query)?.position.expect("the page has rows");
        let query = query.after(position);
        let view = coll.view();
        let stale = coll.run_shards(&query, &[], None, view, false)?;
        assert!(stale.iter().all(|shard| shard.sorted.len() <= 5));
        coll.delete("k05");
        coll.insert("k04a", &[("n", b"2")])?;
        coll.insert("k00a", &[("n", b"2")])?;
        let (total, page) = coll.sorted_page(&query, &[], view, stale)?;
        assert_eq!(total, 41);
        let rows: Vec<Row> = page.into_iter().filter_map(|(_, c)| c.row).collect();
        let keys: Vec<&str> = rows.iter().map(|row| &*row.key).collect();
        assert_eq!(keys, ["k04a", "k06", "k07", "k08", "k09"]);
        assert!(rows.iter().all(|row| row.fields.len() == 1));
        Ok(())
    }

    #[test]
    fn tag_tokens_are_the_live_records_tokens() -> Result<()> {
        use crate::expiry::ManualClock;
        use crate::schema::TagOptions;
        let clock = Arc::new(ManualClock::new(std::time::UNIX_EPOCH));
        let db = Database::new(Config {
            shards_per_collection: NonZeroUsize::new(4).expect("nonzero"),
            clock: clock.clone(),
            expiry_tick: Duration::from_secs(3600),
            ..Config::default()
        });
        let sensitive = TagOptions {
            case_sensitive: true,
            ..TagOptions::default()
        };
        let whole = TagOptions {
            whole: true,
            case_sensitive: true,
            ..TagOptions::default()
        };
        let coll = db.create_collection(
            "items",
            Schema::new()
                .tag("t", TagOptions::default())
                .tag("cs", sensitive)
                .tag("w", whole)
                .numeric("n"),
        )?;
        let tokens = |field: &str| -> Result<Vec<String>> {
            Ok(coll
                .tag_tokens(field)?
                .into_iter()
                .map(|t| String::from_utf8_lossy(&t).into_owned())
                .collect())
        };
        assert!(tokens("t")?.is_empty());
        coll.insert(
            "a",
            &[("t", b"Red, blue"), ("cs", b"Red,red"), ("w", b"A,b")],
        )?;
        coll.insert("b", &[("t", b"RED,green ,, "), ("cs", b"x"), ("w", b"A,b")])?;
        coll.insert_with_ttl("c", &[("t", b"zed,red")], Duration::from_millis(10))?;
        assert_eq!(tokens("t")?, ["blue", "green", "red", "zed"]);
        assert_eq!(tokens("cs")?, ["Red", "red", "x"]);
        assert_eq!(tokens("w")?, ["A,b"]);
        // A tag goes once its last record is deleted…
        assert!(coll.delete("b"));
        assert_eq!(tokens("t")?, ["blue", "red", "zed"]);
        assert_eq!(tokens("cs")?, ["Red", "red"]);
        // …or changed…
        coll.set_fields("a", &[("t", b"blue")])?;
        assert_eq!(tokens("t")?, ["blue", "red", "zed"]);
        // …or expires, even before it is removed; one still held by a live record stays.
        clock.advance(Duration::from_millis(10));
        assert_eq!(tokens("t")?, ["blue"]);
        assert_eq!(coll.remove_due(100), 1);
        assert_eq!(tokens("t")?, ["blue"]);
        assert!(matches!(coll.tag_tokens("n"), Err(Error::WrongFieldType(f)) if f == "n"));
        assert!(matches!(coll.tag_tokens("zz"), Err(Error::UnknownField(f)) if f == "zz"));
        Ok(())
    }

    /// A prefix stands for the words each shard has, next to words that are the same on all.
    #[test]
    fn the_statistics_of_a_query_have_the_words_of_every_shard() -> Result<()> {
        use crate::query::filter::Pattern;
        use crate::schema::TagOptions;
        let words = TagOptions {
            words: true,
            ..TagOptions::default()
        };
        let db = Database::new(Config {
            shards_per_collection: NonZeroUsize::new(8).expect("nonzero"),
            ..Config::default()
        });
        let coll = db.create_collection("c", Schema::new().tag("t", words))?;
        for i in 0..40 {
            let value = format!("red shoe{}", i % 20);
            coll.insert(&format!("k{i}"), &[("t", value.as_bytes())])?;
        }
        let stats = |filter: Filter| {
            let query = Query::new()
                .filter(filter)
                .scored(ScoreSpec::new([("t", 1.0)]));
            coll.score_stats_for(&query)
        };
        let red = || Filter::eq("t", "red");
        let shoes = || Filter::Pattern("t".to_owned(), Pattern::Prefix(b"shoe".to_vec()));
        let all: Vec<(Vec<u8>, u64)> = std::iter::once((b"red".to_vec(), 40))
            .chain((0..20).map(|i| (format!("shoe{i}").into_bytes(), 2)))
            .collect::<BTreeMap<_, _>>()
            .into_iter()
            .collect();
        for (filter, expected) in [
            (red(), &all[..1]),
            (Filter::and([red(), shoes()]), &all[..]),
            (Filter::and([red(), Filter::or([red(), shoes()])]), &all[..]),
        ] {
            let stats = stats(filter)?;
            let terms: Vec<_> = stats.terms().map(|(t, n)| (t.to_vec(), n)).collect();
            assert_eq!((stats.docs(), terms.as_slice()), (40, expected));
        }
        Ok(())
    }

    /// The statistics a BM25 score reads (T167): documents, their word length with the field
    /// weights, and the documents holding each token, through writes, deletes and expiry,
    /// whichever way the records got in.
    #[test]
    fn score_stats_follow_the_live_documents() -> Result<()> {
        use crate::expiry::ManualClock;
        use crate::schema::TagOptions;
        let clock = Arc::new(ManualClock::new(std::time::UNIX_EPOCH));
        let db = Database::new(Config {
            shards_per_collection: NonZeroUsize::new(4).expect("nonzero"),
            clock: clock.clone(),
            expiry_tick: Duration::from_secs(3600),
            ..Config::default()
        });
        let words = TagOptions {
            words: true,
            ..TagOptions::default()
        };
        let schema = || {
            Schema::new()
                .tag("title", words.clone())
                .tag("body", words.clone())
        };
        let fields = [("title", 2.0), ("body", 1.0)];
        let tokens = [b"two".to_vec(), b"three".to_vec(), b"nothing".to_vec()];
        // (documents, their length, documents holding `two`, `three` and `nothing`)
        let check = |coll: &Collection, want: (u64, u64, [u64; 3])| {
            let stats = coll.score_stats(&fields, &tokens);
            let got = (
                stats.docs(),
                stats.total_length(),
                [
                    stats.term_docs(b"two"),
                    stats.term_docs(b"three"),
                    stats.term_docs(b"nothing"),
                ],
            );
            assert_eq!(got, want);
            for shard in coll.inner.shards.iter() {
                assert_eq!(shard.read().check_invariants(), Ok(()));
            }
        };
        let single = db.create_collection("single", schema())?;
        let batch = db.create_collection("batch", schema())?;
        type Row<'a> = (&'a str, Vec<(&'a str, &'a str)>, Option<Duration>);
        let rows: Vec<Row> = vec![
            (
                "a",
                vec![("title", "one two"), ("body", "two two three")],
                None,
            ),
            ("b", vec![("body", "two")], None),
            (
                "c",
                vec![("title", "three")],
                Some(Duration::from_millis(10)),
            ),
        ];
        for (key, row, ttl) in &rows {
            let row: Vec<(&str, &[u8])> = row.iter().map(|&(n, v)| (n, v.as_bytes())).collect();
            match ttl {
                Some(ttl) => single.insert_with_ttl(key, &row, *ttl)?,
                None => single.insert(key, &row)?,
            }
        }
        let report = batch.insert_batch(rows, crate::bulk::BatchOptions::default());
        assert_eq!(report.loaded, 3);
        // a: title 2 words at weight 2, body 3 words = 7; b: 1; c: 1 word at weight 2 = 2.
        for coll in [&single, &batch] {
            check(coll, (3, 10, [2, 2, 0]));
        }
        let a = single.doc_terms("a", &fields).expect("a exists");
        assert_eq!((a.length(), a.freq(b"two"), a.freq(b"one")), (7, 4, 2));
        assert_eq!(single.doc_terms("zzz", &fields), None);
        for coll in [&single, &batch] {
            // An update: a is now 4 + 1 and no longer holds `three`.
            coll.set_fields("a", &[("body", b"nine")])?;
            check(coll, (3, 8, [2, 1, 0]));
        }
        clock.advance(Duration::from_millis(10));
        for coll in [&single, &batch] {
            // c is due: out of every count before it is removed, and after.
            check(coll, (2, 6, [2, 0, 0]));
            assert_eq!(coll.doc_terms("c", &fields), None);
            assert_eq!(coll.remove_due(100), 1);
            check(coll, (2, 6, [2, 0, 0]));
            assert!(coll.delete("b"));
            check(coll, (1, 5, [1, 0, 0]));
        }
        Ok(())
    }

    /// Builds a collection of word documents on `shards` shards.
    fn word_docs(shards: usize, docs: &[(&str, &str, &str)]) -> Result<Collection> {
        use crate::schema::TagOptions;
        let db = Database::new(Config {
            shards_per_collection: NonZeroUsize::new(shards).expect("nonzero"),
            ..Config::default()
        });
        let words = TagOptions {
            words: true,
            ..TagOptions::default()
        };
        let coll = db.create_collection(
            "docs",
            Schema::new()
                .tag("title", words.clone())
                .tag("body", words.clone()),
        )?;
        for &(key, title, body) in docs {
            coll.insert(
                key,
                &[("title", title.as_bytes()), ("body", body.as_bytes())],
            )?;
        }
        Ok(coll)
    }

    const DOCS: [(&str, &str, &str); 5] = [
        ("a", "fox", "fox"),
        ("b", "dog", "a quick fox jumps over the lazy dog"),
        ("c", "fox fox", "fox hunt"),
        ("d", "cat", "foxes and dogs"),
        ("e", "bird", "nothing here"),
    ];

    fn scored_query(filter: Filter) -> Query {
        Query::new()
            .filter(filter)
            .keys_only()
            .scored(crate::query::ScoreSpec::new([
                ("title", 1.0),
                ("body", 1.0),
            ]))
    }

    /// A scored query lists its rows by score, then key; the scores are Redis's BM25, whatever
    /// the number of shards (T175).
    #[test]
    fn scored_queries_rank_by_bm25_whatever_the_shard_count() -> Result<()> {
        use crate::score::{score, DocTerms, ScoreNode, ScoreStats};
        let query = scored_query(Filter::eq("body", "fox"));
        let reference = word_docs(1, &DOCS)?.query(&query)?;
        assert_eq!(reference.total, 4 - 1); // a, b, c hold `fox` in the body; d only `foxes`
        let keys = |r: &QueryResult| {
            r.rows
                .iter()
                .map(|row| row.key.to_string())
                .collect::<Vec<_>>()
        };
        // `a` and `c`: `fox` twice in short documents; `b`: once in a long one.
        assert_eq!(keys(&reference), ["a", "c", "b"]);
        // Worked out from the formula: 5 documents of 2, 7, 4, 3 and 3 words (stopwords like `a` and
        // `the` are no words).
        let mut stats = ScoreStats::new();
        for length in [2, 7, 4, 3, 3] {
            stats.add_document(length);
        }
        stats.add_term(b"fox", 3);
        let options = crate::schema::TagOptions {
            words: true,
            ..Default::default()
        };
        let mut doc = DocTerms::new();
        doc.add_field(&options, b"fox", 1.0);
        doc.add_field(&options, b"fox", 1.0);
        let want = score(&ScoreNode::term("fox"), &doc, &stats, 1.0)
            .expect("matches")
            .score;
        assert_eq!(reference.rows[0].score, Some(want));
        // Every shard count scores the same.
        for shards in [2, 3, 8] {
            let result = word_docs(shards, &DOCS)?.query(&query)?;
            assert_eq!(result, reference, "{shards} shards");
        }
        // A page of the ranking, the total unchanged.
        let page = word_docs(4, &DOCS)?.query(&query.clone().offset(1).limit(1))?;
        assert_eq!((page.total, keys(&page)), (3, vec!["c".to_owned()]));
        Ok(())
    }

    /// Expansions, phrases, alternatives and negations score by the words they match (T175).
    #[test]
    fn scored_queries_follow_the_shape_of_the_filter() -> Result<()> {
        use crate::query::filter::Pattern;
        let coll = word_docs(3, &DOCS)?;
        let run = |filter| -> Result<Vec<(String, f64)>> {
            Ok(coll
                .query(&scored_query(filter))?
                .rows
                .iter()
                .map(|row| (row.key.to_string(), row.score.expect("scored")))
                .collect())
        };
        // `fox*` is the union of `fox` and `foxes`: `d` matches too.
        let prefix = run(Filter::Pattern(
            "body".into(),
            Pattern::Prefix(b"fox".to_vec()),
        ))?;
        let keys: Vec<&str> = prefix.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(keys.len(), 4);
        assert!(keys.contains(&"d"));
        // An AND adds its words' scores: more than either alone.
        let one = run(Filter::eq("body", "fox"))?;
        let both = run(Filter::and([
            Filter::eq("body", "fox"),
            Filter::eq("body", "hunt"),
        ]))?;
        assert_eq!(both.len(), 1);
        let fox_in_c = one
            .iter()
            .find(|(k, _)| k == "c")
            .map(|(_, s)| *s)
            .expect("c");
        assert!(both[0].1 > fox_in_c);
        // A word looked for in two fields is one term: its score is not counted twice.
        let twice = run(Filter::or([
            Filter::eq("title", "fox"),
            Filter::eq("body", "fox"),
        ]))?;
        let by_key = |rows: &[(String, f64)], key: &str| {
            rows.iter().find(|(k, _)| k == key).map(|(_, s)| *s)
        };
        assert_eq!(by_key(&twice, "a"), by_key(&one, "a"));
        // A negation matches and adds nothing: the same scores as without it.
        let without = run(Filter::and([
            Filter::eq("body", "fox"),
            Filter::eq("body", "lazy").negated(),
        ]))?;
        let plain_scores = |rows: &[(String, f64)], key: &str| {
            rows.iter().find(|(k, _)| k == key).map(|(_, s)| *s)
        };
        assert_eq!(without.len(), 2);
        assert_eq!(plain_scores(&without, "a"), plain_scores(&one, "a"));
        // A phrase scores like its words together.
        let phrase = run(Filter::phrase("body", ["fox", "hunt"], Some(0), true))?;
        assert_eq!(phrase.len(), 1);
        assert_eq!(phrase[0].0, "c");
        // `*` scores every document by its length: the shortest first.
        let all = run(Filter::All)?;
        assert_eq!(all.len(), 5);
        assert_eq!(all[0].0, "a");
        assert!(all.windows(2).all(|w| w[0].1 >= w[1].1));
        Ok(())
    }

    /// With a sort the order is the sort's, and the page's rows still carry their scores and,
    /// on request, the account of them (T175).
    #[test]
    fn a_sorted_scored_query_keeps_its_order_and_scores_the_page() -> Result<()> {
        use crate::query::{Order, ScoreSpec};
        let coll = word_docs(3, &DOCS)?;
        let query = Query::new()
            .filter(Filter::eq("body", "fox"))
            .scored(ScoreSpec::new([("title", 1.0), ("body", 1.0)]).explain())
            .sort_by("title", Order::Asc)
            .limit(2);
        let result = coll.query(&query)?;
        // Titles `dog` (b), `fox` (a), `fox fox` (c): the first two.
        let keys: Vec<&str> = result.rows.iter().map(|row| row.key.as_ref()).collect();
        assert_eq!((result.total, keys), (3, vec!["b", "a"]));
        let unsorted = coll.query(&scored_query(Filter::eq("body", "fox")))?;
        for row in &result.rows {
            let same = unsorted
                .rows
                .iter()
                .find(|r| r.key == row.key)
                .expect("row");
            assert_eq!(row.score, same.score);
            let explain = row.explain.as_ref().expect("explained");
            assert!(
                explain.text.starts_with("Final BM25 : words BM25 "),
                "{explain:?}"
            );
        }
        // An unscored query carries none.
        let plain = coll.query(&Query::new().filter(Filter::eq("body", "fox")))?;
        assert!(plain
            .rows
            .iter()
            .all(|r| r.score.is_none() && r.explain.is_none()));
        Ok(())
    }

    /// Two partitions scored with their merged statistics rank like one collection holding every
    /// document; the parts cross the network as bytes (T175).
    #[test]
    fn partitions_score_alike_with_merged_statistics() -> Result<()> {
        use crate::query::parts::QueryParts;
        use crate::query::{Order, ScoreSpec};
        use crate::score::ScoreStats;
        let whole = word_docs(2, &DOCS)?;
        let halves = [word_docs(2, &DOCS[..2])?, word_docs(3, &DOCS[2..])?];
        for sort in [false, true] {
            let mut base = scored_query(Filter::eq("body", "fox")).limit(5);
            if sort {
                base = base.sort_by("title", Order::Desc);
            }
            let mut stats = ScoreStats::new();
            for half in &halves {
                stats.merge(&half.score_stats_for(&base)?);
            }
            let spec = ScoreSpec::new([("title", 1.0), ("body", 1.0)]).stats(Arc::new(stats));
            let query = base.clone().scored(spec);
            let mut parts = Vec::new();
            for half in &halves {
                parts.push(QueryParts::decode(&half.query_parts(&query)?.encode())?);
            }
            let merged = QueryParts::merge(parts, &query)?;
            assert_eq!(merged, whole.query(&base)?, "sorted: {sort}");
        }
        // Without the merged statistics a partition scores by its own: not the same.
        let alone = halves[0].query(&scored_query(Filter::eq("body", "fox")))?;
        let all = whole.query(&scored_query(Filter::eq("body", "fox")))?;
        assert_ne!(
            alone.rows[0].score,
            all.rows
                .iter()
                .find(|r| r.key == alone.rows[0].key)
                .expect("row")
                .score
        );
        Ok(())
    }

    /// Where only the text of some fields counts, so do only the records that have it, on every
    /// partition: the merged statistics give the scores of one collection.
    #[test]
    fn partitions_score_alike_by_the_text_of_one_field() -> Result<()> {
        use crate::query::parts::QueryParts;
        use crate::query::{filter::Pattern, ScoreSpec};
        use crate::score::ScoreStats;
        let whole = word_docs(2, &DOCS)?;
        let halves = [word_docs(2, &DOCS[..2])?, word_docs(3, &DOCS[2..])?];
        // A record with a title only is no document of the statistics.
        for part in [&whole, &halves[0]] {
            part.insert("t", &[("title", b"fox fox fox")])?;
        }
        let pattern = |field: &str| Filter::Pattern(field.into(), Pattern::Prefix(b"fo".to_vec()));
        for filter in [
            Filter::eq("body", "fox"),
            Filter::or([pattern("body"), pattern("title")]),
        ] {
            let fields = std::collections::BTreeSet::from(["body".to_owned()]);
            let spec =
                || ScoreSpec::new([("body", 1.0)]).only_text_of(filter.only_words_of(&fields));
            let base = Query::new().filter(filter.clone()).keys_only();
            let asked = base.clone().scored(spec());
            let mut stats = ScoreStats::new();
            for half in &halves {
                stats.merge(&half.score_stats_for(&asked)?);
            }
            assert_eq!(stats.docs(), 5);
            assert_eq!(stats, whole.score_stats_for(&asked)?);
            let query = base.scored(spec().stats(Arc::new(stats)));
            let mut parts = Vec::new();
            for half in &halves {
                parts.push(QueryParts::decode(&half.query_parts(&query)?.encode())?);
            }
            assert_eq!(QueryParts::merge(parts, &query)?, whole.query(&asked)?);
        }
        Ok(())
    }

    /// Statistics for other partitions count the words a pattern may find there; a collection
    /// scored on its own counts, and reads, only those it finds here (T175).
    #[test]
    fn only_statistics_to_merge_name_words_of_other_fields() -> Result<()> {
        use crate::query::filter::Pattern;
        let coll = word_docs(2, &DOCS)?;
        coll.insert("extra", &[("title", b"zebra"), ("body", b"zenith")])?;
        let query = scored_query(Filter::Pattern(
            "title".into(),
            Pattern::Prefix(b"ze".to_vec()),
        ));
        let merged = coll.score_stats_for(&query)?;
        let own = coll.own_score_stats_for(&query)?;
        let docs = |stats: &crate::score::ScoreStats| {
            let terms = stats.terms();
            terms
                .map(|(word, n)| (word.to_vec(), n))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            docs(&merged),
            [(b"zebra".to_vec(), 1), (b"zenith".to_vec(), 1)]
        );
        assert_eq!(docs(&own), [(b"zebra".to_vec(), 1)]);
        Ok(())
    }

    #[test]
    fn mass_expiry_keeps_every_shard_consistent() -> Result<()> {
        use crate::expiry::ManualClock;
        let clock = Arc::new(ManualClock::new(std::time::UNIX_EPOCH));
        let db = Database::new(Config {
            shards_per_collection: NonZeroUsize::new(4).expect("nonzero"),
            clock: clock.clone(),
            expiry_tick: Duration::from_secs(3600),
            ..Config::default()
        });
        let coll = db.create_collection("items", Schema::new().text("color").numeric("price"))?;
        for i in 0..400u32 {
            let fields: &[(&str, &[u8])] = &[("color", b"red"), ("price", b"3"), ("note", b"n")];
            let key = format!("k{i}");
            match i % 4 {
                0 => coll.insert(&key, fields)?,
                _ => coll.insert_with_ttl(&key, fields, Duration::from_millis(u64::from(i)))?,
            }
        }
        clock.advance(Duration::from_millis(250));
        // Removal by the thread's own path, in small batches.
        assert!(coll.remove_due(7) > 0);
        for shard in coll.inner.shards.iter() {
            assert_eq!(shard.read().check_invariants(), Ok(()));
        }
        clock.advance(Duration::from_secs(1));
        assert_eq!(coll.len(), 100);
        while coll.remove_due(7) > 0 {}
        assert_eq!(coll.stored_len(), 100);
        for shard in coll.inner.shards.iter() {
            let shard = shard.read();
            assert!(!shard.has_due(u64::MAX));
            assert_eq!(
                shard.len(),
                shard.len_at(View {
                    now: u64::MAX,
                    leaving: false
                })
            );
            assert_eq!(shard.check_invariants(), Ok(()));
        }
        assert_eq!(coll.len(), 100);
        // Persist and overwrite keep the queue and map in step.
        coll.insert_with_ttl("p", &[("color", b"red")], Duration::from_secs(5))?;
        coll.insert_with_ttl("q", &[("color", b"red")], Duration::from_secs(5))?;
        assert!(coll.persist("p"));
        coll.insert("q", &[])?;
        for shard in coll.inner.shards.iter() {
            assert_eq!(shard.read().check_invariants(), Ok(()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod snapshot_tests {
    use std::num::NonZeroUsize;
    use std::thread;

    use super::*;
    use crate::db::{Config, Database};
    use crate::expiry::SystemClock;
    use crate::query::filter::Filter;
    use crate::schema::Schema;

    fn collection() -> Collection {
        Database::new(Config {
            shards_per_collection: NonZeroUsize::new(8).expect("nonzero"),
            ..Config::default()
        })
        .create_collection("items", Schema::new().text("color").numeric("price"))
        .expect("valid collection")
    }

    /// Keys of `collection` that land in shard `index`.
    fn keys_in_shard(collection: &Collection, index: usize, count: usize) -> Vec<String> {
        (0..)
            .map(|i| format!("k{i}"))
            .filter(|key| collection.shard_index(key) == index)
            .take(count)
            .collect()
    }

    /// T062: while a snapshot holds a shard's read lock and a write to that shard waits
    /// for it, gets, queries and counts still run instead of queueing behind the write.
    #[test]
    fn reads_do_not_queue_behind_a_writer_waiting_for_a_snapshot() -> Result<()> {
        use std::sync::mpsc;
        use std::time::{Duration, Instant};

        let collection = collection();
        let keys = keys_in_shard(&collection, 0, 2);
        for i in 0..200 {
            collection.insert(&format!("k{i}"), &[("color", b"red"), ("price", b"5")])?;
        }
        // The snapshot's own read of shard 0 (fair, and counted), held throughout.
        let snapshot = collection.inner.shards[0].snapshot_read();
        let writer = {
            let (collection, key) = (collection.clone(), keys[0].clone());
            thread::spawn(move || collection.set_fields(&key, &[("price", b"6")]))
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while !collection.inner.shards[0].raw().is_locked_exclusive() {
            assert!(Instant::now() < deadline, "the write never queued");
            thread::yield_now();
        }
        // A writer is queued now: a fair reader of shard 0 would wait behind it.
        assert!(collection.inner.shards[0].raw().try_read().is_none());

        let (done, finished) = mpsc::channel();
        let reader = {
            let (collection, key) = (collection.clone(), keys[1].clone());
            thread::spawn(move || {
                let grouped = collection
                    .query(&Query::new().group_by(["color"]))
                    .map(|r| r.groups.len());
                let filtered = collection
                    .query(&Query::new().filter(Filter::eq("color", "red")).limit(500))
                    .map(|r| r.rows.len());
                let got = collection.get(&key).is_some();
                let many = collection.get_many(&[key.as_str()])[0].is_some();
                let counted = (collection.len(), collection.is_empty());
                let _ = done.send((grouped, filtered, got, many, counted));
            })
        };
        let outcome = finished.recv_timeout(Duration::from_secs(10));
        drop(snapshot);
        reader.join().expect("reader");
        writer.join().expect("writer")?;
        let (grouped, filtered, got, many, counted) =
            outcome.expect("reads finished while the write waited for the snapshot");
        assert_eq!(grouped?, 1);
        assert_eq!(filtered?, 200);
        assert!(got && many);
        assert_eq!(counted, (200, false));
        assert_eq!(
            collection
                .get(&keys[0])
                .and_then(|f| f.into_iter().find(|(n, _)| &**n == "price")),
            Some((Arc::from("price"), b"6".to_vec())),
            "the write went through once the snapshot let go"
        );
        Ok(())
    }

    /// T062, T110: writes get through while searches run back to back on every shard.
    #[test]
    fn writes_are_not_starved_by_continuous_searches() -> Result<()> {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::time::{Duration, Instant};

        let collection = collection();
        for i in 0..2_000 {
            let color = format!("c{}", i % 8);
            collection.insert(
                &format!("k{i}"),
                &[("color", color.as_bytes()), ("price", b"1")],
            )?;
        }
        const SEARCHERS: usize = 4;
        let stop = Arc::new(AtomicBool::new(false));
        // How many searchers have run a query: the writes start once all have (T125), so
        // they always run under searches, however busy the machine is.
        let searching = Arc::new(AtomicUsize::new(0));
        let searchers: Vec<_> = (0..SEARCHERS)
            .map(|_| {
                let (collection, stop) = (collection.clone(), Arc::clone(&stop));
                let searching = Arc::clone(&searching);
                thread::spawn(move || {
                    let query = Query::new().group_by(["color"]);
                    let mut runs = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        let _ = collection.query(&query);
                        if runs == 0 {
                            searching.fetch_add(1, Ordering::SeqCst);
                        }
                        runs += 1;
                    }
                    runs
                })
            })
            .collect();
        let deadline = Instant::now() + Duration::from_secs(60);
        while searching.load(Ordering::SeqCst) < SEARCHERS {
            // A searcher that stopped, or no start in time: stop the others first, then
            // fail with the searcher's own panic if it had one.
            if searchers.iter().any(|s| s.is_finished()) || Instant::now() >= deadline {
                stop.store(true, Ordering::Relaxed);
                for searcher in searchers {
                    if let Err(panic) = searcher.join() {
                        std::panic::resume_unwind(panic);
                    }
                }
                panic!("the searchers never all ran a query");
            }
            thread::sleep(Duration::from_millis(1));
        }
        let start = Instant::now();
        let mut slowest = Duration::ZERO;
        for i in 0..500 {
            let write = Instant::now();
            collection.set_fields(&format!("k{i}"), &[("price", b"2")])?;
            slowest = slowest.max(write.elapsed());
        }
        let took = start.elapsed();
        stop.store(true, Ordering::Relaxed);
        let runs: u64 = searchers
            .into_iter()
            .map(|s| s.join().expect("searcher"))
            .sum();
        assert!(runs > 0, "the searches ran");
        // A search here takes well under a millisecond, so a write that waits for a gap
        // between readers waits about that long; the bounds leave room for slow machines
        // and only catch writes being held off by the searches.
        assert!(
            slowest < Duration::from_millis(500),
            "slowest write {slowest:?}"
        );
        assert!(took < Duration::from_secs(10), "500 writes took {took:?}");
        Ok(())
    }

    /// T110: with no snapshot on the shard, a read that comes after a waiting write queues
    /// behind it, so reads that overlap without a break cannot hold the write off: the
    /// write gets the shard as soon as the reads that held it are done, and the later read
    /// sees the write.
    #[test]
    fn reads_queue_behind_a_waiting_write_when_no_snapshot_holds_the_shard() -> Result<()> {
        use std::sync::mpsc;
        use std::time::{Duration, Instant};

        let collection = collection();
        let keys = keys_in_shard(&collection, 0, 1);
        collection.insert(&keys[0], &[("color", b"red"), ("price", b"5")])?;
        // A query that holds shard 0 for as long as the test wants.
        let query = collection.inner.shards[0].query_read();
        let writer = {
            let (collection, key) = (collection.clone(), keys[0].clone());
            thread::spawn(move || collection.set_fields(&key, &[("price", b"6")]))
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while !collection.inner.shards[0].raw().is_locked_exclusive() {
            assert!(Instant::now() < deadline, "the write never queued");
            thread::yield_now();
        }
        let (done, finished) = mpsc::channel();
        let reader = {
            let (collection, key) = (collection.clone(), keys[0].clone());
            thread::spawn(move || {
                let price = collection
                    .get(&key)
                    .and_then(|f| f.into_iter().find(|(n, _)| &**n == "price"))
                    .map(|(_, v)| v);
                let _ = done.send(price);
            })
        };
        // Joining the held read, as `read_recursive` would, answers at once with the old
        // price; queueing behind the write answers only after the query lets go.
        let early = finished.recv_timeout(Duration::from_millis(200));
        drop(query);
        writer.join().expect("writer")?;
        let price = match early {
            Ok(price) => price,
            Err(_) => finished
                .recv_timeout(Duration::from_secs(10))
                .expect("the read finished after the write"),
        };
        reader.join().expect("reader");
        assert_eq!(
            price,
            Some(b"6".to_vec()),
            "the read queued behind the write"
        );
        Ok(())
    }

    /// T110: a snapshot's read counts itself on its shard only while it holds the lock, so
    /// query reads join it only then.
    #[test]
    fn a_snapshot_read_is_counted_while_it_holds_the_shard() {
        let collection = collection();
        let shard = &collection.inner.shards[0];
        assert_eq!(shard.snapshot_reads(), 0);
        {
            let first = shard.snapshot_read();
            let second = shard.snapshot_read();
            assert_eq!(shard.snapshot_reads(), 2);
            drop(first);
            assert_eq!(shard.snapshot_reads(), 1);
            assert_eq!(second.len(), 0);
        }
        assert_eq!(shard.snapshot_reads(), 0);
        // With no snapshot, query reads are fair again: none is held, so a write gets in.
        assert!(shard.raw().try_write().is_some());
    }

    /// The price stored under `key`, if any.
    fn price(collection: &Collection, key: &str) -> Option<Vec<u8>> {
        collection
            .get(key)
            .and_then(|f| f.into_iter().find(|(n, _)| &**n == "price"))
            .map(|(_, v)| v)
    }

    /// T110: a write session waits, at its first touch of a shard, for the reads that came
    /// before it; reads that come later wait until the session ends, even while it is
    /// between two of its writes.
    #[test]
    fn a_write_session_waits_for_earlier_reads_and_later_reads_wait_for_it() -> Result<()> {
        use std::sync::mpsc;
        use std::time::Duration;

        let collection = collection();
        let keys = keys_in_shard(&collection, 0, 1);
        collection.insert(&keys[0], &[("price", b"5")])?;
        // A query that came first and holds shard 0 for as long as the test wants.
        let query = collection.inner.shards[0].query_read();
        let (wrote, first_write) = mpsc::channel();
        let (resume, go_on) = mpsc::channel::<()>();
        let session = {
            let (collection, key) = (collection.clone(), keys[0].clone());
            thread::spawn(move || {
                crate::lock::write_session(|| -> Result<()> {
                    collection.set_fields(&key, &[("price", b"6")])?;
                    let _ = wrote.send(());
                    // Between two writes, until the test has started a read.
                    let _ = go_on.recv_timeout(Duration::from_secs(10));
                    collection.set_fields(&key, &[("price", b"7")])
                })
            })
        };
        assert!(
            first_write
                .recv_timeout(Duration::from_millis(200))
                .is_err(),
            "the session waited for the query that came before it"
        );
        drop(query);
        first_write
            .recv_timeout(Duration::from_secs(10))
            .expect("the session wrote once the query was done");
        let (read, answer) = mpsc::channel();
        let reader = {
            let (collection, key) = (collection.clone(), keys[0].clone());
            thread::spawn(move || {
                let _ = read.send(price(&collection, &key));
            })
        };
        let early = answer.recv_timeout(Duration::from_millis(200));
        let _ = resume.send(());
        session.join().expect("session")?;
        reader.join().expect("reader");
        assert!(
            early.is_err(),
            "a read that came during the session waited for its end"
        );
        let seen = answer
            .recv_timeout(Duration::from_secs(10))
            .expect("the read finished after the session");
        assert_eq!(seen, Some(b"7".to_vec()));
        Ok(())
    }

    /// T110: a read that came before a write session but waits at the gate for an earlier
    /// write gets the shard before the session's first write, not between two of them.
    #[test]
    fn a_read_waiting_at_the_gate_goes_before_a_later_session() -> Result<()> {
        use std::sync::mpsc;
        use std::time::{Duration, Instant};

        let collection = collection();
        let keys = keys_in_shard(&collection, 0, 1);
        collection.insert(&keys[0], &[("color", b"red"), ("price", b"5")])?;
        let shard = &collection.inner.shards[0];
        let wait_for = |what: &str, done: &dyn Fn() -> bool| {
            let deadline = Instant::now() + Duration::from_secs(10);
            while !done() {
                assert!(Instant::now() < deadline, "{what}");
                thread::yield_now();
            }
        };
        // A query holds the shard; a plain write queues behind it.
        let query = shard.query_read();
        let writer = {
            let (collection, key) = (collection.clone(), keys[0].clone());
            thread::spawn(move || collection.set_fields(&key, &[("color", b"blue")]))
        };
        wait_for("the write queued", &|| shard.raw().is_locked_exclusive());
        // A read comes and waits at the gate for that write.
        let (read, answer) = mpsc::channel();
        let reader = {
            let (collection, key) = (collection.clone(), keys[0].clone());
            thread::spawn(move || {
                let _ = read.send(price(&collection, &key));
            })
        };
        wait_for("the read came", &|| shard.arrivals().0 == 2);
        // Then a session comes, and makes two writes some time apart.
        let session = {
            let (collection, key) = (collection.clone(), keys[0].clone());
            thread::spawn(move || {
                crate::lock::write_session(|| -> Result<()> {
                    collection.set_fields(&key, &[("price", b"6")])?;
                    thread::sleep(Duration::from_millis(200));
                    collection.set_fields(&key, &[("price", b"7")])
                })
            })
        };
        // The insert and the queued write are the first two arrivals.
        wait_for("the session came", &|| shard.arrivals().1 == 3);
        drop(query);
        writer.join().expect("writer")?;
        session.join().expect("session")?;
        reader.join().expect("reader");
        let seen = answer
            .recv_timeout(Duration::from_secs(10))
            .expect("the read finished");
        assert_eq!(
            seen,
            Some(b"5".to_vec()),
            "the read went before the session"
        );
        assert_eq!(price(&collection, &keys[0]), Some(b"7".to_vec()));
        Ok(())
    }

    /// Waits until `done`, failing with `what` after ten seconds.
    fn wait_for(what: &str, done: &dyn Fn() -> bool) {
        use std::time::{Duration, Instant};

        let deadline = Instant::now() + Duration::from_secs(10);
        while !done() {
            assert!(Instant::now() < deadline, "{what}");
            thread::yield_now();
        }
    }

    /// T110: a read waits for every write that started before it, also when a write that
    /// started after it ends first (writes end at the gate in the order they started).
    #[test]
    fn a_read_waits_for_an_earlier_session_when_a_later_write_ends_first() -> Result<()> {
        use std::sync::mpsc;
        use std::time::Duration;

        let collection = collection();
        let keys = keys_in_shard(&collection, 0, 2);
        collection.insert(&keys[0], &[("price", b"5")])?;
        let shard = &collection.inner.shards[0];
        // A session writes the shard, then keeps its ticket until told to go on.
        let (go_on, told) = mpsc::channel::<()>();
        let session = {
            let (collection, key) = (collection.clone(), keys[0].clone());
            thread::spawn(move || {
                crate::lock::write_session(|| -> Result<()> {
                    collection.set_fields(&key, &[("price", b"6")])?;
                    let _ = told.recv();
                    collection.set_fields(&key, &[("price", b"7")])
                })
            })
        };
        wait_for("the session came", &|| shard.arrivals().1 == 2);
        // A read comes and waits at the gate for the session.
        let (read, answer) = mpsc::channel();
        let reader = {
            let (collection, key) = (collection.clone(), keys[0].clone());
            thread::spawn(move || {
                let _ = read.send(price(&collection, &key));
            })
        };
        wait_for("the read came", &|| shard.arrivals().0 == 1);
        // A plain write that comes after the read ends while the session still runs.
        collection.insert(&keys[1], &[("price", b"1")])?;
        assert_eq!(shard.arrivals().1, 3);
        assert!(
            answer.recv_timeout(Duration::from_millis(200)).is_err(),
            "the read went on in the middle of the session"
        );
        go_on.send(()).expect("the session waits");
        session.join().expect("session")?;
        reader.join().expect("reader");
        assert_eq!(
            answer.recv_timeout(Duration::from_secs(10)).expect("read"),
            Some(b"7".to_vec())
        );
        assert_eq!(shard.writes_through(), 3);
        Ok(())
    }

    /// T110 with T062: a write session that waits for a snapshot of one shard gives back its
    /// tickets on the other shards it touched, so their reads go on meanwhile; it takes them
    /// again at its next touch.
    #[test]
    fn a_session_waiting_for_a_snapshot_lets_reads_of_its_other_shards_through() -> Result<()> {
        use std::sync::mpsc;
        use std::time::Duration;

        let collection = collection();
        let first = keys_in_shard(&collection, 0, 1).remove(0);
        let second = keys_in_shard(&collection, 1, 1).remove(0);
        collection.insert(&first, &[("price", b"5")])?;
        collection.insert(&second, &[("price", b"5")])?;
        let snapshot = collection.inner.shards[1].snapshot_read();
        // The session writes shard 0, then waits for the snapshot to write shard 1.
        let session = {
            let (collection, first, second) = (collection.clone(), first.clone(), second.clone());
            thread::spawn(move || {
                crate::lock::write_session(|| -> Result<()> {
                    collection.set_fields(&first, &[("price", b"6")])?;
                    collection.set_fields(&second, &[("price", b"6")])?;
                    collection.set_fields(&first, &[("price", b"7")])
                })
            })
        };
        wait_for("the session waits for the snapshot", &|| {
            collection.inner.shards[1].raw().is_locked_exclusive()
        });
        let (read, answer) = mpsc::channel();
        let reader = {
            let (collection, first) = (collection.clone(), first.clone());
            thread::spawn(move || {
                let _ = read.send(price(&collection, &first));
            })
        };
        let seen = answer.recv_timeout(Duration::from_secs(10));
        drop(snapshot);
        assert_eq!(
            seen.ok(),
            Some(Some(b"6".to_vec())),
            "the read of shard 0 waited for the snapshot of shard 1"
        );
        reader.join().expect("reader");
        session.join().expect("session")?;
        assert_eq!(price(&collection, &first), Some(b"7".to_vec()));
        assert_eq!(price(&collection, &second), Some(b"6".to_vec()));
        // Shard 0: the inserts, the session's first ticket and the one it took again.
        assert_eq!(collection.inner.shards[0].arrivals().1, 3);
        assert_eq!(collection.inner.shards[0].writes_through(), 3);
        Ok(())
    }

    /// T110: a write session that panics still ends, so reads of the shards it touched do not
    /// wait for it forever, and the next session can start.
    #[test]
    fn a_write_session_that_panics_lets_reads_and_sessions_through() -> Result<()> {
        use std::sync::mpsc;
        use std::time::Duration;

        let collection = collection();
        let keys = keys_in_shard(&collection, 0, 1);
        collection.insert(&keys[0], &[("price", b"5")])?;
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            crate::lock::write_session(|| {
                let _ = collection.set_fields(&keys[0], &[("price", b"6")]);
                panic!("a command failed");
            })
        }));
        assert!(panicked.is_err());
        let (done, finished) = mpsc::channel();
        let reader = {
            let (collection, key) = (collection.clone(), keys[0].clone());
            thread::spawn(move || {
                let read = price(&collection, &key);
                let again = crate::lock::write_session(|| price(&collection, &key));
                let _ = done.send((read, again));
            })
        };
        let seen = finished
            .recv_timeout(Duration::from_secs(10))
            .expect("the read and the next session ran");
        reader.join().expect("reader");
        assert_eq!(seen, (Some(b"6".to_vec()), Some(b"6".to_vec())));
        Ok(())
    }

    /// T110: write sessions run one at a time.
    #[test]
    fn write_sessions_run_one_at_a_time() {
        use std::sync::mpsc;
        use std::time::Duration;

        let (entered, first_in) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let first = thread::spawn(move || {
            crate::lock::write_session(|| {
                let _ = entered.send(());
                let _ = released.recv_timeout(Duration::from_secs(10));
            })
        });
        first_in
            .recv_timeout(Duration::from_secs(10))
            .expect("the first session started");
        let (entered, second_in) = mpsc::channel();
        let second = thread::spawn(move || {
            crate::lock::write_session(|| {
                let _ = entered.send(());
            })
        });
        assert!(
            second_in.recv_timeout(Duration::from_millis(200)).is_err(),
            "the second session waited for the first"
        );
        let _ = release.send(());
        second_in
            .recv_timeout(Duration::from_secs(10))
            .expect("the second session started after the first ended");
        first.join().expect("first");
        second.join().expect("second");
    }

    /// While one shard is exported, only that shard's read lock is held: every other
    /// shard can still be written and this one can still be read.
    #[test]
    fn export_holds_only_one_shards_read_lock() -> Result<()> {
        let names = Arc::new(FieldNames::new());
        let schema = Schema::new().text("t").resolve(&names)?;
        let shards = NonZeroUsize::new(4).expect("nonzero");
        let clock = Arc::new(SystemClock);
        let collection = Collection::new(
            schema,
            names,
            shards,
            None,
            clock,
            Arc::new(DueRule::new(u64::MAX)),
            None,
        );
        for i in 0..100 {
            collection.insert(&format!("k{i}"), &[("t", b"x")])?;
        }
        let mut visited = 0;
        for index in 0..collection.shard_count() {
            collection.export_shard(index, |_| {
                visited += 1;
                for (other, shard) in collection.inner.shards.iter().enumerate() {
                    if other == index {
                        assert!(shard.raw().try_read().is_some(), "readers are not blocked");
                    } else {
                        assert!(
                            shard.raw().try_write().is_some(),
                            "other shards stay writable"
                        );
                    }
                }
            });
        }
        assert_eq!(visited, 100);
        Ok(())
    }
}
