//! The write log: every change to a [`Database`](crate::db::Database) as a numbered
//! entry.
//!
//! The log is off by default ([`Config::log_enabled`](crate::db::Config::log_enabled)).
//! When on, each change that succeeds gets a [`LogEntry`] with a **log sequence number**
//! (LSN): 1 for the first entry, then up by one per entry, gapless. LSNs are assigned
//! while the record's shard is write-locked, so the entries of one key are always in
//! the order the changes were applied. Recent entries are kept in memory, in encoded
//! form, as many as fit in [`Config::log_buffer_bytes`](crate::db::Config::log_buffer_bytes)
//! of memory.
//!
//! Entries are logical: the operation and its arguments, numbers in canonical form,
//! expiry as an absolute time in milliseconds since the Unix epoch. Applying the
//! entries in LSN order to an empty database with
//! [`Database::apply`](crate::db::Database::apply) gives the same records, values and
//! expiries.
//!
//! With the log on, every write numbers and encodes its entry under one lock shared by
//! all shards and collections, while still holding its shard's write lock. The log adds
//! that short serialisation to each write; with the log off, a write pays nothing.
//!
//! What is not logged: removal of due records (every database removes them by a
//! clock), writes that change nothing (a delete of a missing key), and
//! writes that fail. By default a database removes due records by its own clock, so a
//! replica that applies an entry after its own clock has passed the expiry time of the
//! record it touches may already have removed that record; the guarantee that applying the
//! log reproduces the primary holds when entries are applied before the affected expiry
//! times, or with [`Database::keep_due`](crate::db::Database::keep_due) on while the log is
//! applied. A replica that follows for long goes by the clock of the primary instead:
//! [`Database::log_time`](crate::db::Database::log_time) and
//! [`Database::keep_due_after`](crate::db::Database::keep_due_after). Writes through a
//! handle of a dropped collection are not logged either, because nothing can reach that
//! collection any more.
//!
//! ```
//! use rations::db::{Config, Database};
//! use rations::schema::Schema;
//!
//! let config = Config { log_enabled: true, ..Config::default() };
//! let primary = Database::new(config.clone());
//! let items = primary.create_collection("items", Schema::new().numeric("price"))?;
//! items.insert("lamp", &[("price", b"12.50")])?;
//!
//! let replica = Database::new(Config::default());
//! let entries = primary.log_from(1).unwrap_or_default();
//! assert_eq!(entries.len(), 2); // create collection, insert
//! for entry in &entries {
//!     replica.apply(entry)?;
//! }
//! assert_eq!(replica.collection("items")?.get("lamp"), items.get("lamp"));
//! # Ok::<(), rations::Error>(())
//! ```

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;

use crate::schema::{FieldType, TagOptions};
use crate::{Error, Result};

/// The format version written as the first byte of every encoded entry.
pub const FORMAT_VERSION: u8 = 1;

/// One change to a database. See the [module docs](self) for what is logged.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LogOp {
    /// A collection was created, with its schema's indexed fields.
    CreateCollection {
        /// The collection's name.
        name: String,
        /// The indexed fields and their types.
        fields: Vec<(String, FieldType)>,
    },
    /// A collection was dropped.
    DropCollection {
        /// The collection's name.
        name: String,
    },
    /// A record was inserted, replacing any record under the key (every insert, bulk
    /// load and snapshot restore, one entry per record), and its expiry set to
    /// `expires_at` (`None` for no expiry). Also a merge of fields that found no record.
    Put {
        /// The collection's name.
        collection: String,
        /// The record key.
        key: String,
        /// The record's fields; numbers in canonical form.
        fields: Vec<(String, Vec<u8>)>,
        /// The absolute expiry time in milliseconds since the Unix epoch.
        expires_at: Option<u64>,
    },
    /// Fields were merged into an existing record. Applied where there is none, it creates it.
    SetFields {
        /// The collection's name.
        collection: String,
        /// The record key.
        key: String,
        /// The fields set; numbers in canonical form.
        fields: Vec<(String, Vec<u8>)>,
    },
    /// Fields were removed from an existing record, which stays.
    RemoveFields {
        /// The collection's name.
        collection: String,
        /// The record key.
        key: String,
        /// The field names asked for.
        names: Vec<String>,
    },
    /// A record was deleted.
    Delete {
        /// The collection's name.
        collection: String,
        /// The record key.
        key: String,
    },
    /// An existing record's expiry was set.
    Expire {
        /// The collection's name.
        collection: String,
        /// The record key.
        key: String,
        /// The absolute expiry time in milliseconds since the Unix epoch.
        expires_at: u64,
    },
    /// An existing record's expiry was removed.
    Persist {
        /// The collection's name.
        collection: String,
        /// The record key.
        key: String,
    },
}

/// A numbered change to a database: what [`Database::log_from`](crate::db::Database::log_from)
/// returns and [`Database::apply`](crate::db::Database::apply) takes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEntry {
    /// The log sequence number: 1 for the first entry of a database's log.
    pub lsn: u64,
    /// The change.
    pub op: LogOp,
}

fn corrupt(what: &str) -> Error {
    Error::CorruptLog(what.to_owned())
}

// ---- encoding ----

fn put_varint(out: &mut Vec<u8>, mut n: u64) {
    while n >= 0x80 {
        out.push((n & 0x7f) as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn put_len(out: &mut Vec<u8>, len: usize) {
    put_varint(out, len as u64);
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_len(out, bytes.len());
    out.extend_from_slice(bytes);
}

fn put_pairs(out: &mut Vec<u8>, pairs: &[(String, Vec<u8>)]) {
    put_len(out, pairs.len());
    for (name, value) in pairs {
        put_bytes(out, name.as_bytes());
        put_bytes(out, value);
    }
}

fn put_record<'a, V: AsRef<[u8]>>(
    out: &mut Vec<u8>,
    collection: &str,
    key: &str,
    fields: impl ExactSizeIterator<Item = (&'a str, V)>,
    expires_at: Option<u64>,
) {
    out.push(3);
    put_bytes(out, collection.as_bytes());
    put_bytes(out, key.as_bytes());
    put_len(out, fields.len());
    for (name, value) in fields {
        put_bytes(out, name.as_bytes());
        put_bytes(out, value.as_ref());
    }
    match expires_at {
        None => out.push(0),
        Some(at) => {
            out.push(1);
            put_varint(out, at);
        }
    }
}

impl LogOp {
    /// The collection and key a record operation touches; `None` for collection
    /// create and drop.
    ///
    /// ```
    /// use rations::log::LogOp;
    ///
    /// let op = LogOp::Delete { collection: "items".into(), key: "lamp".into() };
    /// assert_eq!(op.target(), Some(("items", "lamp")));
    /// assert_eq!(LogOp::DropCollection { name: "items".into() }.target(), None);
    /// ```
    pub fn target(&self) -> Option<(&str, &str)> {
        match self {
            Self::CreateCollection { .. } | Self::DropCollection { .. } => None,
            Self::Put {
                collection, key, ..
            }
            | Self::SetFields {
                collection, key, ..
            }
            | Self::RemoveFields {
                collection, key, ..
            }
            | Self::Delete { collection, key }
            | Self::Expire {
                collection, key, ..
            }
            | Self::Persist { collection, key } => Some((collection, key)),
        }
    }

    /// The operation's own bytes: a tag, then its arguments.
    pub(crate) fn encode_body(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::CreateCollection { name, fields } => {
                out.push(1);
                put_bytes(&mut out, name.as_bytes());
                put_len(&mut out, fields.len());
                for (field, field_type) in fields {
                    put_bytes(&mut out, field.as_bytes());
                    match field_type {
                        FieldType::Text => out.push(0),
                        FieldType::Numeric => out.push(1),
                        FieldType::Tag(tag) => match tag.analyzer_bytes() {
                            None => out.extend([2, tag.separator, tag.flags()]),
                            Some(analyzer) => {
                                out.extend([3, tag.separator, tag.flags()]);
                                put_bytes(&mut out, &analyzer);
                            }
                        },
                    }
                }
            }
            Self::DropCollection { name } => {
                out.push(2);
                put_bytes(&mut out, name.as_bytes());
            }
            Self::Put {
                collection,
                key,
                fields,
                expires_at,
            } => put_record(
                &mut out,
                collection,
                key,
                fields.iter().map(|(name, value)| (name.as_str(), value)),
                *expires_at,
            ),
            Self::SetFields {
                collection,
                key,
                fields,
            } => {
                out.push(4);
                put_bytes(&mut out, collection.as_bytes());
                put_bytes(&mut out, key.as_bytes());
                put_pairs(&mut out, fields);
            }
            Self::RemoveFields {
                collection,
                key,
                names,
            } => {
                out.push(5);
                put_bytes(&mut out, collection.as_bytes());
                put_bytes(&mut out, key.as_bytes());
                put_len(&mut out, names.len());
                for name in names {
                    put_bytes(&mut out, name.as_bytes());
                }
            }
            Self::Delete { collection, key } => {
                out.push(6);
                put_bytes(&mut out, collection.as_bytes());
                put_bytes(&mut out, key.as_bytes());
            }
            Self::Expire {
                collection,
                key,
                expires_at,
            } => {
                out.push(7);
                put_bytes(&mut out, collection.as_bytes());
                put_bytes(&mut out, key.as_bytes());
                put_varint(&mut out, *expires_at);
            }
            Self::Persist { collection, key } => {
                out.push(8);
                put_bytes(&mut out, collection.as_bytes());
                put_bytes(&mut out, key.as_bytes());
            }
        }
        out
    }
}

/// Wraps an encoded operation: version, LSN, length, body, then a CRC-32 of all of it.
fn frame(lsn: u64, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(body.len() + 20);
    out.push(FORMAT_VERSION);
    put_varint(&mut out, lsn);
    put_bytes(&mut out, body);
    let crc = crc32fast::hash(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

impl LogEntry {
    /// Encodes the entry: a format version byte, the LSN, the length-prefixed operation
    /// and a CRC-32 checksum of everything before it (little endian). Integers are
    /// LEB128 varints, so no field has a size limit.
    ///
    /// ```
    /// use rations::log::{LogEntry, LogOp};
    ///
    /// let entry = LogEntry { lsn: 7, op: LogOp::DropCollection { name: "items".into() } };
    /// assert_eq!(LogEntry::decode(&entry.encode())?, entry);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn encode(&self) -> Vec<u8> {
        frame(self.lsn, &self.op.encode_body())
    }

    /// Decodes exactly one entry from `bytes`.
    ///
    /// Fails with [`Error::CorruptLog`] if the bytes are truncated, have trailing bytes,
    /// fail the checksum, use an unknown version or operation, or hold text that is not
    /// UTF-8. It never panics, whatever the input.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let Some((payload, tail)) = bytes.split_last_chunk::<4>() else {
            return Err(corrupt("too short"));
        };
        if crc32fast::hash(payload).to_le_bytes() != *tail {
            return Err(corrupt("checksum mismatch"));
        }
        let mut r = Reader {
            bytes: payload,
            pos: 0,
        };
        let version = r.u8()?;
        if version != FORMAT_VERSION {
            return Err(corrupt(&format!("unknown version {version}")));
        }
        let lsn = r.varint()?;
        let body = r.bytes()?;
        if r.pos != payload.len() {
            return Err(corrupt("trailing bytes"));
        }
        let mut b = Reader {
            bytes: body,
            pos: 0,
        };
        let op = b.op()?;
        if b.pos != body.len() {
            return Err(corrupt("trailing bytes in operation"));
        }
        Ok(Self { lsn, op })
    }
}

/// A bounds-checked cursor over encoded bytes.
struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| corrupt("unexpected end of data"))?;
        let slice = self
            .bytes
            .get(self.pos..end)
            .ok_or_else(|| corrupt("unexpected end of data"))?;
        self.pos = end;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8> {
        self.take(1)?
            .first()
            .copied()
            .ok_or_else(|| corrupt("unexpected end of data"))
    }

    fn varint(&mut self) -> Result<u64> {
        let mut n = 0u64;
        for shift in (0..64).step_by(7) {
            let byte = self.u8()?;
            let bits = u64::from(byte & 0x7f);
            if shift == 63 && bits > 1 {
                return Err(corrupt("number too large"));
            }
            n |= bits << shift;
            if byte & 0x80 == 0 {
                return Ok(n);
            }
        }
        Err(corrupt("number too large"))
    }

    fn len(&mut self) -> Result<usize> {
        usize::try_from(self.varint()?).map_err(|_| corrupt("length too large"))
    }

    fn bytes(&mut self) -> Result<&'a [u8]> {
        let len = self.len()?;
        self.take(len)
    }

    fn string(&mut self) -> Result<String> {
        String::from_utf8(self.bytes()?.to_vec()).map_err(|_| corrupt("invalid UTF-8 text"))
    }

    /// A count of items that each take at least `min` bytes: rejects counts that
    /// cannot fit in the remaining data, so a damaged count cannot allocate wildly.
    fn count(&mut self, min: usize) -> Result<usize> {
        let n = self.len()?;
        if n.saturating_mul(min) > self.bytes.len().saturating_sub(self.pos) {
            return Err(corrupt("count larger than the data"));
        }
        Ok(n)
    }

    fn pairs(&mut self) -> Result<Vec<(String, Vec<u8>)>> {
        let n = self.count(2)?;
        let mut pairs = Vec::with_capacity(n);
        for _ in 0..n {
            let name = self.string()?;
            pairs.push((name, self.bytes()?.to_vec()));
        }
        Ok(pairs)
    }

    fn op(&mut self) -> Result<LogOp> {
        Ok(match self.u8()? {
            1 => {
                let name = self.string()?;
                let n = self.count(2)?;
                let mut fields = Vec::with_capacity(n);
                for _ in 0..n {
                    let field = self.string()?;
                    let field_type = match self.u8()? {
                        0 => FieldType::Text,
                        1 => FieldType::Numeric,
                        2 => {
                            let separator = self.u8()?;
                            FieldType::Tag(
                                TagOptions::from_flags(separator, self.u8()?)
                                    .ok_or_else(|| corrupt("bad tag flags"))?,
                            )
                        }
                        3 => {
                            let (separator, flags) = (self.u8()?, self.u8()?);
                            FieldType::Tag(
                                TagOptions::from_analyzer_bytes(separator, flags, self.bytes()?)
                                    .ok_or_else(|| corrupt("bad analyzer"))?,
                            )
                        }
                        _ => return Err(corrupt("unknown field type")),
                    };
                    fields.push((field, field_type));
                }
                LogOp::CreateCollection { name, fields }
            }
            2 => LogOp::DropCollection {
                name: self.string()?,
            },
            3 => LogOp::Put {
                collection: self.string()?,
                key: self.string()?,
                fields: self.pairs()?,
                expires_at: match self.u8()? {
                    0 => None,
                    1 => Some(self.varint()?),
                    _ => return Err(corrupt("bad expiry flag")),
                },
            },
            4 => LogOp::SetFields {
                collection: self.string()?,
                key: self.string()?,
                fields: self.pairs()?,
            },
            5 => {
                let collection = self.string()?;
                let key = self.string()?;
                let n = self.count(1)?;
                let mut names = Vec::with_capacity(n);
                for _ in 0..n {
                    names.push(self.string()?);
                }
                LogOp::RemoveFields {
                    collection,
                    key,
                    names,
                }
            }
            6 => LogOp::Delete {
                collection: self.string()?,
                key: self.string()?,
            },
            7 => LogOp::Expire {
                collection: self.string()?,
                key: self.string()?,
                expires_at: self.varint()?,
            },
            8 => LogOp::Persist {
                collection: self.string()?,
                key: self.string()?,
            },
            _ => return Err(corrupt("unknown operation")),
        })
    }
}

// ---- the buffer ----

/// The in-memory log: the next LSN and the recent encoded entries.
#[derive(Debug)]
pub(crate) struct Log {
    state: Mutex<State>,
    limit: usize,
    /// [`State::memory`], for readers that must not wait for the lock.
    memory: AtomicUsize,
}

#[derive(Debug)]
struct State {
    next_lsn: u64,
    /// The memory the entries take from the allocator: [`entry_memory`] of each.
    allocated: usize,
    /// The newest entries, oldest first, ending at LSN `next_lsn - 1`.
    entries: VecDeque<Arc<[u8]>>,
}

impl Log {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            state: Mutex::new(State {
                next_lsn: 1,
                allocated: 0,
                entries: VecDeque::new(),
            }),
            limit,
            memory: AtomicUsize::new(0),
        }
    }

    /// The most bytes of memory it takes.
    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    /// About how many bytes of memory the buffer takes, without waiting for a writer.
    pub(crate) fn memory(&self) -> usize {
        self.memory.load(Ordering::Relaxed)
    }

    /// Keeps every append and read of the log waiting while the value lives (tests only).
    #[cfg(test)]
    pub(crate) fn hold(&self) -> impl Drop + '_ {
        self.state.lock()
    }

    /// Numbers and stores the encoded `body`. The caller holds the lock on `state`.
    fn push(&self, state: &mut State, body: &[u8]) -> u64 {
        let lsn = state.push(body, self.limit);
        self.memory.store(state.memory(), Ordering::Relaxed);
        lsn
    }

    /// Numbers and stores `op` unless `live` is false, deciding both under one lock
    /// so that a collection's entries all come before its drop entry.
    fn append(&self, live: &AtomicBool, op: &LogOp) -> Option<u64> {
        self.append_body(live, &op.encode_body())
    }

    fn append_body(&self, live: &AtomicBool, body: &[u8]) -> Option<u64> {
        let mut state = self.state.lock();
        live.load(Ordering::Acquire)
            .then(|| self.push(&mut state, body))
    }

    /// Stores the encoded `bodies` as the entries from `first` on, under one lock: as
    /// [`align`](Self::align) to the one before `first`, then each pushed.
    pub(crate) fn append_from<'a>(&self, first: u64, bodies: impl Iterator<Item = &'a [u8]>) {
        let mut state = self.state.lock();
        if state.next_lsn != first {
            self.clear(&mut state, first.saturating_sub(1));
        }
        for body in bodies {
            self.push(&mut state, body);
        }
    }

    /// The LSN of the newest entry, or 0 if there is none yet.
    pub(crate) fn latest(&self) -> u64 {
        self.state.lock().next_lsn - 1
    }

    /// Makes `latest` the newest LSN: if it already is, nothing changes; otherwise the
    /// buffered entries are dropped and the next entry gets `latest + 1`.
    pub(crate) fn align(&self, latest: u64) {
        let mut state = self.state.lock();
        if state.next_lsn - 1 != latest {
            self.clear(&mut state, latest);
        }
    }

    /// Drops every buffered entry and makes `latest` the newest LSN.
    pub(crate) fn reset(&self, latest: u64) {
        self.clear(&mut self.state.lock(), latest);
    }

    /// Gives the entries' memory back and makes `latest` the newest LSN.
    fn clear(&self, state: &mut State, latest: u64) {
        state.entries = VecDeque::new();
        state.allocated = 0;
        state.next_lsn = latest + 1;
        self.memory.store(0, Ordering::Relaxed);
    }

    /// The buffered entries with LSN `>= lsn` (LSN 0 means 1), or `None` if entries
    /// from `lsn` on are no longer all buffered.
    pub(crate) fn range(&self, lsn: u64, max_bytes: usize) -> Option<Vec<LogEntry>> {
        let lsn = lsn.max(1);
        // Only the (cheap) list of frames is copied under the lock: decoding and
        // checking a large buffer there would stall every writer.
        let frames: Vec<Arc<[u8]>> = {
            let state = self.state.lock();
            let first = state.next_lsn - state.entries.len() as u64;
            if lsn < first {
                return None;
            }
            let skip = usize::try_from(lsn - first).unwrap_or(usize::MAX);
            let mut frames = Vec::new();
            let mut remaining = max_bytes;
            for frame in state.entries.iter().skip(skip) {
                if frame.len() > remaining && !frames.is_empty() {
                    break;
                }
                remaining = remaining.saturating_sub(frame.len());
                frames.push(Arc::clone(frame));
            }
            frames
        };
        // The frames were encoded by this process, so decoding cannot fail; if it ever
        // did, reporting the entries as unavailable is the safe answer for a replica.
        frames
            .iter()
            .map(|bytes| LogEntry::decode(bytes).ok())
            .collect()
    }
}

impl State {
    fn push(&mut self, body: &[u8], limit: usize) -> u64 {
        let lsn = self.next_lsn;
        let bytes = frame(lsn, body);
        self.next_lsn += 1;
        self.allocated += entry_memory(bytes.len());
        let len = self.entries.len();
        if len == self.entries.capacity() {
            // Doubling, as the list does by itself, would take the room of many entries.
            self.entries.reserve_exact(list_slots(len + 1) - len);
        }
        self.entries.push_back(Arc::from(bytes));
        while self.memory() > limit {
            let Some(old) = self.entries.pop_front() else {
                break;
            };
            self.allocated -= entry_memory(old.len());
            // Longer entries are fewer: the list gives them the room it no longer needs.
            if self.entries.len() < self.entries.capacity() / 2 {
                self.entries.shrink_to(list_slots(self.entries.len()));
            }
        }
        lsn
    }

    /// The memory of the entries and of the list that holds them.
    fn memory(&self) -> usize {
        self.allocated + self.entries.capacity() * size_of::<Arc<[u8]>>()
    }
}

/// The memory an entry of `len` encoded bytes takes, with the two counters of its `Arc`.
fn entry_memory(len: usize) -> usize {
    allocation(len + 2 * size_of::<usize>())
}

/// How many entries a list for at least `len` of them has room for: it fills its allocation.
fn list_slots(len: usize) -> usize {
    let slot = size_of::<Arc<[u8]>>();
    allocation(len * slot) / slot
}

/// `size` rounded up to the sizes allocators hand out. These are the sizes of jemalloc, four to a
/// doubling and at least 16 bytes apart; with others it is an estimate.
pub(crate) fn allocation(size: usize) -> usize {
    let step = (size.next_power_of_two() / 8).max(16);
    size.next_multiple_of(step)
}

/// A collection's connection to the database's log.
#[derive(Debug)]
pub(crate) struct LogLink {
    log: Arc<Log>,
    name: String,
    /// False once the collection is dropped.
    live: AtomicBool,
}

impl LogLink {
    pub(crate) fn new(log: Arc<Log>, name: &str) -> Self {
        Self {
            log,
            name: name.to_owned(),
            live: AtomicBool::new(true),
        }
    }

    /// Whether what the collection logs is kept: not before this and not after
    /// [`drop_collection`](Self::drop_collection).
    pub(crate) fn set_live(&self, live: bool) {
        self.live.store(live, Ordering::Release);
    }

    pub(crate) fn is_live(&self) -> bool {
        self.live.load(Ordering::Acquire)
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// The LSN of the newest entry of the whole log (0 if none).
    pub(crate) fn latest(&self) -> u64 {
        self.log.latest()
    }

    /// Logs `op`, unless the collection has been dropped.
    pub(crate) fn record(&self, op: &LogOp) -> Option<u64> {
        self.log.append(&self.live, op)
    }

    /// Encodes a Put directly from its fields, which can borrow large byte values.
    pub(crate) fn record_put<'a, V: AsRef<[u8]>>(
        &self,
        key: &str,
        fields: impl ExactSizeIterator<Item = (&'a str, V)>,
        expires_at: Option<u64>,
    ) -> Option<u64> {
        let mut body = Vec::new();
        put_record(&mut body, &self.name, key, fields, expires_at);
        self.log.append_body(&self.live, &body)
    }

    /// Logs the creation of the collection. Called before any handle is shared.
    pub(crate) fn created(&self, fields: Vec<(String, FieldType)>) {
        self.record(&LogOp::CreateCollection {
            name: self.name.clone(),
            fields,
        });
    }

    /// Marks the collection dropped and logs the drop, atomically with respect to
    /// [`record`](Self::record).
    pub(crate) fn drop_collection(&self) {
        let body = LogOp::DropCollection {
            name: self.name.clone(),
        }
        .encode_body();
        let mut state = self.log.state.lock();
        if self.live.swap(false, Ordering::AcqRel) {
            self.log.push(&mut state, &body);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Vec<LogOp> {
        let pairs = vec![("n".to_owned(), b"1.5".to_vec()), ("t".to_owned(), vec![])];
        vec![
            LogOp::CreateCollection {
                name: "c".into(),
                fields: vec![
                    ("n".into(), FieldType::Numeric),
                    ("t".into(), FieldType::Text),
                ],
            },
            LogOp::DropCollection {
                name: String::new(),
            },
            LogOp::Put {
                collection: "c".into(),
                key: "k".into(),
                fields: pairs.clone(),
                expires_at: Some(u64::MAX),
            },
            LogOp::Put {
                collection: "c".into(),
                key: "k".into(),
                fields: vec![],
                expires_at: None,
            },
            LogOp::SetFields {
                collection: "c".into(),
                key: "k\u{1F600}".into(),
                fields: pairs,
            },
            LogOp::RemoveFields {
                collection: "c".into(),
                key: "k".into(),
                names: vec!["a".into(), "b".into()],
            },
            LogOp::Delete {
                collection: "c".into(),
                key: "k".into(),
            },
            LogOp::Expire {
                collection: "c".into(),
                key: "k".into(),
                expires_at: 123_456,
            },
            LogOp::Persist {
                collection: "c".into(),
                key: "k".into(),
            },
        ]
    }

    fn persist() -> LogOp {
        LogOp::Persist {
            collection: "c".into(),
            key: "k".into(),
        }
    }

    #[test]
    fn every_operation_round_trips() -> Result<()> {
        for (i, op) in sample().into_iter().enumerate() {
            let entry = LogEntry {
                lsn: i as u64 * 1_000_000_007,
                op,
            };
            assert_eq!(LogEntry::decode(&entry.encode())?, entry);
        }
        let max = LogEntry {
            lsn: u64::MAX,
            op: persist(),
        };
        assert_eq!(LogEntry::decode(&max.encode())?, max);
        Ok(())
    }

    #[test]
    fn damaged_bytes_fail_without_panicking() {
        for (i, op) in sample().into_iter().enumerate() {
            let bytes = LogEntry { lsn: i as u64, op }.encode();
            for len in 0..bytes.len() {
                assert!(matches!(
                    LogEntry::decode(&bytes[..len]),
                    Err(Error::CorruptLog(_))
                ));
            }
            for at in 0..bytes.len() {
                for bit in 0..8 {
                    let mut damaged = bytes.clone();
                    damaged[at] ^= 1 << bit;
                    assert!(matches!(
                        LogEntry::decode(&damaged),
                        Err(Error::CorruptLog(_))
                    ));
                }
            }
            let mut trailing = bytes.clone();
            trailing.push(0);
            assert!(LogEntry::decode(&trailing).is_err());
        }
    }

    /// Appends a correct checksum to `payload`.
    fn seal(mut payload: Vec<u8>) -> Vec<u8> {
        let crc = crc32fast::hash(&payload);
        payload.extend_from_slice(&crc.to_le_bytes());
        payload
    }

    #[test]
    fn a_valid_checksum_does_not_make_garbage_acceptable() {
        // The parser alone must reject these, and must not allocate for a huge count.
        let huge = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f];
        let mut huge_count = vec![3, 1, b'c', 1, b'k'];
        huge_count.extend_from_slice(&huge);
        let bodies: [&[u8]; 6] = [
            &[],
            &[99],
            &huge_count,
            &[1, 1, b'c', 0xff, 0xff, 0xff, 0xff, 0x0f],
            &[2, 2, 0xff, 0xfe],
            &[3, 1, b'c', 1, b'k', 0, 7],
        ];
        for body in bodies {
            let mut payload = vec![FORMAT_VERSION, 1];
            put_bytes(&mut payload, body);
            assert!(matches!(
                LogEntry::decode(&seal(payload)),
                Err(Error::CorruptLog(_))
            ));
        }
        for payload in [
            vec![2, 1, 0],
            vec![FORMAT_VERSION],
            [vec![FORMAT_VERSION], huge.to_vec(), vec![0]].concat(),
        ] {
            assert!(matches!(
                LogEntry::decode(&seal(payload)),
                Err(Error::CorruptLog(_))
            ));
        }
    }

    #[test]
    fn the_buffer_keeps_the_newest_entries_within_its_limit() {
        let live = AtomicBool::new(true);
        let size = entry_memory(frame(1, &persist().encode_body()).len());
        let fit = 5;
        // Room for the sixth in the list, but not for the entry itself.
        let limit = size * fit + 16 * (fit + 1);
        let log = Log::new(limit);
        for lsn in 1..=100 {
            assert_eq!(log.append(&live, &persist()), Some(lsn));
        }
        assert_eq!(log.append(&AtomicBool::new(false), &persist()), None);
        assert_eq!(log.latest(), 100);
        assert!(log.memory() <= limit);
        assert!(log.range(1, usize::MAX).is_none());
        assert!(log.range(95, usize::MAX).is_none());
        let kept = log.range(96, usize::MAX).unwrap_or_default();
        assert_eq!(kept.len(), fit);
        assert_eq!(kept.first().map(|e| e.lsn), Some(96));
        assert_eq!(kept.last().map(|e| e.lsn), Some(100));
        assert_eq!(log.range(100, usize::MAX).map(|e| e.len()), Some(1));
        assert_eq!(log.range(101, usize::MAX).map(|e| e.len()), Some(0));
        assert_eq!(log.range(500, usize::MAX).map(|e| e.len()), Some(0));
    }

    #[test]
    fn an_entry_takes_the_size_the_allocator_rounds_it_up_to() {
        for (len, memory) in [
            (1, 32),
            (16, 32),
            (17, 48),
            (112, 128),
            (113, 160),
            (240, 256),
            (241, 320),
            (1000, 1024),
            (100_000, 114_688),
        ] {
            assert_eq!(entry_memory(len), memory, "{len}");
        }
    }

    #[test]
    fn the_memory_follows_what_the_buffer_holds() {
        let live = AtomicBool::new(true);
        let size = frame(1001, &persist().encode_body()).len();
        let limit = 1000 * (entry_memory(size) + 20);
        let log = Log::new(limit);
        assert_eq!((log.memory(), log.limit()), (0, limit));
        // From here on every number takes the same two bytes.
        log.align(1000);
        let list = |log: &Log| log.state.lock().entries.capacity() * 16;
        for entries in 1..=1000 {
            log.append(&live, &persist());
            assert_eq!(log.memory(), entries * entry_memory(size) + list(&log));
        }
        // Full: the oldest entries make room, so it stays as large as it is.
        let full = log.memory();
        for _ in 0..5000 {
            log.append(&live, &persist());
        }
        assert!(log.memory().abs_diff(full) <= full / 10, "{full}");
        assert!(log.memory() <= limit);
        // An alignment that changes nothing keeps the entries, any other gives them back.
        let kept = log.memory();
        log.align(7000);
        assert_eq!(log.memory(), kept);
        log.align(7);
        assert_eq!(log.memory(), 0);
        log.append(&live, &persist());
        assert!(log.memory() > 0);
        log.reset(9);
        assert_eq!(log.memory(), 0);
    }

    /// The entry of the shortest key in the shortest collection.
    fn shortest() -> LogOp {
        LogOp::Delete {
            collection: "c".to_owned(),
            key: "k".to_owned(),
        }
    }

    #[test]
    fn a_full_log_of_the_shortest_entries_takes_its_limit() {
        let live = AtomicBool::new(true);
        for limit in [1 << 20, 1_500_000, 5_000_000] {
            let log = Log::new(limit);
            // An entry takes 32 bytes or more, so the log is full after these.
            for _ in 0..limit / 32 {
                log.append(&live, &shortest());
                assert!(log.memory() <= limit, "{} of {limit}", log.memory());
            }
            for _ in 0..limit / 32 {
                log.append(&live, &shortest());
                let memory = log.memory();
                assert!(memory <= limit, "{memory} of {limit}");
                assert!(memory >= limit / 100 * 95, "{memory} of {limit}");
            }
        }
    }

    #[test]
    fn longer_entries_get_the_room_of_the_list_of_short_ones() {
        let live = AtomicBool::new(true);
        let limit = 1 << 20;
        let log = Log::new(limit);
        for _ in 0..limit / 32 {
            log.append(&live, &shortest());
        }
        let long = LogOp::Delete {
            collection: "c".to_owned(),
            key: "k".repeat(10_000),
        };
        for _ in 0..200 {
            log.append(&live, &long);
            assert!(log.memory() <= limit);
        }
        let state = log.state.lock();
        assert!(state.allocated >= limit / 100 * 95, "{}", state.allocated);
        assert!(state.entries.iter().all(|entry| entry.len() > 10_000));
    }

    #[test]
    fn an_entry_larger_than_the_limit_is_not_kept() {
        let log = Log::new(1);
        log.append(&AtomicBool::new(true), &persist());
        assert_eq!(log.latest(), 1);
        assert!(log.range(1, usize::MAX).is_none());
        assert_eq!(log.range(2, usize::MAX).map(|e| e.len()), Some(0));
    }

    #[test]
    fn a_dropped_link_logs_nothing_more() {
        let log = Arc::new(Log::new(1 << 20));
        let link = LogLink::new(Arc::clone(&log), "c");
        link.record(&persist());
        link.drop_collection();
        link.drop_collection();
        link.record(&persist());
        let ops = log.range(1, usize::MAX).unwrap_or_default();
        assert_eq!(ops.len(), 2);
        assert!(matches!(
            ops.get(1).map(|e| &e.op),
            Some(LogOp::DropCollection { .. })
        ));
    }

    /// The options of a field are stored as they always were, unless it has an analyzer that
    /// they do not name: old logs and snapshots stay readable, and new ones without such a
    /// field are the same bytes.
    #[test]
    fn only_a_field_with_its_own_analyzer_has_a_new_form() {
        use crate::analyzer::{Analyzer, AnalyzerDef, Filter, Tokenizer};
        let bytes = |options: TagOptions| {
            LogOp::CreateCollection {
                name: "c".to_owned(),
                fields: vec![("t".to_owned(), FieldType::Tag(options))],
            }
            .encode_body()
        };
        let head = [1, 1, b'c', 1, 1, b't'];
        let stemmed = TagOptions {
            words: true,
            stem: true,
            ..TagOptions::default()
        };
        assert_eq!(bytes(stemmed), [&head[..], &[2, b',', 0b11_0000]].concat());
        let keyword = TagOptions::analyzed(Analyzer::Keyword.definition()).expect("valid");
        let written = bytes(keyword);
        assert_eq!(written[..9], [&head[..], &[3, b',', 0b01_0001]].concat());
        // Damaged options are refused: an analyzer on a field without words, or half a one.
        let entry = |body: &[u8]| {
            let mut body = Reader {
                bytes: body,
                pos: 0,
            };
            body.op()
        };
        assert!(entry(&written).is_ok());
        let mut no_words = written.clone();
        no_words[8] = 1;
        assert!(entry(&no_words).is_err());
        let mut damaged = written.clone();
        let last = damaged.len() - 1;
        damaged[last] = b'x';
        assert!(entry(&damaged).is_err());
        // Whatever the damage, reading it is an error or another entry, never a panic.
        let regex = TagOptions::analyzed(AnalyzerDef {
            tokenizer: Tokenizer::RegexCapture {
                pattern: "(a+)-".to_owned(),
                group: 1,
            },
            filters: vec![Filter::Lowercase, Filter::EnglishStem],
        });
        for whole in [written, bytes(regex.expect("valid"))] {
            for cut in 0..whole.len() {
                assert!(entry(&whole[..cut]).is_err(), "cut at {cut}");
            }
            for at in 0..whole.len() {
                for byte in [0, 1, b'(', b'9', 0x80, 0xff] {
                    let mut damaged = whole.clone();
                    damaged[at] = byte;
                    let _ = entry(&damaged);
                }
            }
        }
    }
}
