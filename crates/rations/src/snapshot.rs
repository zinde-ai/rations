//! Snapshots to disk for recovery after a restart.
//!
//! # File format (version 3, all integers little-endian)
//!
//! ```text
//! header      "RATSNAP\0" (8 bytes) | format version u32 | base LSN u64 | tag
//!             | collection count u32
//! collection  name | hash seed u64 | field count u32
//!             | (field name | field type)* | shard count u32 | shard*
//! field type  0 text | 1 numeric | 2 tag, separator u8, flags u8
//!             | 3 tag with an analyzer, separator u8, flags u8, analyzer bytes
//! shard       LSN u64 | record count u64 | record* | CRC-32 of the shard's bytes u32
//! record      key | expiry u64 (absolute ms since the Unix epoch, u64::MAX = none)
//!             | field count u32 | (field name | value)*
//! trailer     CRC-32 of every byte before it u32
//! ```
//!
//! A record without fields whose expiry is 0 (the Unix epoch) is no record: it is the key of one
//! that had expired when a replica loaded it. A snapshot written before the replica has caught up
//! keeps it, in the shard the key belongs to, so that a later entry which only changes the record
//! still does nothing after another restart. Loading never stores it; an older version reads a
//! record that expired long ago and drops it.
//!
//! A string or byte value is a `u32` length followed by its bytes. Indexes are not
//! stored: they are rebuilt by inserting the records on load.
//!
//! The LSNs are those of the write log, 0 when the log is off. The **base
//! LSN** is the log's newest LSN at the moment the set of collections was fixed: the
//! snapshot holds exactly the collections that existed then. Each shard's **LSN** is the
//! newest LSN at the moment the shard was read, so the shard holds every change up to it
//! and none after it. The **hash seed** and shard count tell which shard of the
//! snapshotted collection any key belonged to (see `collection::shard_of`).
//!
//! The **tag** is a byte string the writer's owner chose (see [`SnapshotTag`](crate::db::SnapshotTag)):
//! the server puts the history its data belongs to there, taken at the same moment
//! as the base LSN. Version 2 (still readable) has no tag.
//!
//! Version 1 (still readable) is the same without the base LSN, the hash seed and the
//! shard LSNs; it loads with all of them 0, so a restore applies every entry.
//!
//! Files are named `snapshot-<20-digit number>.rsnap`; the larger number is newer.
//! A snapshot is written to `….rsnap.tmp`, flushed and `fsync`ed, then renamed, and
//! only then are older files deleted, keeping the new snapshot and the newest older one
//! that is intact (so a damaged file never uses up the fallback). Leftover `.tmp` files
//! from a crash are removed at the start of each write.

use std::collections::{BTreeMap, VecDeque};
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, BufWriter, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::{Mutex, MutexGuard, RwLock};

use crate::collection::Collection;
use crate::db::{first_held, HeldCollections, SnapshotPart, LOAD_BATCH_BYTES};
use crate::log::{Log, LogEntry};
use crate::schema::{FieldType, Schema, TagOptions};
use crate::shard::{ExportedRecord, StoredValue};
use crate::{Error, Number, Result};

const MAGIC: &[u8; 8] = b"RATSNAP\0";
/// The version written. Versions 1 and 2 are still read.
const VERSION: u32 = 3;
const OLDEST_VERSION: u32 = 1;
const NO_EXPIRY: u64 = u64::MAX;
/// The expiry that marks the key of an expired record.
pub(crate) const EXPIRED_KEY: u64 = 0;
const PREFIX: &str = "snapshot-";
const SUFFIX: &str = ".rsnap";

/// A snapshot read completely into memory (tests only; loading streams it).
#[cfg(test)]
pub(crate) struct ParsedSnapshot {
    /// The LSN the set of collections reflects (0 for version 1 or a log that was off).
    pub(crate) base_lsn: u64,
    pub(crate) collections: Vec<ParsedCollection>,
}

/// One collection read from a snapshot.
#[cfg(test)]
pub(crate) struct ParsedCollection {
    pub(crate) records: Vec<ParsedRecord>,
}

/// One record read from a snapshot.
pub(crate) struct ParsedRecord {
    pub(crate) key: String,
    pub(crate) expires_at: Option<u64>,
    pub(crate) fields: Vec<(String, Vec<u8>)>,
}

/// What a parsed field takes beside the bytes of its name and value: its entry in the list of
/// fields, and about 16 bytes of allocator overhead for each of its two allocations.
const PARSED_FIELD_OVERHEAD: usize = size_of::<(String, Vec<u8>)>() + 2 * 16;

impl ParsedRecord {
    /// About the memory the record takes: the bytes of the key, the field names and the
    /// values, and the overhead of each field.
    pub(crate) fn memory(&self) -> usize {
        let fields = self
            .fields
            .iter()
            .map(|(n, v)| n.len() + v.len() + PARSED_FIELD_OVERHEAD);
        self.key.len() + fields.sum::<usize>()
    }
}

/// Records read from a file together. Their bytes lie one after the other in two buffers, so that no
/// record, name or value needs an allocation of its own.
#[derive(Default)]
pub(crate) struct Batch {
    /// The keys and the field names.
    text: String,
    values: Vec<u8>,
    /// Where the name and the value of each field are.
    fields: Vec<(Range<usize>, Range<usize>)>,
    records: Vec<BatchRecord>,
}

struct BatchRecord {
    key: Range<usize>,
    expires_at: Option<u64>,
    /// Its part of [`Batch::fields`].
    fields: Range<usize>,
}

impl Batch {
    pub(crate) fn len(&self) -> usize {
        self.records.len()
    }

    /// About the memory it takes, as [`ParsedRecord::memory`] counts it.
    pub(crate) fn memory(&self) -> usize {
        self.text.len() + self.values.len() + self.fields.len() * PARSED_FIELD_OVERHEAD
    }

    /// Makes room for the next records, and keeps at most `keep` bytes of each buffer.
    pub(crate) fn clear(&mut self, keep: usize) {
        self.text.clear();
        self.text.shrink_to(keep);
        self.values.clear();
        self.values.shrink_to(keep);
        self.fields.clear();
        self.records.clear();
    }

    /// The key and the expiry of the newest record, and whether it has fields.
    pub(crate) fn last(&self) -> Option<(&str, Option<u64>, bool)> {
        let record = self.records.last()?;
        let key = &self.text[record.key.clone()];
        Some((key, record.expires_at, !record.fields.is_empty()))
    }

    /// Leaves the newest record out.
    pub(crate) fn drop_last(&mut self) {
        if let Some(record) = self.records.pop() {
            if let Some((_, value)) = self.fields.get(record.fields.start) {
                self.values.truncate(value.start);
            }
            self.fields.truncate(record.fields.start);
            self.text.truncate(record.key.start);
        }
    }

    /// The name and value of every field, those of one record after those of the one before.
    pub(crate) fn fields(&self) -> Vec<(&str, &[u8])> {
        let fields = self.fields.iter();
        fields
            .map(|(name, value)| (&self.text[name.clone()], &self.values[value.clone()]))
            .collect()
    }

    /// The key and the expiry of each record, and which of [`fields`](Self::fields) are its own.
    pub(crate) fn records(&self) -> impl Iterator<Item = (&str, Option<u64>, Range<usize>)> {
        let key = |record: &BatchRecord| &self.text[record.key.clone()];
        let records = self.records.iter();
        records.map(move |record| (key(record), record.expires_at, record.fields.clone()))
    }
}

fn file_name(number: u64) -> String {
    format!("{PREFIX}{number:020}{SUFFIX}")
}

/// The snapshot files in `dir`, newest first. Other files are ignored. A missing
/// directory has none.
pub(crate) fn list(dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let entries = match fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e.into()),
    };
    let mut found = Vec::new();
    for entry in entries {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let name = entry.file_name();
        let number = name
            .to_str()
            .and_then(|n| n.strip_prefix(PREFIX))
            .and_then(|n| n.strip_suffix(SUFFIX))
            .filter(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|n| n.parse::<u64>().ok());
        if let Some(number) = number {
            found.push((number, entry.path()));
        }
    }
    found.sort_unstable_by_key(|f| std::cmp::Reverse(f.0));
    Ok(found)
}

/// A writer that checksums everything written through it.
struct Hashing<W> {
    inner: W,
    hasher: crc32fast::Hasher,
}

impl<W: Write> Write for Hashing<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

fn too_long() -> Error {
    Error::Io(io::Error::new(
        io::ErrorKind::InvalidInput,
        "value longer than 4 GiB cannot be stored in a snapshot",
    ))
}

fn put_len(out: &mut impl Write, len: usize) -> Result<()> {
    out.write_all(&u32::try_from(len).map_err(|_| too_long())?.to_le_bytes())?;
    Ok(())
}

fn put_bytes(out: &mut impl Write, bytes: &[u8]) -> Result<()> {
    put_len(out, bytes.len())?;
    out.write_all(bytes)?;
    Ok(())
}

fn put_u32(out: &mut impl Write, n: u32) -> Result<()> {
    out.write_all(&n.to_le_bytes())?;
    Ok(())
}

fn put_u64(out: &mut impl Write, n: u64) -> Result<()> {
    out.write_all(&n.to_le_bytes())?;
    Ok(())
}

/// Writes `n` in its canonical form (`Number`'s `Display`) as a length-prefixed value.
/// Integral numbers below 10^15 in magnitude, where `Display` prints exactly the integer's
/// digits, skip the float formatter; `text` is scratch space for the others.
fn put_number(out: &mut Vec<u8>, n: Number, text: &mut String) -> Result<()> {
    let x = n.get();
    if x.fract() == 0.0 && x.abs() < 1e15 {
        // Exact: |x| is a whole number below 2^53. `Number` never holds -0.0, but write
        // its sign like `Display` would anyway.
        let mut magnitude = x.abs() as u64;
        let mut digits = [0u8; 17];
        let mut at = digits.len();
        loop {
            at -= 1;
            digits[at] = b'0' + (magnitude % 10) as u8;
            magnitude /= 10;
            if magnitude == 0 {
                break;
            }
        }
        if x.is_sign_negative() {
            at -= 1;
            digits[at] = b'-';
        }
        return put_bytes(out, &digits[at..]);
    }
    text.clear();
    write!(text, "{n}").map_err(|_| Error::Io(io::Error::other("formatting a number")))?;
    put_bytes(out, text.as_bytes())
}

/// Appends one record in the snapshot record format.
fn put_record(out: &mut Vec<u8>, record: &ExportedRecord<'_>, text: &mut String) -> Result<()> {
    put_bytes(out, record.key.as_bytes())?;
    put_u64(out, record.expires_at.unwrap_or(NO_EXPIRY))?;
    // The field count goes first; it is patched once the fields are written.
    let count_at = out.len();
    put_u32(out, 0)?;
    let mut count = 0usize;
    for (name, value) in record.fields() {
        put_bytes(out, name.as_bytes())?;
        match value {
            StoredValue::Bytes(bytes) => put_bytes(out, bytes)?,
            StoredValue::Number(n) => put_number(out, n, text)?,
        }
        count += 1;
    }
    let count = u32::try_from(count).map_err(|_| too_long())?.to_le_bytes();
    out[count_at..count_at + 4].copy_from_slice(&count);
    Ok(())
}

/// Appends the key of a record that had expired when a replica loaded it, as a record without
/// fields whose expiry is [`EXPIRED_KEY`].
fn put_expired_key(out: &mut Vec<u8>, key: &str) -> Result<()> {
    put_bytes(out, key.as_bytes())?;
    put_u64(out, EXPIRED_KEY)?;
    put_u32(out, 0)
}

/// Chooses by collection and key which records a snapshot holds.
pub(crate) type Keep<'a> = &'a dyn Fn(&str, &str) -> bool;

/// Encodes shard `index` into `shard` (cleared first; reused across shards and sized by
/// [`presize`] before the lock is taken): LSN, record count, records, CRC. Records are
/// encoded straight from the shard under its read lock (T061); only the LSN and count are
/// patched in and the checksum computed after the lock is released. `previous` is the
/// encoded size of the collection's previous shard, if any. Returns the shard's LSN.
fn write_shard(
    collection: &Collection,
    index: usize,
    shard: &mut Vec<u8>,
    previous: Option<usize>,
    keep: Option<&dyn Fn(&str) -> bool>,
) -> Result<u64> {
    let mut text = String::new();
    presize(collection, index, shard, &mut text, previous, keep);
    put_u64(shard, 0)?;
    put_u64(shard, 0)?;
    let mut count = 0u64;
    let mut failure = None;
    let (lsn, expired) = collection.export_shard_and_expired(index, |record| {
        if failure.is_some() || !keep.is_none_or(|keep| keep(record.key)) {
            return;
        }
        match put_record(shard, record, &mut text) {
            Ok(()) => count += 1,
            Err(e) => failure = Some(e),
        }
    });
    if let Some(e) = failure {
        return Err(e);
    }
    for key in expired {
        if keep.is_none_or(|keep| keep(&key)) {
            put_expired_key(shard, &key)?;
            count += 1;
        }
    }
    shard[..8].copy_from_slice(&lsn.to_le_bytes());
    shard[8..16].copy_from_slice(&count.to_le_bytes());
    let crc = crc32fast::hash(shard);
    put_u32(shard, crc)?;
    Ok(lsn)
}

/// Record slots sampled to estimate the encoded size of a collection's first shard.
const SAMPLE_RECORDS: usize = 64;
/// The most `presize` writes ahead of time: it bounds the memory a skewed estimate can
/// cost, and the buffer still grows past it when a shard is larger.
const MAX_PRESIZE: usize = 64 << 20;

/// Grows `buffer` (if needed) to the estimated encoded size of shard `index` and writes
/// all of it once, so its pages are faulted in here and not under the shard's lock.
/// `previous` is the encoded size of the collection's previous shard: keys are hashed
/// evenly, so it is a good estimate. A collection's first shard is estimated from an evenly
/// spread sample of its records instead. A poor estimate only costs the growth it was
/// meant to avoid, or a bounded amount of memory until the snapshot ends.
fn presize(
    collection: &Collection,
    index: usize,
    buffer: &mut Vec<u8>,
    text: &mut String,
    previous: Option<usize>,
    keep: Option<&dyn Fn(&str) -> bool>,
) {
    let estimate = match previous {
        Some(len) => len.saturating_add(len / 8),
        None => {
            buffer.clear();
            let mut sampled = 0usize;
            let stored = collection.sample_shard(index, SAMPLE_RECORDS, |record| {
                // A record that is left out counts, with no bytes.
                if !keep.is_none_or(|keep| keep(record.key))
                    || put_record(buffer, record, text).is_ok()
                {
                    sampled += 1;
                }
            });
            if sampled == 0 {
                return;
            }
            // 1/8 headroom over the average sampled record, plus the header and checksum.
            let average = buffer.len() / sampled;
            average
                .saturating_add(average / 8)
                .saturating_mul(stored)
                .saturating_add(20)
        }
    }
    .min(MAX_PRESIZE);
    if estimate > buffer.capacity() {
        buffer.clear();
        buffer.resize(estimate, 0);
    }
    buffer.clear();
}

/// Called before the bytes of each shard, with the output and the shard's LSN; the lock of the shard
/// is released, and everything before it has been written to the output.
pub(crate) type BeforeShard<'a, W> = &'a mut dyn FnMut(&mut W, u64) -> Result<()>;

fn write_all<W: Write>(
    out: &mut Hashing<W>,
    captured: &Captured,
    keep: Option<Keep<'_>>,
    before_shard: BeforeShard<'_, W>,
) -> Result<()> {
    out.write_all(MAGIC)?;
    put_u32(out, VERSION)?;
    put_u64(out, captured.base_lsn)?;
    put_bytes(out, &captured.tag)?;
    put_len(out, captured.handles.len())?;
    let mut shard = Vec::new();
    for (name, collection) in &captured.handles {
        put_bytes(out, name.as_bytes())?;
        put_u64(out, collection.hash_seed())?;
        let fields = collection.schema();
        put_len(out, fields.len())?;
        for (field, field_type) in &fields {
            put_bytes(out, field.as_bytes())?;
            match field_type {
                FieldType::Text => out.write_all(&[0])?,
                FieldType::Numeric => out.write_all(&[1])?,
                FieldType::Tag(tag) => match tag.analyzer_bytes() {
                    None => out.write_all(&[2, tag.separator, tag.flags()])?,
                    Some(analyzer) => {
                        out.write_all(&[3, tag.separator, tag.flags()])?;
                        put_bytes(out, &analyzer)?;
                    }
                },
            }
        }
        put_len(out, collection.shard_count())?;
        let mut previous = None;
        let of_collection = keep.map(|keep| move |key: &str| keep(name, key));
        let of_collection = of_collection
            .as_ref()
            .map(|keep| keep as &dyn Fn(&str) -> bool);
        for index in 0..collection.shard_count() {
            let lsn = write_shard(collection, index, &mut shard, previous, of_collection)?;
            before_shard(&mut out.inner, lsn)?;
            out.write_all(&shard)?;
            previous = Some(shard.len());
        }
    }
    Ok(())
}

/// The collections a snapshot will hold, fixed at one moment of the log.
pub(crate) struct Captured {
    base_lsn: u64,
    tag: Vec<u8>,
    handles: Vec<(String, Collection)>,
}

/// Fixes the set of collections and reads the log's newest LSN under the registry's read
/// lock. Collection creates and drops are logged under its write lock, so the set is
/// exactly the collections that exist at the returned base LSN. While an index is being altered that
/// is the LSN before it was dropped, with the collection it had then: only one index is altered at a
/// time, and no collection is created or dropped meanwhile.
pub(crate) fn capture(
    collections: &RwLock<BTreeMap<String, Collection>>,
    held: &Mutex<HeldCollections>,
    log: Option<&Log>,
    tag: Option<&crate::db::SnapshotTag>,
) -> Captured {
    let registry = collections.read();
    let held = held.lock();
    let base_lsn = first_held(&held, log.map_or(0, Log::latest));
    // At the same moment as the base LSN, so the tag describes the history that LSN is in.
    let tag = tag.map_or_else(Vec::new, crate::db::SnapshotTag::get);
    let kept = held.iter().map(|(name, held)| (name, &held.collection));
    let handles: BTreeMap<_, _> = registry.iter().chain(kept).collect();
    let handles = handles
        .into_iter()
        .map(|(name, c)| (name.clone(), c.clone()))
        .collect();
    Captured {
        base_lsn,
        tag,
        handles,
    }
}

/// Writes a snapshot to `out`, shard by shard, followed by the whole-file checksum. With `keep`
/// it holds only the records that function chooses, and every collection.
pub(crate) fn write_stream<W: Write>(
    out: W,
    captured: &Captured,
    keep: Option<Keep<'_>>,
    before_shard: BeforeShard<'_, W>,
) -> Result<()> {
    let mut out = Hashing {
        inner: out,
        hasher: crc32fast::Hasher::new(),
    };
    write_all(&mut out, captured, keep, before_shard)?;
    let crc = out.hasher.clone().finalize();
    out.inner.write_all(&crc.to_le_bytes())?;
    out.inner.flush()?;
    Ok(())
}

/// Reads the bytes of a whole snapshot from `input`.
pub(crate) fn read_stream(mut input: impl Read) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    input.read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Writes a new snapshot of `collections` into `dir` (created if missing): temp file,
/// `fsync`, rename, then deletes older snapshots except the newest intact one. The caller
/// must make sure only one write runs at a time.
pub(crate) fn write(
    dir: &Path,
    collections: &RwLock<BTreeMap<String, Collection>>,
    held: &Mutex<HeldCollections>,
    log: Option<&Log>,
    tag: Option<&crate::db::SnapshotTag>,
) -> Result<()> {
    fs::create_dir_all(dir)?;
    remove_leftover_temp_files(dir);
    let captured = capture(collections, held, log, tag);
    let latest = list(dir)?.first().map_or(0, |(n, _)| *n);
    let wall = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    let number = wall.max(latest.saturating_add(1));
    let final_path = dir.join(file_name(number));
    let tmp_path = dir.join(format!("{}.tmp", file_name(number)));

    let result = (|| -> Result<()> {
        let mut out = BufWriter::new(File::create(&tmp_path)?);
        write_stream(&mut out, &captured, None, &mut |_, _| Ok(()))?;
        let file = out.into_inner().map_err(io::IntoInnerError::into_error)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp_path, &final_path)?;
        Ok(())
    })();
    if let Err(e) = result {
        let _ = fs::remove_file(&tmp_path);
        return Err(e);
    }
    // Make the rename durable, then drop the snapshots we no longer keep. Failing to
    // do either leaves a valid snapshot behind, so it is not an error.
    if let Ok(d) = File::open(dir) {
        let _ = d.sync_all();
    }
    if let Ok(files) = list(dir) {
        let mut kept_fallback = false;
        for (n, path) in files {
            if n == number {
                continue;
            }
            if !kept_fallback && is_intact(&path) {
                kept_fallback = true;
                continue;
            }
            let _ = fs::remove_file(path);
        }
    }
    Ok(())
}

/// Deletes `.rsnap.tmp` files left by a crash in the middle of a write.
fn remove_leftover_temp_files(dir: &Path) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        if name
            .to_str()
            .is_some_and(|n| n.starts_with(PREFIX) && n.ends_with(".rsnap.tmp"))
        {
            let _ = fs::remove_file(entry.path());
        }
    }
}

/// Whether the file has the magic, a known version and a matching whole-file checksum.
/// Streams the file; nothing is parsed.
fn is_intact(path: &Path) -> bool {
    use std::io::Read;
    let Ok(mut file) = File::open(path) else {
        return false;
    };
    let mut head = [0u8; 12];
    if file.read_exact(&mut head).is_err()
        || &head[..8] != MAGIC
        || !(OLDEST_VERSION..=VERSION)
            .contains(&u32::from_le_bytes([head[8], head[9], head[10], head[11]]))
    {
        return false;
    }
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&head);
    // Hold back the last 4 bytes: they are the stored checksum.
    let mut tail: Vec<u8> = Vec::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let Ok(n) = file.read(&mut buf) else {
            return false;
        };
        if n == 0 {
            break;
        }
        tail.extend_from_slice(&buf[..n]);
        if tail.len() > 4 {
            let cut = tail.len() - 4;
            hasher.update(&tail[..cut]);
            tail.drain(..cut);
        }
    }
    tail.len() == 4 && hasher.finalize().to_le_bytes() == tail[..]
}

fn corrupt(what: &str) -> Error {
    Error::CorruptSnapshot(what.to_owned())
}

/// Bytes read from a snapshot's source at once.
const READ_BUFFER: usize = 64 * 1024;

/// A bounds-checked cursor over a snapshot's body (everything but the trailing checksum),
/// read through one small buffer. It checksums the body and the current shard as it goes.
struct Reader<R> {
    source: R,
    buffer: Vec<u8>,
    /// The next byte to hand out, in `buffer`.
    pos: usize,
    /// Bytes of the body that are not in `buffer` yet; `None` if only the end of `source`
    /// tells where the body ends.
    unread: Option<u64>,
    /// Bytes of the body that were read into `buffer` so far.
    fetched: u64,
    /// The checksum of the body up to the end of `buffer`.
    body: crc32fast::Hasher,
    /// The checksum of the current shard up to `shard_from` in `buffer`.
    shard: crc32fast::Hasher,
    shard_from: usize,
    /// While set, keeps a copy of every byte handed out.
    copy: Option<Pieces>,
    /// About the memory of the values read since the record or the collection's header began.
    held: usize,
    /// A record or header that takes more than this is held only after [`Source::before_large`].
    limit: usize,
    /// Whether that was called.
    checked: bool,
}

/// Bytes in pieces of [`READ_BUFFER`]: they are never moved to grow, and reading them gives back
/// their memory piece by piece.
#[derive(Default)]
struct Pieces {
    pieces: VecDeque<Vec<u8>>,
    /// How much of the first piece has been read.
    read: usize,
    len: u64,
}

impl Pieces {
    fn push(&mut self, mut bytes: &[u8]) {
        self.len += bytes.len() as u64;
        while !bytes.is_empty() {
            let last = match self.pieces.back_mut() {
                Some(last) if last.len() < READ_BUFFER => last,
                _ => {
                    self.pieces.push_back(Vec::with_capacity(READ_BUFFER));
                    continue;
                }
            };
            let (now, later) = bytes.split_at(bytes.len().min(READ_BUFFER - last.len()));
            last.extend_from_slice(now);
            bytes = later;
        }
    }
}

impl Read for Pieces {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        while let Some(first) = self.pieces.front() {
            let n = (&first[self.read..]).read(buf)?;
            if n > 0 || buf.is_empty() {
                self.read += n;
                return Ok(n);
            }
            self.pieces.pop_front();
            self.read = 0;
        }
        Ok(0)
    }
}

/// Where a snapshot is read from: bytes, and maybe log entries between them.
pub(crate) trait Source: Read {
    /// The next entries, if they come before the next byte. [`read`](Read::read) gives 0 bytes until
    /// they are taken.
    fn entries(&mut self) -> io::Result<Option<Vec<LogEntry>>> {
        Ok(None)
    }

    /// Called before more than usual is held of one record or header, which a damaged length can ask
    /// for. `body` covers what has been read. A file compares the checksum of the whole and goes back
    /// to where the reading stopped. A source that cannot go back checks nothing.
    fn before_large(&mut self, _body: crc32fast::Hasher) -> Result<()> {
        Ok(())
    }
}

/// A file, which holds no entries.
impl<S: Read + Seek> Source for &mut S {
    fn before_large(&mut self, mut body: crc32fast::Hasher) -> Result<()> {
        let at = self.stream_position()?;
        let end = self.seek(SeekFrom::End(0))?;
        self.seek(SeekFrom::Start(at))?;
        let mut left = end.saturating_sub(at).saturating_sub(4);
        let mut buffer = vec![0; READ_BUFFER];
        while left > 0 {
            let n = usize::try_from(left).map_or(READ_BUFFER, |left| left.min(READ_BUFFER));
            self.read_exact(&mut buffer[..n]).map_err(cut_short)?;
            body.update(&buffer[..n]);
            left -= n as u64;
        }
        let mut stored = [0; 4];
        self.read_exact(&mut stored).map_err(cut_short)?;
        self.seek(SeekFrom::Start(at))?;
        check_body(body, &stored)
    }
}

/// A shard whose checksum was right.
impl Source for Pieces {}

/// A stream of bytes without entries.
pub(crate) struct Plain<R>(pub(crate) R);

impl<R: Read> Read for Plain<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read(buf)
    }
}

impl<R: Read> Source for Plain<R> {}

/// A snapshot that arrives in parts, with log entries between its shards.
pub(crate) struct Parts<I> {
    parts: std::iter::Fuse<I>,
    bytes: io::Cursor<Vec<u8>>,
    /// The entries that come before the next byte.
    entries: Option<Vec<LogEntry>>,
}

impl<I: Iterator> Parts<I> {
    pub(crate) fn new(parts: I) -> Self {
        Self {
            parts: parts.fuse(),
            bytes: io::Cursor::default(),
            entries: None,
        }
    }
}

impl<I: Iterator<Item = io::Result<SnapshotPart>>> Parts<I> {
    /// Takes the next part, once the one before is used up; `false` at the end.
    fn advance(&mut self) -> io::Result<bool> {
        match self.parts.next().transpose()? {
            Some(SnapshotPart::Bytes(bytes)) => self.bytes = io::Cursor::new(bytes),
            Some(SnapshotPart::Entries(entries)) => self.entries = Some(entries),
            None => return Ok(false),
        }
        Ok(true)
    }
}

impl<I: Iterator<Item = io::Result<SnapshotPart>>> Read for Parts<I> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        loop {
            let n = self.bytes.read(buf)?;
            if n > 0 || buf.is_empty() || self.entries.is_some() || !self.advance()? {
                return Ok(n);
            }
        }
    }
}

impl<I: Iterator<Item = io::Result<SnapshotPart>>> Source for Parts<I> {
    fn entries(&mut self) -> io::Result<Option<Vec<LogEntry>>> {
        // Goes on to the next part if this one is used up.
        while self.entries.is_none() && self.bytes.position() == self.bytes.get_ref().len() as u64 {
            if !self.advance()? {
                break;
            }
        }
        Ok(self.entries.take())
    }
}

/// A source without its last 4 bytes, for a snapshot whose length is not known: those are the
/// checksum of the rest. Bytes with entries after them are not the last, so none are held then.
struct HoldBack<R> {
    source: R,
    /// The newest bytes of `source`, at most 4: all of them once it has ended.
    held: Vec<u8>,
    /// The entries that come after `held`.
    entries: Option<Vec<LogEntry>>,
}

impl<R: Source> Read for HoldBack<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // What the source gives next comes after the entries.
        let n = match self.entries {
            Some(_) => 0,
            None => self.source.read(buf)?,
        };
        self.held.extend_from_slice(&buf[..n]);
        if n == 0 && !buf.is_empty() && self.entries.is_none() {
            self.entries = self.source.entries()?;
        }
        let hold = if self.entries.is_some() { 0 } else { 4 };
        let out = self.held.len().saturating_sub(hold).min(buf.len());
        buf[..out].copy_from_slice(&self.held[..out]);
        self.held.drain(..out);
        if out == 0 && n > 0 {
            // Not the end yet, which is what 0 would say.
            return self.read(buf);
        }
        Ok(out)
    }
}

impl<R: Source> Source for HoldBack<R> {
    fn entries(&mut self) -> io::Result<Option<Vec<LogEntry>>> {
        if self.entries.is_none() {
            self.entries = self.source.entries()?;
        }
        // The bytes held come first.
        Ok(self.entries.take_if(|_| self.held.is_empty()))
    }
}

/// Reads until `buf` is full or `source` ends, and says how much it read.
fn read_up_to(source: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut at = 0;
    while at < buf.len() {
        match source.read(&mut buf[at..]) {
            Ok(0) => break,
            Ok(n) => at += n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(at)
}

impl<R: Read> Reader<R> {
    /// A reader of the next `len` bytes of `source`, or of all of it for `None`.
    fn new(source: R, len: impl Into<Option<u64>>) -> Self {
        Self {
            source,
            buffer: Vec::with_capacity(READ_BUFFER),
            pos: 0,
            unread: len.into(),
            fetched: 0,
            body: crc32fast::Hasher::new(),
            shard: crc32fast::Hasher::new(),
            shard_from: 0,
            copy: None,
            held: 0,
            limit: LOAD_BATCH_BYTES,
            checked: false,
        }
    }

    /// Bytes of the body not handed out yet; `u64::MAX` if that is not known.
    fn remaining(&self) -> u64 {
        self.unread.map_or(u64::MAX, |unread| {
            unread + (self.buffer.len() - self.pos) as u64
        })
    }

    /// Replaces the used-up buffer with the next bytes of the body.
    fn refill(&mut self) -> Result<()> {
        self.shard.update(&self.buffer[self.shard_from..]);
        (self.pos, self.shard_from) = (0, 0);
        let want = self.unread.map_or(READ_BUFFER, |unread| {
            usize::try_from(unread).map_or(READ_BUFFER, |n| n.min(READ_BUFFER))
        });
        self.buffer.resize(want, 0);
        let got = read_up_to(&mut self.source, &mut self.buffer)?;
        self.buffer.truncate(got);
        if got == 0 || (self.unread.is_some() && got < want) {
            return Err(corrupt("unexpected end of data"));
        }
        self.unread = self.unread.map(|unread| unread - want as u64);
        self.fetched += got as u64;
        self.body.update(&self.buffer);
        Ok(())
    }

    /// How many bytes of the body were handed out.
    fn position(&self) -> u64 {
        self.fetched - (self.buffer.len() - self.pos) as u64
    }

    /// Hands the next `n` bytes to `visit`, in one or more pieces.
    fn pieces(&mut self, n: usize, mut visit: impl FnMut(&[u8]) -> Result<()>) -> Result<()> {
        if n as u64 > self.remaining() {
            return Err(corrupt("unexpected end of data"));
        }
        let mut left = n;
        while left > 0 {
            if self.pos == self.buffer.len() {
                self.refill()?;
            }
            let end = self.buffer.len().min(self.pos.saturating_add(left));
            visit(&self.buffer[self.pos..end])?;
            if let Some(copy) = &mut self.copy {
                copy.push(&self.buffer[self.pos..end]);
            }
            left -= end - self.pos;
            self.pos = end;
        }
        Ok(())
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut out = [0; N];
        let mut at = 0;
        self.pieces(N, |piece| {
            out[at..at + piece.len()].copy_from_slice(piece);
            at += piece.len();
            Ok(())
        })?;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.array::<1>()?[0])
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    /// Steps over a byte value.
    fn skip_bytes(&mut self) -> Result<()> {
        let len = self.u32()? as usize;
        self.pieces(len, |_| Ok(()))
    }

    /// Steps over a string, checking that it is valid UTF-8.
    fn skip_string(&mut self) -> Result<()> {
        let len = self.u32()? as usize;
        // The bytes of a character that continues in the next piece, with that piece.
        let mut split = Vec::new();
        self.pieces(len, |piece| {
            let joined = !split.is_empty();
            if joined {
                split.extend_from_slice(piece);
            }
            let text = if joined { split.as_slice() } else { piece };
            let rest = match std::str::from_utf8(text) {
                Ok(_) => Vec::new(),
                Err(e) if e.error_len().is_none() => text[e.valid_up_to()..].to_vec(),
                Err(_) => return Err(corrupt("invalid UTF-8 text")),
            };
            split = rest;
            Ok(())
        })?;
        if split.is_empty() {
            Ok(())
        } else {
            Err(corrupt("invalid UTF-8 text"))
        }
    }

    /// Steps over one record, checking its structure and that its text is valid UTF-8,
    /// without keeping anything.
    fn skip_record(&mut self) -> Result<()> {
        self.skip_string()?;
        self.u64()?;
        for _ in 0..self.count32(8)? {
            self.skip_string()?;
            self.skip_bytes()?;
        }
        Ok(())
    }

    /// Reads a count of items that each take at least `min` bytes: rejects counts that
    /// cannot fit in the remaining data, so a damaged count is found at once.
    fn count32(&mut self, min: u64) -> Result<usize> {
        let n = self.u32()?;
        self.fits(u64::from(n), min)
    }

    /// `n` if that many items of at least `min` bytes fit in the remaining data.
    fn fits(&self, n: u64, min: u64) -> Result<usize> {
        if n.saturating_mul(min) > self.remaining() {
            return Err(corrupt("count larger than the data"));
        }
        usize::try_from(n).map_err(|_| corrupt("count too large"))
    }

    /// The shard checksum covers what is read from here on.
    fn start_shard(&mut self) {
        self.shard = crc32fast::Hasher::new();
        self.shard_from = self.pos;
    }

    /// Reads the shard's stored checksum and compares it with the bytes since
    /// [`start_shard`](Self::start_shard).
    fn end_shard(&mut self) -> Result<()> {
        self.shard.update(&self.buffer[self.shard_from..self.pos]);
        self.shard_from = self.pos;
        let crc = std::mem::take(&mut self.shard).finalize();
        if self.u32()? != crc {
            return Err(corrupt("shard checksum mismatch"));
        }
        Ok(())
    }

    /// Reads what is left of the body, then the trailer, and compares the checksums.
    fn finish(mut self) -> Result<()> {
        while self.unread.is_some_and(|unread| unread > 0) {
            self.refill()?;
        }
        let mut stored = [0; 4];
        self.source.read_exact(&mut stored).map_err(cut_short)?;
        check_body(self.body, &stored)
    }
}

impl<R: Source> Reader<R> {
    /// The next entries, if they come before the next byte of the snapshot.
    fn entries(&mut self) -> Result<Option<Vec<LogEntry>>> {
        if self.pos < self.buffer.len() {
            return Ok(None);
        }
        Ok(self.source.entries()?)
    }

    /// Counts a value of `len` bytes that is about to be read. A damaged length or count can make one
    /// record of most of the file: before more than the limit is held, the source is told, once.
    fn hold(&mut self, len: usize) -> Result<()> {
        self.held = self.held.saturating_add(len + PARSED_FIELD_OVERHEAD / 2);
        if self.held > self.limit && !self.checked {
            self.source.before_large(self.body.clone())?;
            self.checked = true;
        }
        Ok(())
    }

    /// Reads the length of a value that is about to be held.
    fn len(&mut self) -> Result<usize> {
        let len = self.u32()?;
        let len = self.fits(u64::from(len), 1)?;
        self.hold(len)?;
        Ok(len)
    }

    fn bytes(&mut self) -> Result<Vec<u8>> {
        let len = self.len()?;
        // Not more than the buffer up front: a damaged length must not allocate wildly.
        let mut out = Vec::with_capacity(len.min(READ_BUFFER));
        self.pieces(len, |piece| {
            out.extend_from_slice(piece);
            Ok(())
        })?;
        Ok(out)
    }

    fn string(&mut self) -> Result<String> {
        String::from_utf8(self.bytes()?).map_err(|_| corrupt("invalid UTF-8 text"))
    }

    /// Reads a string to the end of `text` and returns where it is.
    fn string_into(&mut self, text: &mut String) -> Result<Range<usize>> {
        let len = self.len()?;
        let (start, end) = (text.len(), self.pos + len);
        let invalid = |_| corrupt("invalid UTF-8 text");
        if let Some(bytes) = self.buffer.get(self.pos..end) {
            text.push_str(std::str::from_utf8(bytes).map_err(invalid)?);
            self.pos = end;
        } else {
            let mut bytes = Vec::with_capacity(len);
            self.pieces(len, |piece| {
                bytes.extend_from_slice(piece);
                Ok(())
            })?;
            text.push_str(std::str::from_utf8(&bytes).map_err(invalid)?);
        }
        Ok(start..text.len())
    }

    /// Reads one record of a file that is intact to the end of `batch`.
    fn record_into(&mut self, batch: &mut Batch) -> Result<()> {
        self.held = 0;
        let key = self.string_into(&mut batch.text)?;
        let expiry = self.u64()?;
        let first = batch.fields.len();
        for _ in 0..self.count32(8)? {
            let name = self.string_into(&mut batch.text)?;
            let (start, len) = (batch.values.len(), self.len()?);
            batch.values.reserve(len);
            self.pieces(len, |piece| {
                batch.values.extend_from_slice(piece);
                Ok(())
            })?;
            batch.fields.push((name, start..batch.values.len()));
        }
        batch.records.push(BatchRecord {
            key,
            expires_at: (expiry != NO_EXPIRY).then_some(expiry),
            fields: first..batch.fields.len(),
        });
        Ok(())
    }

    fn record(&mut self) -> Result<ParsedRecord> {
        self.held = 0;
        let key = self.string()?;
        let expiry = self.u64()?;
        let count = self.count32(8)?;
        // Not more than usual up front: a damaged count must not allocate wildly.
        let mut fields = Vec::with_capacity(count.min(1024));
        for _ in 0..count {
            fields.push((self.string()?, self.bytes()?));
        }
        Ok(ParsedRecord {
            key,
            expires_at: (expiry != NO_EXPIRY).then_some(expiry),
            fields,
        })
    }
}

impl<R: Source> Reader<HoldBack<R>> {
    /// Checks that `source` has ended with the body, and compares the checksums.
    fn finish_stream(mut self) -> Result<()> {
        if self.pos < self.buffer.len() || read_up_to(&mut self.source, &mut [0])? > 0 {
            return Err(corrupt("unexpected trailing data"));
        }
        check_body(self.body, &self.source.held)
    }
}

/// Compares the checksum of the body with the stored one.
fn check_body(body: crc32fast::Hasher, stored: &[u8]) -> Result<()> {
    if body.finalize().to_le_bytes() != stored {
        return Err(corrupt("file checksum mismatch (truncated or damaged)"));
    }
    Ok(())
}

/// A source that ends early is a damaged snapshot; any other failure is the source's.
fn cut_short(e: io::Error) -> Error {
    match e.kind() {
        io::ErrorKind::UnexpectedEof => corrupt("unexpected end of data"),
        _ => e.into(),
    }
}

/// One step of reading a snapshot with [`parse_from`] or [`parse_stream`].
pub(crate) enum Event {
    /// The snapshot's tag (empty for versions 1 and 2), before any collection.
    Tag(Vec<u8>),
    /// A collection starts; its shards follow, in shard order.
    Collection(ParsedHeader),
    /// The next shard of the current collection starts.
    Shard {
        /// The LSN it reflects (0 for version 1).
        lsn: u64,
        /// Where in the snapshot it begins.
        at: u64,
    },
    /// The next record of the current shard.
    Record(ParsedRecord),
    /// Log entries that come before the next shard, which holds their changes.
    Entries {
        /// The snapshot's base LSN.
        base_lsn: u64,
        entries: Vec<LogEntry>,
    },
}

/// The header of one collection read from a snapshot (everything but its shards).
pub(crate) struct ParsedHeader {
    pub(crate) name: String,
    /// The seed of the collection's key-to-shard hash (0 for version 1).
    pub(crate) seed: u64,
    pub(crate) fields: Vec<(String, FieldType)>,
    /// How many shards follow.
    pub(crate) shards: usize,
}

impl ParsedHeader {
    pub(crate) fn schema(&self) -> Schema {
        let typed = |schema: Schema, (name, field_type): &(String, FieldType)| {
            schema.typed(name, field_type.clone())
        };
        self.fields.iter().fold(Schema::new(), typed)
    }
}

/// Reads and fully validates a snapshot's contents: format, version, the checksum of the
/// whole and of every shard. Reads versions 1 and 2. Holds every record in memory at once:
/// loading uses [`parse_from`], which holds one record.
#[cfg(test)]
pub(crate) fn parse(bytes: &[u8]) -> Result<ParsedSnapshot> {
    let mut collections: Vec<ParsedCollection> = Vec::new();
    let base_lsn = parse_with(bytes, true, &mut |event| {
        match event {
            Event::Collection(_) => collections.push(ParsedCollection {
                records: Vec::new(),
            }),
            Event::Record(record) => {
                if let Some(c) = collections.last_mut() {
                    c.records.push(record);
                }
            }
            Event::Tag(_) | Event::Shard { .. } | Event::Entries { .. } => {}
        }
        Ok(())
    })?;
    Ok(ParsedSnapshot {
        base_lsn,
        collections,
    })
}

/// [`parse_from`] over bytes in memory.
#[cfg(test)]
pub(crate) fn parse_with(
    bytes: &[u8],
    deliver: bool,
    on_event: &mut dyn FnMut(Event) -> Result<()>,
) -> Result<u64> {
    parse_from(&mut io::Cursor::new(bytes), deliver, on_event)
}

/// Walks the snapshot in `source` from its first byte to its last, validating all of it, and
/// reports the base LSN. It holds one small buffer and one record, never the whole snapshot.
///
/// The checksums are only known at the end. A loader that must not load anything damaged walks
/// twice: with `deliver` false, which hands over the tag, each collection's header and the LSN of each
/// shard, to know
/// that the snapshot is intact; then with `deliver` true, which hands over the records too. One that can throw away what it was given walks once, with `deliver` true. Before a record
/// of more than [`LOAD_BATCH_BYTES`] is read, the checksum of the whole is compared, once: so a
/// damaged length never makes a huge record out of what follows it.
///
/// A failing `on_event` stops the walk with its error, unless the snapshot is damaged: then
/// damaged data may be why it failed, and the error is [`Error::CorruptSnapshot`].
pub(crate) fn parse_from(
    source: &mut (impl Read + Seek),
    deliver: bool,
    on_event: &mut dyn FnMut(Event) -> Result<()>,
) -> Result<u64> {
    parse_versioned(source, deliver, on_event).map(|(_, base_lsn)| base_lsn)
}

/// [`parse_from`], which also returns the format version.
fn parse_versioned(
    source: &mut (impl Read + Seek),
    deliver: bool,
    on_event: &mut dyn FnMut(Event) -> Result<()>,
) -> Result<(u32, u64)> {
    let len = source.seek(SeekFrom::End(0))?;
    source.rewind()?;
    let trailer = 4;
    if len < MAGIC.len() as u64 + 4 + 4 + trailer {
        return Err(corrupt("file too short"));
    }
    let mut r = Reader::new(source, len - trailer);
    let version = version(&mut r)?;
    let records = if deliver {
        Records::Deliver
    } else {
        Records::Skip
    };
    let walked = walk(&mut r, version, records, on_event).and_then(|base_lsn| {
        if r.remaining() == 0 {
            Ok(base_lsn)
        } else {
            Err(corrupt("unexpected trailing data"))
        }
    });
    match walked {
        Ok(base_lsn) => r.finish().map(|()| (version, base_lsn)),
        // The source failed: the rest cannot be checked.
        Err(e @ Error::Io(_)) => Err(e),
        // Damage usually shows as something else first, a bad length or a record that does not
        // fit: say that the checksum is wrong if so.
        Err(e) => r.finish().and(Err(e)),
    }
}

/// An intact snapshot file, and where its shards are.
pub(crate) struct Stored {
    version: u32,
    pub(crate) base_lsn: u64,
    pub(crate) tag: Vec<u8>,
    pub(crate) collections: Vec<StoredCollection>,
}

pub(crate) struct StoredCollection {
    pub(crate) header: ParsedHeader,
    pub(crate) shards: Vec<StoredShard>,
}

pub(crate) struct StoredShard {
    pub(crate) lsn: u64,
    /// Where it begins.
    at: u64,
    /// Where the next one begins, or the body ends.
    end: u64,
}

impl Stored {
    /// Whether the headers tell the shard of each key: version 1 has no hash seed.
    pub(crate) fn has_seeds(&self) -> bool {
        self.version >= 2
    }
}

/// Validates all of the snapshot in `source` like [`parse_from`], and notes where each shard is for
/// [`ShardReader`].
pub(crate) fn scan(source: &mut (impl Read + Seek)) -> Result<Stored> {
    let mut tag = Vec::new();
    let mut collections: Vec<StoredCollection> = Vec::new();
    let (version, base_lsn) = parse_versioned(source, false, &mut |event| {
        match event {
            Event::Tag(bytes) => tag = bytes,
            Event::Collection(header) => collections.push(StoredCollection {
                header,
                shards: Vec::new(),
            }),
            Event::Shard { lsn, at } => {
                if let Some(collection) = collections.last_mut() {
                    let end = at; // set below
                    collection.shards.push(StoredShard { lsn, at, end });
                }
            }
            Event::Record(_) | Event::Entries { .. } => {}
        }
        Ok(())
    })?;
    let mut end = source.seek(SeekFrom::End(0))?.saturating_sub(4);
    for collection in collections.iter_mut().rev() {
        for shard in collection.shards.iter_mut().rev() {
            shard.end = end;
            end = shard.at;
        }
    }
    Ok(Stored {
        version,
        base_lsn,
        tag,
        collections,
    })
}

/// A file that several threads read, each from its own place.
struct Shared<'a, S> {
    source: &'a Mutex<S>,
    at: u64,
    /// Who holds a large record: one thread at a time.
    turn: &'a Mutex<()>,
    large: Option<MutexGuard<'a, ()>>,
}

impl<S: Read + Seek> Read for Shared<'_, S> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut source = self.source.lock();
        source.seek(SeekFrom::Start(self.at))?;
        let n = source.read(buf)?;
        self.at += n as u64;
        Ok(n)
    }
}

impl<S: Read + Seek> Source for Shared<'_, S> {
    /// Waits for its turn: the checksums are known to be right.
    fn before_large(&mut self, _body: crc32fast::Hasher) -> Result<()> {
        self.large = Some(self.turn.lock());
        Ok(())
    }
}

/// Reads the records of one shard that [`scan`] found. Other threads may read other shards of the same
/// source meanwhile.
pub(crate) struct ShardReader<'a, S> {
    reader: Reader<Shared<'a, S>>,
    left: u64,
}

impl<'a, S: Read + Seek> ShardReader<'a, S> {
    /// A record of more than `limit` bytes is read only while this reader has the `turn`, until
    /// [`give_up_turn`](Self::give_up_turn).
    pub(crate) fn new(
        source: &'a Mutex<S>,
        turn: &'a Mutex<()>,
        stored: &Stored,
        shard: &StoredShard,
        limit: usize,
    ) -> Result<Self> {
        let shared = Shared {
            source,
            at: shard.at,
            turn,
            large: None,
        };
        let mut reader = Reader::new(shared, shard.end - shard.at);
        reader.limit = limit;
        reader.start_shard();
        if stored.version >= 2 {
            reader.u64()?;
        }
        let left = reader.u64()?;
        Ok(Self { reader, left })
    }

    /// Reads the next record to the end of `batch`; `false` if there is none. The checksum of the shard
    /// is compared with the last one, as the file may have changed since the scan.
    pub(crate) fn next(&mut self, batch: &mut Batch) -> Result<bool> {
        if self.left == 0 {
            return Ok(false);
        }
        self.reader.record_into(batch)?;
        self.left -= 1;
        if self.left == 0 {
            self.reader.end_shard()?;
        }
        Ok(true)
    }

    /// The large records that were read are held no more.
    pub(crate) fn give_up_turn(&mut self) {
        self.reader.source.large = None;
        self.reader.checked = false;
    }
}

/// Walks a snapshot that can be read only once, such as one that is still arriving, and reports
/// the base LSN. It holds one shard as it is stored, and hands over its records once its checksum
/// is right. The checksum of the whole, the only one over the headers, comes last: after an error
/// the caller must drop everything it was given.
///
/// A damaged length can make it hold what is left of `source`.
pub(crate) fn parse_stream(
    source: impl Source,
    on_event: &mut dyn FnMut(Event) -> Result<()>,
) -> Result<u64> {
    let source = HoldBack {
        source,
        held: Vec::new(),
        entries: None,
    };
    let mut r = Reader::new(source, None);
    let version = version(&mut r)?;
    let base_lsn = walk(&mut r, version, Records::DeliverChecked, on_event)?;
    r.finish_stream()?;
    Ok(base_lsn)
}

/// Reads what every snapshot starts with, up to its format version.
fn version(r: &mut Reader<impl Read>) -> Result<u32> {
    if &r.array()? != MAGIC {
        return Err(corrupt("bad magic"));
    }
    let version = r.u32()?;
    if !(OLDEST_VERSION..=VERSION).contains(&version) {
        return Err(Error::CorruptSnapshot(format!(
            "unsupported format version {version}"
        )));
    }
    Ok(version)
}

/// What [`walk`] does with the shards.
#[derive(Clone, Copy, PartialEq)]
enum Records {
    /// Checks them and hands over only the LSN of each shard.
    Skip,
    /// Hands over each record as it is read, before the checksum of its shard is known.
    Deliver,
    /// Hands over the records of a shard once its checksum is right.
    DeliverChecked,
}

/// Walks the body after the version, for [`parse_from`] and [`parse_stream`].
fn walk(
    r: &mut Reader<impl Source>,
    version: u32,
    records: Records,
    on_event: &mut dyn FnMut(Event) -> Result<()>,
) -> Result<u64> {
    let base_lsn = if version >= 2 { r.u64()? } else { 0 };
    let tag = if version >= 3 { r.bytes()? } else { Vec::new() };
    on_event(Event::Tag(tag))?;
    // The LSN of the newest entry between the shards.
    let mut newest = 0;
    for _ in 0..r.count32(12)? {
        r.held = 0;
        let name = r.string()?;
        let seed = if version >= 2 { r.u64()? } else { 0 };
        let mut fields = Vec::new();
        for _ in 0..r.count32(5)? {
            let field = r.string()?;
            let field_type = match r.u8()? {
                0 => FieldType::Text,
                1 => FieldType::Numeric,
                2 => {
                    let separator = r.u8()?;
                    FieldType::Tag(
                        TagOptions::from_flags(separator, r.u8()?)
                            .ok_or_else(|| corrupt("bad tag flags"))?,
                    )
                }
                3 => {
                    let (separator, flags) = (r.u8()?, r.u8()?);
                    FieldType::Tag(
                        TagOptions::from_analyzer_bytes(separator, flags, &r.bytes()?)
                            .ok_or_else(|| corrupt("bad analyzer"))?,
                    )
                }
                _ => return Err(corrupt("unknown field type")),
            };
            fields.push((field, field_type));
        }
        let shards = r.count32(if version >= 2 { 20 } else { 12 })?;
        on_event(Event::Collection(ParsedHeader {
            name,
            seed,
            fields,
            shards,
        }))?;
        for _ in 0..shards {
            while let Some(entries) = r.entries()? {
                for entry in &entries {
                    if entry.lsn < newest {
                        return Err(corrupt("an entry out of LSN order"));
                    }
                    newest = entry.lsn;
                }
                on_event(Event::Entries { base_lsn, entries })?;
            }
            let at = r.position();
            r.start_shard();
            let lsn = if version >= 2 { r.u64()? } else { 0 };
            if lsn < newest {
                return Err(corrupt("an entry before a shard that does not hold it"));
            }
            let count = r.u64()?;
            let count = r.fits(count, 16)?;
            if records == Records::Deliver {
                on_event(Event::Shard { lsn, at })?;
                for _ in 0..count {
                    on_event(Event::Record(r.record()?))?;
                }
                r.end_shard()?;
                continue;
            }
            if records == Records::DeliverChecked {
                r.copy = Some(Pieces::default());
            }
            if records == Records::Skip {
                on_event(Event::Shard { lsn, at })?;
            }
            for _ in 0..count {
                r.skip_record()?;
            }
            let copy = r.copy.take();
            r.end_shard()?;
            if let Some(copy) = copy {
                on_event(Event::Shard { lsn, at })?;
                let len = copy.len;
                let mut shard = Reader::new(copy, len);
                for _ in 0..count {
                    on_event(Event::Record(shard.record()?))?;
                }
            }
        }
    }
    Ok(base_lsn)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_names_sort_by_number() {
        assert!(file_name(9) < file_name(10));
        assert_eq!(file_name(1), "snapshot-00000000000000000001.rsnap");
    }

    #[test]
    fn the_memory_of_a_parsed_record_counts_the_overhead_of_each_field() {
        let record = |fields: usize| ParsedRecord {
            key: "key".into(),
            expires_at: None,
            fields: vec![("n".into(), b"1".to_vec()); fields],
        };
        assert_eq!(record(0).memory(), 3);
        assert_eq!(record(100).memory(), 3 + 100 * (2 + PARSED_FIELD_OVERHEAD));
    }

    #[test]
    fn rejects_garbage_without_panicking() {
        assert!(matches!(parse(b""), Err(Error::CorruptSnapshot(_))));
        assert!(matches!(
            parse(b"not a snapshot at all, but long enough"),
            Err(Error::CorruptSnapshot(_))
        ));
        let mut empty = Vec::new();
        empty.extend_from_slice(MAGIC);
        empty.extend_from_slice(&VERSION.to_le_bytes());
        empty.extend_from_slice(&7u64.to_le_bytes());
        empty.extend_from_slice(&0u32.to_le_bytes()); // an empty tag
        empty.extend_from_slice(&0u32.to_le_bytes());
        let crc = crc32fast::hash(&empty);
        empty.extend_from_slice(&crc.to_le_bytes());
        assert!(parse(&empty).is_ok_and(|s| s.collections.is_empty() && s.base_lsn == 7));
        // Every truncation and every single-bit flip of a valid file is rejected.
        for cut in 0..empty.len() {
            assert!(parse(&empty[..cut]).is_err());
        }
        for i in 0..empty.len() {
            let mut bad = empty.clone();
            bad[i] ^= 1;
            assert!(parse(&bad).is_err(), "flip at {i}");
        }
    }

    /// A file with `version`'s header (tag only from version 3) and no collections.
    fn header_only(version: u32, tag: &[u8]) -> Vec<u8> {
        let mut file = Vec::new();
        file.extend_from_slice(MAGIC);
        file.extend_from_slice(&version.to_le_bytes());
        file.extend_from_slice(&5u64.to_le_bytes());
        if version >= 3 {
            file.extend_from_slice(&u32::try_from(tag.len()).unwrap().to_le_bytes());
            file.extend_from_slice(tag);
        }
        file.extend_from_slice(&0u32.to_le_bytes());
        let crc = crc32fast::hash(&file);
        file.extend_from_slice(&crc.to_le_bytes());
        file
    }

    #[test]
    fn the_tag_is_read_from_version_3_and_absent_before() {
        let mut seen = Vec::new();
        for (version, tag) in [(3, &b"history"[..]), (2, b"ignored")] {
            let mut got = None;
            let base = parse_with(&header_only(version, tag), false, &mut |event| {
                if let Event::Tag(bytes) = event {
                    got = Some(bytes);
                }
                Ok(())
            })
            .unwrap();
            assert_eq!(base, 5);
            seen.push(got);
        }
        assert_eq!(seen, [Some(b"history".to_vec()), Some(Vec::new())]);
    }

    /// Bytes that count how many of them are read.
    struct Counting {
        bytes: io::Cursor<Vec<u8>>,
        read: usize,
    }

    impl Read for Counting {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = self.bytes.read(buf)?;
            self.read += n;
            Ok(n)
        }
    }

    impl Seek for Counting {
        fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
            self.bytes.seek(to)
        }
    }

    #[test]
    fn loading_reads_the_file_once() -> Result<()> {
        use crate::db::{Config, Database};

        let db = Database::new(Config::default());
        let items = db.create_collection("items", crate::schema::Schema::new().text("t"))?;
        for i in 0..5000 {
            items.insert(&format!("k{i}"), &[("t", i.to_string().as_bytes())])?;
        }
        let mut bytes = Vec::new();
        db.snapshot_to(&mut bytes)?;
        let len = bytes.len();
        assert!(len > READ_BUFFER);
        let mut damaged = bytes.clone();
        damaged[len / 2] ^= 1;
        for (bytes, intact) in [(bytes, true), (damaged, false)] {
            let mut source = Counting {
                bytes: io::Cursor::new(bytes),
                read: 0,
            };
            let opened = Database::new(Config::default());
            match opened.load(&mut source) {
                Ok(_) => assert!(intact && opened.collection("items")?.len() == 5000),
                Err(e) => assert!(!intact && matches!(e, Error::CorruptSnapshot(_)), "{e}"),
            }
            assert_eq!(source.read, len);
        }
        Ok(())
    }

    #[test]
    fn a_file_with_large_records_is_checked_ahead_once() -> Result<()> {
        use crate::db::{Config, Database};

        let db = Database::new(Config::default());
        let items = db.create_collection("items", crate::schema::Schema::new())?;
        let blob = vec![7; LOAD_BATCH_BYTES + 1];
        for i in 0..3 {
            items.insert(&format!("k{i}"), &[("blob", &blob)])?;
        }
        let mut bytes = Vec::new();
        db.snapshot_to(&mut bytes)?;
        let len = bytes.len();
        let mut source = Counting {
            bytes: io::Cursor::new(bytes),
            read: 0,
        };
        let opened = Database::new(Config::default());
        opened.load(&mut source)?;
        assert_eq!(opened.collection("items")?.len(), 3);
        assert!(source.read > len && source.read <= 2 * len);
        Ok(())
    }

    #[test]
    fn a_damaged_length_in_a_header_reads_no_huge_value() {
        // The tag's length says that it is all of the file.
        let mut file = header_only(3, &vec![b'x'; 2 * LOAD_BATCH_BYTES]);
        let len = u32::try_from(file.len() - 28).unwrap();
        file[20..24].copy_from_slice(&len.to_le_bytes());
        let mut source = &mut io::Cursor::new(&file);
        let mut r = Reader::new(&mut source, file.len() as u64 - 4);
        r.array::<20>().unwrap();
        assert!(matches!(r.bytes(), Err(Error::CorruptSnapshot(m)) if m.contains("checksum")));
        assert_eq!(r.pos, 24); // nothing of the value was read
    }

    #[test]
    fn unknown_version_is_reported() {
        let mut file = Vec::new();
        file.extend_from_slice(MAGIC);
        file.extend_from_slice(&99u32.to_le_bytes());
        file.extend_from_slice(&0u64.to_le_bytes());
        file.extend_from_slice(&0u32.to_le_bytes());
        let crc = crc32fast::hash(&file);
        file.extend_from_slice(&crc.to_le_bytes());
        assert!(matches!(
            parse(&file),
            Err(Error::CorruptSnapshot(m)) if m.contains("version 99")
        ));
    }
}

/// Reading from a source piece by piece.
#[cfg(test)]
mod reader_tests {
    use super::*;

    /// A length-prefixed value.
    fn prefixed(value: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        put_bytes(&mut out, value).expect("vec");
        out
    }

    fn reader(bytes: &[u8]) -> Reader<Plain<&[u8]>> {
        Reader::new(Plain(bytes), bytes.len() as u64)
    }

    #[test]
    fn values_and_characters_that_cross_the_buffer_are_read_whole() -> Result<()> {
        // Three-byte characters at every alignment, over several buffers.
        for pad in 0..3 {
            let text = "x".repeat(pad) + &"\u{20ac}".repeat(READ_BUFFER);
            let bytes = prefixed(text.as_bytes());
            assert_eq!(reader(&bytes).string()?, text);
            let mut r = reader(&bytes);
            r.skip_string()?;
            assert_eq!(r.remaining(), 0);

            let mut damaged = bytes.clone();
            damaged[4 + pad + 3 * (READ_BUFFER - 1)] = 0xff;
            assert!(reader(&damaged).string().is_err());
            assert!(reader(&damaged).skip_string().is_err());
            // Ends inside a character.
            let cut = prefixed(&text.as_bytes()[..text.len() - 1]);
            assert!(reader(&cut).string().is_err());
            assert!(reader(&cut).skip_string().is_err());
        }
        Ok(())
    }

    #[test]
    fn a_length_past_the_end_is_refused() {
        let mut bytes = prefixed(b"value");
        bytes[0] = 6;
        assert!(reader(&bytes).bytes().is_err());
        assert!(reader(&bytes).skip_bytes().is_err());
        assert!(reader(&bytes).skip_string().is_err());
    }

    /// Zeros, then an error of its own after the given number of bytes.
    struct Failing(usize);

    impl Read for Failing {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = buf.len().min(self.0);
            if n == 0 {
                return Err(io::Error::other("disk failure"));
            }
            buf[..n].fill(0);
            self.0 -= n;
            Ok(n)
        }
    }

    #[test]
    fn a_failing_source_is_an_io_error_and_a_short_one_is_corrupt() {
        let long = 3 * READ_BUFFER as u64;
        assert!(matches!(
            Reader::new(Failing(READ_BUFFER), long).finish(),
            Err(Error::Io(_))
        ));
        assert!(matches!(
            Reader::new(&[0u8; READ_BUFFER][..], long).finish(),
            Err(Error::CorruptSnapshot(_))
        ));
    }
}

/// The new encoder against the old allocating one (T061).
#[cfg(test)]
mod encoder_tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::time::{Duration, UNIX_EPOCH};

    use proptest::prelude::*;

    use super::*;
    use crate::expiry::ManualClock;
    use crate::schema::FieldNames;

    /// The shard encoder as it was before T061: owned fields per record, `Display` for
    /// every number, a second copy to assemble the shard.
    fn reference_shard(collection: &Collection, index: usize) -> Result<Vec<u8>> {
        let mut records = Vec::new();
        let mut count = 0u64;
        let lsn = collection.export_shard_owned(index, |key, fields, expires_at| {
            put_bytes(&mut records, key.as_bytes()).expect("vec");
            put_u64(&mut records, expires_at.unwrap_or(NO_EXPIRY)).expect("vec");
            put_len(&mut records, fields.len()).expect("vec");
            for (name, value) in &fields {
                put_bytes(&mut records, name.as_bytes()).expect("vec");
                put_bytes(&mut records, value).expect("vec");
            }
            count += 1;
        });
        let mut shard = Vec::new();
        put_u64(&mut shard, lsn)?;
        put_u64(&mut shard, count)?;
        shard.extend_from_slice(&records);
        let crc = crc32fast::hash(&shard);
        put_u32(&mut shard, crc)?;
        Ok(shard)
    }

    const NUMBERS: &[&str] = &[
        "0",
        "1",
        "-1",
        "42",
        "-42",
        "10.50",
        "0.1",
        "-3.25",
        "1e-3",
        "123456789012345",
        "999999999999999",
        "1000000000000000",
        "-1000000000000000",
        "1e300",
        "-1e-300",
        "9007199254740993",
        "4.5e15",
        "0.30000000000000004",
    ];

    #[test]
    fn shards_encode_byte_identical_to_the_old_encoder() -> Result<()> {
        let names = Arc::new(FieldNames::new());
        let schema = Schema::new().text("t").numeric("n").resolve(&names)?;
        let clock = Arc::new(ManualClock::new(
            UNIX_EPOCH + Duration::from_secs(1_000_000),
        ));
        let shards = NonZeroUsize::new(4).expect("nonzero");
        let collection = Collection::new(
            schema,
            names,
            shards,
            None,
            clock.clone(),
            Arc::new(crate::expiry::DueRule::new(u64::MAX)),
            None,
        );
        for i in 0..400usize {
            let key = format!("k{i}");
            let n = NUMBERS[i % NUMBERS.len()];
            let text = format!("text {}", i % 7);
            let plain = vec![u8::try_from(i % 256).expect("byte"); i % 5];
            let mut fields: Vec<(&str, &[u8])> = vec![("t", text.as_bytes())];
            if i % 3 != 0 {
                fields.push(("n", n.as_bytes()));
            }
            if i % 4 == 0 {
                fields.push(("plain", &plain));
                fields.push(("other", b""));
            }
            match i % 5 {
                0 => collection.insert_with_ttl(&key, &fields, Duration::from_secs(60))?,
                1 => collection.insert_with_ttl(&key, &fields, Duration::from_secs(1))?,
                _ => collection.insert(&key, &fields)?,
            }
        }
        for i in (0..400).step_by(11) {
            collection.delete(&format!("k{i}"));
        }
        collection.set_fields("k2", &[("n", b"7.75")])?;
        collection.remove_fields("k3", &["t"]);
        // The 1-second records are now due: both encoders must skip them.
        clock.advance(Duration::from_secs(2));

        // Also through a buffer left large and dirty by an earlier, bigger shard.
        let mut buffer = vec![0xAB; 1 << 16];
        let mut previous = None;
        for index in 0..collection.shard_count() {
            write_shard(&collection, index, &mut buffer, previous, None)?;
            assert_eq!(
                buffer,
                reference_shard(&collection, index)?,
                "shard {index}"
            );
            previous = Some(buffer.len());
        }
        Ok(())
    }

    /// Prints how long a snapshot holds each shard's read lock on 1 M records in 8 shards
    /// (the T060 aggregation shape), for the old and the new encoder. A measurement, not a
    /// check: run it in release mode with
    /// `cargo test -p rations --release --lib -- --ignored --nocapture lock_hold`.
    #[test]
    #[ignore = "timing measurement; run by hand in release mode"]
    fn lock_hold_per_shard_on_one_million_records() -> Result<()> {
        use std::time::Instant;
        let names = Arc::new(FieldNames::new());
        let schema = Schema::new()
            .text("category")
            .numeric("price")
            .numeric("rank")
            .resolve(&names)?;
        let shards = NonZeroUsize::new(8).expect("nonzero");
        let collection = Collection::new(
            schema,
            names,
            shards,
            None,
            Arc::new(crate::expiry::SystemClock),
            Arc::new(crate::expiry::DueRule::new(u64::MAX)),
            None,
        );
        for i in 0..1_000_000usize {
            let (category, price, rank) = (
                format!("c{}", i % 16),
                ((i * 37) % 1000).to_string(),
                i.to_string(),
            );
            collection.insert(
                &i.to_string(),
                &[
                    ("category", category.as_bytes()),
                    ("price", price.as_bytes()),
                    ("rank", rank.as_bytes()),
                ],
            )?;
        }
        for round in 0..3 {
            let mut old = Vec::new();
            let mut new = Vec::new();
            let mut buffer = Vec::new();
            let mut text = String::new();
            let mut previous = None;
            for index in 0..collection.shard_count() {
                // Old: the encoding ran inside the visitor, i.e. under the lock.
                let mut records = Vec::new();
                let start = Instant::now();
                collection.export_shard_owned(index, |key, fields, expires_at| {
                    put_bytes(&mut records, key.as_bytes()).expect("vec");
                    put_u64(&mut records, expires_at.unwrap_or(NO_EXPIRY)).expect("vec");
                    put_len(&mut records, fields.len()).expect("vec");
                    for (name, value) in &fields {
                        put_bytes(&mut records, name.as_bytes()).expect("vec");
                        put_bytes(&mut records, value).expect("vec");
                    }
                });
                old.push(start.elapsed().as_secs_f64() * 1e3);
                // New: exactly the part of `write_shard` under the lock (the buffer is
                // sized beforehand, as `write_shard` does).
                presize(&collection, index, &mut buffer, &mut text, previous, None);
                let start = Instant::now();
                collection.export_shard(index, |record| {
                    put_record(&mut buffer, record, &mut text).expect("vec");
                });
                new.push(start.elapsed().as_secs_f64() * 1e3);
                previous = Some(buffer.len());
            }
            let max = |v: &[f64]| v.iter().copied().fold(0.0, f64::max);
            println!(
                "round {round}: lock held per shard, old {old:.1?} ms (max {:.1}), new {new:.1?} ms (max {:.1})",
                max(&old),
                max(&new),
            );
        }
        Ok(())
    }

    fn one_shard_collection() -> Result<Collection> {
        let names = Arc::new(FieldNames::new());
        let schema = Schema::new().text("t").resolve(&names)?;
        Ok(Collection::new(
            schema,
            names,
            NonZeroUsize::MIN,
            None,
            Arc::new(crate::expiry::SystemClock),
            Arc::new(crate::expiry::DueRule::new(u64::MAX)),
            None,
        ))
    }

    /// Review of T061: a sample of big records never makes `presize` allocate more than
    /// `MAX_PRESIZE`, and the encoded shard is still complete.
    #[test]
    fn presize_is_capped() -> Result<()> {
        let collection = one_shard_collection()?;
        let blob = vec![7u8; 128 << 10];
        for i in 0..700 {
            collection.insert(&format!("k{i}"), &[("blob", &blob)])?;
        }
        let mut buffer = Vec::new();
        presize(&collection, 0, &mut buffer, &mut String::new(), None, None);
        assert!(buffer.is_empty());
        assert!(buffer.capacity() >= MAX_PRESIZE / 2, "presized");
        assert!(
            buffer.capacity() <= 2 * MAX_PRESIZE,
            "{}",
            buffer.capacity()
        );
        write_shard(&collection, 0, &mut buffer, None, None)?;
        assert_eq!(buffer, reference_shard(&collection, 0)?);
        Ok(())
    }

    /// Review of T061: a large collection after a small one is presized too, not left to
    /// grow the buffer under its lock.
    #[test]
    fn presize_grows_for_a_larger_later_collection() -> Result<()> {
        let small = one_shard_collection()?;
        small.insert("only", &[("t", b"x")])?;
        let large = one_shard_collection()?;
        for i in 0..20_000 {
            large.insert(&format!("key-{i}"), &[("t", b"some text value")])?;
        }
        let mut buffer = Vec::new();
        write_shard(&small, 0, &mut buffer, None, None)?;
        let small_capacity = buffer.capacity();
        presize(&large, 0, &mut buffer, &mut String::new(), None, None);
        let presized = buffer.capacity();
        write_shard(&large, 0, &mut buffer, None, None)?;
        assert!(presized > small_capacity);
        assert!(presized >= buffer.len(), "{presized} < {}", buffer.len());
        Ok(())
    }

    fn encoded_number(n: Number) -> Vec<u8> {
        let mut out = Vec::new();
        put_number(&mut out, n, &mut String::new()).expect("vec");
        out
    }

    fn display_number(n: Number) -> Vec<u8> {
        let mut out = Vec::new();
        put_bytes(&mut out, n.to_string().as_bytes()).expect("vec");
        out
    }

    #[test]
    fn numbers_encode_like_display_at_the_edges() -> Result<()> {
        for text in NUMBERS {
            let n = Number::parse(text.as_bytes())?;
            assert_eq!(encoded_number(n), display_number(n), "{text}");
        }
        for x in [
            1e15 - 1.0,
            1e15,
            -(1e15 - 1.0),
            2f64.powi(53),
            0.5,
            -0.5,
            f64::MAX,
        ] {
            let n = Number::new(x)?;
            assert_eq!(encoded_number(n), display_number(n), "{x}");
        }
        Ok(())
    }

    proptest! {
        #[test]
        fn numbers_encode_like_display(x in any::<f64>().prop_filter("finite", |x| x.is_finite())) {
            let n = Number::new(x).expect("finite");
            prop_assert_eq!(encoded_number(n), display_number(n));
        }

        #[test]
        fn integers_encode_like_display(i in -2_000_000_000_000_000i64..2_000_000_000_000_000) {
            let n = Number::new(i as f64).expect("finite");
            prop_assert_eq!(encoded_number(n), display_number(n));
        }
    }
}
