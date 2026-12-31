//! The database: holds named collections.

use std::collections::{btree_map::Entry, BTreeMap, HashMap, HashSet};
use std::io::{self, Read, Seek, Write};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime};

use parking_lot::{Condvar, Mutex, RwLock, RwLockReadGuard};

use crate::analyzer::Features;
use crate::collection::{shard_of, Collection, Freed};
use crate::expiry::{to_millis, Clock, DueRule, Switch, SystemClock};
use crate::leaving::DatabaseRule;
use crate::log::{Log, LogEntry, LogLink, LogOp};
use crate::registry;
use crate::schema::{FieldNames, FieldType, Schema, DEFAULT_MAX_FIELD_NAMES};
use crate::snapshot;
use crate::{Error, Result};

/// Settings for a new [`Database`].
#[derive(Clone, Debug)]
pub struct Config {
    /// Number of shards allocated per collection. Defaults to twice the available
    /// CPU parallelism, assuming one CPU if the OS cannot report it.
    pub shards_per_collection: NonZeroUsize,
    /// The most distinct field names the database will ever hold, across all of its
    /// collections, schemas and records. Defaults to
    /// [`DEFAULT_MAX_FIELD_NAMES`] (65 536).
    ///
    /// Field names are never reclaimed: a name stays counted after the collections and
    /// records using it are dropped. Once the limit is reached, a record write or
    /// [`Database::create_collection`] that needs a new name fails with
    /// [`Error::TooManyFields`] and changes nothing; names already in use keep working.
    /// Values larger than the `u32` id space (`u32::MAX + 1` names) are lowered to it.
    pub max_field_names: usize,
    /// The time source that decides which records have expired. Defaults to
    /// [`SystemClock`]; tests can install a [`ManualClock`](crate::expiry::ManualClock).
    pub clock: Arc<dyn Clock>,
    /// How often the expiry thread wakes to remove due records. Defaults to
    /// 100 ms; a zero tick is raised to 1 ms. Reads and queries are exact regardless.
    pub expiry_tick: Duration,
    /// The directory snapshots are written to and loaded from. `None` (the
    /// default) means no snapshots. Only [`Database::open`] uses it: [`Database::new`]
    /// is purely in-memory and never reads or writes this directory.
    pub snapshot_dir: Option<PathBuf>,
    /// How often a snapshot is written in the background. Defaults to 5 minutes;
    /// `None` turns the timer off (on-demand and final snapshots still happen). A zero
    /// interval is raised to 1 ms. Ignored without a [`snapshot_dir`](Self::snapshot_dir).
    pub snapshot_interval: Option<Duration>,
    /// Whether the database keeps a write log: every successful change gets
    /// a numbered [`LogEntry`], readable with [`Database::log_from`]. Off by default, and
    /// then writes do no log work at all.
    pub log_enabled: bool,
    /// How many bytes of memory the log may take, dropping the oldest entries first to stay
    /// below. What counts is the encoded entries with what the allocator adds to each, and the
    /// list that holds them: for the shortest entries that is over 3 times their encoded bytes.
    /// Defaults to 256 MiB. Only used with [`log_enabled`](Self::log_enabled).
    pub log_buffer_bytes: usize,
    /// Called every time a snapshot is written, at the moment its base LSN is read, for
    /// bytes to store in the snapshot. [`Database::recovered`] hands them back
    /// after [`Database::open`] loads that snapshot. `None` (the default) stores none.
    pub snapshot_tag: Option<SnapshotTag>,
    /// Called with the error every time a snapshot of the timer
    /// ([`snapshot_interval`](Self::snapshot_interval)) fails; the next tick tries again.
    /// `None` (the default) drops the error. [`Database::snapshot`] returns its error instead, and
    /// the final snapshot of [`Database::close`] fails silently. [`Database::last_snapshot`] has the
    /// error of the newest try, whoever made it.
    pub snapshot_failed: Option<SnapshotFailed>,
    /// Whether the database starts with [`Database::keep_due`] on, so that [`Database::open`]
    /// keeps the records of the snapshot that are due. For one that goes on with the log of
    /// another database. The default is `false`.
    pub keep_due: bool,
    /// The directory with the dictionaries that are read from files: the folder `lindera-ipadic` for
    /// the analyzer `japanese` and `lindera-ko-dic` for `korean`, as the zip files of the release of
    /// `lindera` unpack. `None` (the default) refuses both analyzers. A dictionary is read when it is
    /// first used, once in a process, and its big files are mapped: replace them only while no database
    /// uses them.
    ///
    /// ```
    /// use rations::db::Config;
    /// use rations::engine::{IndexDefinition, IndexField, Rations};
    ///
    /// let engine = Rations::new(Config {
    ///     dictionary_dir: Some("/no/dictionaries".into()),
    ///     ..Config::default()
    /// });
    /// let field = IndexField::text("title").analyzer("japanese");
    /// // Without the Cargo feature `japanese`, or without the folder in that directory.
    /// assert!(engine.create_index(&IndexDefinition::new("books").field(field)).is_err());
    /// ```
    pub dictionary_dir: Option<PathBuf>,
    /// What the analyzers can use: all that this build has. Only tests take something away.
    #[doc(hidden)]
    pub features: Features,
}

impl Config {
    /// What the analyzers of a database with this configuration can use.
    #[doc(hidden)]
    pub fn usable(&self) -> Features {
        self.features
            .with_dictionaries(self.dictionary_dir.as_deref())
    }
}

/// Bytes a [`Config`] has stored in every snapshot, chosen when the snapshot is written.
#[derive(Clone)]
pub struct SnapshotTag(Arc<dyn Fn() -> Vec<u8> + Send + Sync>);

impl SnapshotTag {
    /// A tag that `source` produces each time a snapshot is written. It runs while the
    /// database holds its collection registry for reading: it must not use the database.
    pub fn new(source: impl Fn() -> Vec<u8> + Send + Sync + 'static) -> Self {
        Self(Arc::new(source))
    }

    pub(crate) fn get(&self) -> Vec<u8> {
        (self.0)()
    }
}

impl std::fmt::Debug for SnapshotTag {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SnapshotTag(..)")
    }
}

/// What a [`Config`] has done with the error of a snapshot that the timer could not write.
///
/// ```
/// use rations::db::{Config, SnapshotFailed};
///
/// let config = Config {
///     snapshot_failed: Some(SnapshotFailed::new(|error| eprintln!("snapshot failed: {error}"))),
///     ..Config::default()
/// };
/// # let _ = config;
/// ```
#[derive(Clone)]
pub struct SnapshotFailed(Arc<dyn Fn(&Error) + Send + Sync>);

impl SnapshotFailed {
    /// Has `report` called with each error. It runs on the thread that writes the snapshots, which
    /// holds no lock then: the next snapshot waits for it. It must not close or drop the database,
    /// which waits for that thread, and a panic in it ends the timer.
    pub fn new(report: impl Fn(&Error) + Send + Sync + 'static) -> Self {
        Self(Arc::new(report))
    }
}

impl std::fmt::Debug for SnapshotFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SnapshotFailed(..)")
    }
}

impl Default for Config {
    fn default() -> Self {
        let cpus = thread::available_parallelism().unwrap_or(NonZeroUsize::MIN);
        Self {
            shards_per_collection: cpus.saturating_add(cpus.get()),
            max_field_names: DEFAULT_MAX_FIELD_NAMES,
            clock: Arc::new(SystemClock),
            expiry_tick: Duration::from_millis(100),
            snapshot_dir: None,
            snapshot_interval: Some(Duration::from_secs(300)),
            log_enabled: false,
            log_buffer_bytes: 256 << 20,
            snapshot_tag: None,
            snapshot_failed: None,
            keep_due: false,
            dictionary_dir: None,
            features: Features::default(),
        }
    }
}

/// A thread-safe registry of named, sharded collections.
///
/// Collections share a field-name table within their database. Once obtained,
/// collection handles perform record operations without locking the registry.
///
/// ```
/// use rations::db::{Config, Database};
/// use rations::schema::Schema;
///
/// let db = Database::new(Config::default());
/// let items = db.create_collection("items", Schema::new().numeric("price"))?;
/// items.insert("lamp", &[("price", b"12.00")])?;
/// assert_eq!(db.collection("items")?.len(), 1);
/// assert_eq!(db.list_collections(), vec!["items"]);
/// db.drop_collection("items")?;
/// assert!(items.exists("lamp")); // an existing handle still works
/// # Ok::<(), rations::Error>(())
/// ```
#[derive(Debug)]
pub struct Database {
    config: Config,
    names: Arc<FieldNames>,
    collections: Arc<RwLock<BTreeMap<String, Collection>>>,
    expiry: Arc<ExpiryControl>,
    thread: Mutex<Option<JoinHandle<()>>>,
    /// Present only for a database made by [`Database::open`] with a snapshot directory.
    snapshots: Option<Snapshots>,
    /// Present only with [`Config::log_enabled`].
    log: Option<Arc<Log>>,
    /// What [`Database::open`] recovered, and the filter [`Database::apply_resuming`] uses
    /// until the log has passed the snapshot.
    recovered: Mutex<Option<(Recovered, Option<Resume>)>>,
    held: Arc<Mutex<HeldCollections>>,
    /// The LSNs of entries that [`apply_run`](Database::apply_run) read and found no run in.
    pub(crate) no_run: Mutex<(u64, u64)>,
    /// The rule of [`Database::set_leaving`], for the collections created later.
    leaving: RwLock<Option<DatabaseRule>>,
    /// Which due records are kept; shared with every collection.
    due: Arc<DueRule>,
    copying: Arc<Copying>,
    pub(crate) read_definitions: registry::ReadDefinitions,
    pub(crate) synonym_writes: Mutex<()>,
}

/// The collection of an index that is being altered, as it was before: see [`Database::hold`].
#[derive(Debug)]
pub(crate) struct Held {
    pub(crate) collection: Collection,
    /// The newest LSN of this database's log before the collection was dropped.
    base: u64,
    /// The LSN of the drop in the log it came from; `None` if this database alters the index itself.
    entry: Option<u64>,
}

/// By the name of the index. Locked only while the registry is, or alone.
pub(crate) type HeldCollections = BTreeMap<String, Held>;

/// The LSN of a snapshot that begins now, when `latest` is the newest one: from before the first
/// collection in `held` was dropped.
pub(crate) fn first_held(held: &HeldCollections, latest: u64) -> u64 {
    held.values().map(|h| h.base).fold(latest, u64::min)
}

/// Keeps a snapshot, written or loaded, and the copy of a shard apart: both take memory for a time.
#[derive(Debug, Default)]
struct Copying {
    /// Read-locked by snapshots, write-locked by a copy.
    turn: RwLock<()>,
    /// The snapshots that wait: a copy gives up for them.
    waiting: AtomicUsize,
    /// When the last copy gave up because it fell behind the writes.
    behind: Mutex<Option<Instant>>,
}

/// How long no shard is copied after a copy fell behind the writes: it made them wait for nothing.
const BEHIND_PAUSE: Duration = Duration::from_secs(60);

impl Copying {
    /// To be held while a snapshot is written or loaded.
    fn snapshot(&self) -> RwLockReadGuard<'_, ()> {
        self.waiting.fetch_add(1, Ordering::AcqRel);
        let turn = self.turn.read();
        self.waiting.fetch_sub(1, Ordering::AcqRel);
        turn
    }
}

/// The snapshot machinery of a database opened with a snapshot directory.
#[derive(Debug)]
struct Snapshots {
    dir: PathBuf,
    /// Only one snapshot is written at a time (timer, `snapshot()` and `close()`).
    writing: Arc<Mutex<()>>,
    /// Set under `writing`; a lock of its own, so that nobody waits for a snapshot to read it.
    last: Arc<Mutex<LastSnapshot>>,
    stop: Arc<ExpiryControl>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

/// Records handed to the collection at once when a snapshot is loaded: enough to keep every
/// shard busy, small enough to bound the memory of the parsed copy.
const LOAD_BATCH: usize = 16_384;
/// The same bound for large records and records of many fields: about the memory a batch takes
/// (`ParsedRecord::memory`). A larger record is read from a file only once the checksum of the whole
/// file is right.
pub(crate) const LOAD_BATCH_BYTES: usize = 8 << 20;

/// The result of loading a snapshot into a database.
#[derive(Debug)]
pub(crate) struct Loaded {
    /// Per collection name, what tells which snapshot shard a key belonged to.
    sources: HashMap<String, SnapshotShards>,
    /// Records of the snapshot that were already expired at load, whether they were skipped or
    /// kept ([`Database::keep_due`]).
    expired: HashSet<(String, String)>,
    /// The snapshot's tag (see [`Config::snapshot_tag`]).
    tag: Vec<u8>,
    /// Loaded by a slot copy, which keeps no collection of before an alter: see
    /// [`Database::restore_copy_with_entries`].
    copy: bool,
}

/// How an entry that drops a collection meets a loaded snapshot.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Drops {
    /// The snapshot has not arrived whole: its definitions may be still to come, so the collection
    /// is kept until they are there.
    Arriving,
    /// The snapshot is loaded: kept if the snapshot's definitions are later than the drop.
    Loaded,
    /// A slot copy loads: nothing is kept.
    Copied,
}

/// What [`Database::restore_by_shard`] or [`Database::restore_with_entries`] loaded: it tells
/// [`Database::apply_restored`] which later entries the snapshot already holds.
#[derive(Debug)]
pub struct RestoredSnapshot {
    base_lsn: u64,
    loaded: Loaded,
}

/// One part of a snapshot that arrives with log entries between its shards: see
/// [`Database::restore_with_entries`].
#[derive(Clone, Debug)]
pub enum SnapshotPart {
    /// The next bytes of the snapshot, any number of them.
    Bytes(Vec<u8>),
    /// Log entries that the next shard holds, if they are of it.
    Entries(Vec<LogEntry>),
}

/// What [`Database::open`] recovered from a snapshot: see [`Database::recovered`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Recovered {
    /// The snapshot's base LSN: entries after it may be missing from the data.
    pub base_lsn: u64,
    /// The bytes [`Config::snapshot_tag`] gave when the snapshot was written.
    pub tag: Vec<u8>,
}

/// When a snapshot was last written, and whether the newest try failed: see
/// [`Database::last_snapshot`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LastSnapshot {
    /// When the newest snapshot that is complete was written, by the clock of the system. For one
    /// that [`Database::open`] loaded this is the modification time of its file. `None`: there is
    /// none.
    pub written: Option<SystemTime>,
    /// The error of the newest try, if that failed. The next one that succeeds clears it.
    pub error: Option<String>,
}

impl LastSnapshot {
    /// Notes how a try has ended.
    fn note(&mut self, result: &Result<()>) {
        match result {
            Ok(()) => {
                self.written = Some(SystemTime::now());
                self.error = None;
            }
            Err(error) => self.error = Some(error.to_string()),
        }
    }
}

/// What a database that was opened from a snapshot keeps to apply the log after it: the
/// entries a snapshot already reflects are skipped (as [`Database::restore`] does).
#[derive(Debug)]
struct Resume {
    base_lsn: u64,
    /// The newest LSN any shard of the snapshot reflects: past it nothing is skipped.
    newest: u64,
    loaded: Loaded,
}

/// Whether the snapshot of `sources` holds the definition of the index `name` as it was at `lsn` or
/// later.
fn defined_later(sources: &HashMap<String, SnapshotShards>, name: &str, lsn: u64) -> bool {
    let definitions = sources.get(registry::INDEXES);
    definitions.is_some_and(|shards| shards.reflects(lsn, name))
}

/// The collections of the snapshot in `source` with a shard that reflects entries past its base LSN.
/// Reads all of it, without loading anything.
fn reflecting(source: &mut (impl Read + Seek)) -> Result<HashSet<String>> {
    let mut newest: Vec<(String, u64)> = Vec::new();
    let base_lsn = snapshot::parse_from(source, false, &mut |event| {
        match event {
            snapshot::Event::Collection(header) => newest.push((header.name, 0)),
            snapshot::Event::Shard(lsn) => {
                if let Some((_, newest)) = newest.last_mut() {
                    *newest = lsn.max(*newest);
                }
            }
            _ => {}
        }
        Ok(())
    })?;
    newest.retain(|&(_, lsn)| lsn > base_lsn);
    Ok(newest.into_iter().map(|(name, _)| name).collect())
}

/// What a snapshot says about the shards of one collection.
#[derive(Debug)]
struct SnapshotShards {
    /// The seed of the collection's key-to-shard hash.
    seed: u64,
    /// How many shards the collection has in the snapshot.
    count: usize,
    /// The LSN each shard reflects, of those that have arrived.
    lsns: Vec<u64>,
}

impl SnapshotShards {
    /// Whether the shard `key` belonged to reflects the entry `lsn`. One that has yet to arrive
    /// does: it was read after every entry that comes before it.
    fn reflects(&self, lsn: u64, key: &str) -> bool {
        self.lsns
            .get(shard_of(self.seed, self.count, key))
            .is_none_or(|&shard| lsn <= shard)
    }
}

/// The most due records the expiry thread removes under one write-lock acquisition.
const EXPIRY_BATCH: usize = 256;

/// Tells the expiry thread to stop.
#[derive(Debug, Default)]
struct ExpiryControl {
    stopped: Mutex<bool>,
    wake: Condvar,
}

/// The expiry thread: every `tick` it removes the due records of the collections
/// registered at that moment, in small batches. It reads only the shards' expiry
/// queues and never scans a dictionary or the index.
fn expiry_loop(
    collections: &RwLock<BTreeMap<String, Collection>>,
    control: &ExpiryControl,
    tick: Duration,
) {
    while wait_tick(control, tick) {
        let handles: Vec<Collection> = collections.read().values().cloned().collect();
        for collection in handles {
            collection.remove_due(EXPIRY_BATCH);
        }
    }
}

/// Sleeps for `tick` or until stopped. Returns `false` once stopped.
fn wait_tick(control: &ExpiryControl, tick: Duration) -> bool {
    let mut stopped = control.stopped.lock();
    if !*stopped {
        control.wake.wait_for(&mut stopped, tick);
    }
    !*stopped
}

impl Database {
    /// Creates an empty in-memory database with the supplied settings.
    ///
    /// Starts the expiry thread (see [`Config::expiry_tick`]). If the operating system
    /// refuses to start it, the database works without it: reads and queries stay
    /// exact, and every write still removes the due records of its shard.
    pub fn new(mut config: Config) -> Self {
        config.features = config.usable();
        let collections = Arc::new(RwLock::new(BTreeMap::new()));
        let expiry = Arc::new(ExpiryControl::default());
        let tick = config.expiry_tick.max(Duration::from_millis(1));
        let thread = thread::Builder::new().name("rations-expiry".into()).spawn({
            let collections = Arc::clone(&collections);
            let expiry = Arc::clone(&expiry);
            move || expiry_loop(&collections, &expiry, tick)
        });
        let log = config
            .log_enabled
            .then(|| Arc::new(Log::new(config.log_buffer_bytes)));
        let due_until = if config.keep_due { 0 } else { u64::MAX };
        Self {
            names: Arc::new(FieldNames::with_max(config.max_field_names)),
            log,
            config,
            collections,
            held: Arc::default(),
            no_run: Mutex::new((0, 0)),
            expiry,
            thread: Mutex::new(thread.ok()),
            snapshots: None,
            recovered: Mutex::new(None),
            leaving: RwLock::new(None),
            due: Arc::new(DueRule::new(due_until)),
            copying: Arc::default(),
            read_definitions: RwLock::default(),
            synonym_writes: Mutex::default(),
        }
    }

    /// Opens a database from the snapshots in [`Config::snapshot_dir`].
    ///
    /// - Without a snapshot directory this is the same as [`Database::new`].
    /// - A missing or empty directory gives an empty database (the directory is created
    ///   on the first snapshot).
    /// - Otherwise the newest snapshot is loaded; if it is damaged
    ///   ([`Error::CorruptSnapshot`]) the next older one is tried. Any other failure
    ///   (an I/O error, a record that does not fit this `Config`, or an index whose analyzer this
    ///   build lacks, [`Error::MissingAnalyzer`]) is returned. Records already expired at load time are dropped,
    ///   unless [`Config::keep_due`] is set.
    /// - If snapshot files exist but none can be loaded, it fails with the error of the
    ///   newest one, normally [`Error::CorruptSnapshot`], and never starts empty.
    ///
    /// The file is read in pieces, so opening needs little memory beside the database it builds. It
    /// is read once, and with the log on ([`Config::log_enabled`]) once more before that, to find
    /// the collections that reflect entries past the base LSN. A checksum is known at the end: what
    /// was loaded from a damaged file is thrown away before the next older one is tried.
    ///
    /// The returned database writes a snapshot every [`Config::snapshot_interval`], on
    /// [`snapshot`](Self::snapshot) and on [`close`](Self::close). Writes made after the
    /// last snapshot are lost if the process crashes. [`Config::snapshot_failed`] is told when a
    /// snapshot of the interval fails.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let dir = std::env::temp_dir().join(format!("rations-doc-{}", std::process::id()));
    /// # let _ = std::fs::remove_dir_all(&dir); // an earlier run may have left it
    /// let config = Config { snapshot_dir: Some(dir.clone()), ..Config::default() };
    /// let db = Database::open(config.clone())?;
    /// db.create_collection("items", Schema::new().numeric("price"))?
    ///     .insert("lamp", &[("price", b"12")])?;
    /// db.close(); // final snapshot
    /// # drop(db); // writes one more
    ///
    /// let db = Database::open(config)?;
    /// assert!(db.collection("items")?.exists("lamp"));
    /// # drop(db);
    /// # std::fs::remove_dir_all(dir)?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn open(config: Config) -> Result<Self> {
        let Some(dir) = config.snapshot_dir.clone() else {
            return Ok(Self::new(config));
        };
        let files = snapshot::list(&dir)?;
        let mut first_error = None;
        let mut db = None;
        let mut resume = None;
        let mut written = None;
        for (_, path) in &files {
            let candidate = Self::new(config.clone());
            let mut file = std::fs::File::open(path)?;
            match candidate.load_to_resume(&mut file) {
                Ok(loaded) => {
                    // A file system without this time is no reason to refuse the data.
                    written = file.metadata().and_then(|m| m.modified()).ok();
                    resume = Some(loaded);
                    db = Some(candidate);
                    break;
                }
                // Only a damaged file falls back to an older snapshot. An unreadable
                // file or a restore failure is reported: continuing with older data
                // would let later snapshots delete the newer one unnoticed.
                Err(e @ Error::CorruptSnapshot(_)) => {
                    first_error.get_or_insert(e);
                }
                Err(e) => return Err(e),
            }
        }
        let mut db = match (db, first_error) {
            (Some(db), _) => db,
            (None, Some(e)) => return Err(e),
            (None, None) => Self::new(config.clone()),
        };
        // Without a log nothing follows. With one, the caller says when nothing more does.
        registry::complete_schemas(&db, !config.log_enabled);
        if let Some((base_lsn, loaded)) = resume {
            if config.log_enabled {
                db.mark_reflected(base_lsn, &loaded.sources);
                db.mark_expired(&loaded.expired);
            }
            // Loading logged entries of its own: the log continues from the snapshot's
            // numbering instead, so a replica can ask its master for what follows.
            db.reset_log(base_lsn);
            let recovered = Recovered {
                base_lsn,
                tag: loaded.tag.clone(),
            };
            let newest = loaded
                .sources
                .values()
                .flat_map(|s| s.lsns.iter().copied())
                .max()
                .unwrap_or(0)
                .max(base_lsn);
            *db.recovered.lock() = Some((
                recovered,
                Some(Resume {
                    base_lsn,
                    newest,
                    loaded,
                }),
            ));
        }
        let last = LastSnapshot {
            written,
            error: None,
        };
        db.start_snapshots(dir, config.snapshot_interval, last);
        Ok(db)
    }

    /// What [`open`](Self::open) loaded: the snapshot's base LSN and its tag. `None` for a
    /// database that started empty or was made by [`new`](Self::new).
    ///
    /// ```
    /// use rations::db::{Config, Database, SnapshotTag};
    ///
    /// let dir = std::env::temp_dir().join(format!("rations-doc-tag-{}", std::process::id()));
    /// # let _ = std::fs::remove_dir_all(&dir); // an earlier run may have left it
    /// let config = Config {
    ///     snapshot_dir: Some(dir.clone()),
    ///     log_enabled: true,
    ///     snapshot_tag: Some(SnapshotTag::new(|| b"history 7".to_vec())),
    ///     ..Config::default()
    /// };
    /// let db = Database::open(config.clone())?;
    /// assert!(db.recovered().is_none());
    /// db.close();
    /// # drop(db); // writes one more
    /// let db = Database::open(config)?;
    /// assert_eq!(db.recovered().map(|r| r.tag), Some(b"history 7".to_vec()));
    /// # drop(db);
    /// # std::fs::remove_dir_all(dir)?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn recovered(&self) -> Option<Recovered> {
        self.recovered.lock().as_ref().map(|(r, _)| r.clone())
    }

    /// Applies one logged change like [`apply`](Self::apply), for a replica that resumes
    /// after [`open`](Self::open) loaded a snapshot: an entry the snapshot already reflects
    /// (as [`restore`](Self::restore) decides) is skipped instead of applied twice. Once an
    /// entry is newer than every shard of the snapshot this is the same as `apply`. A snapshot
    /// written before then reflects what is still skipped, so that resuming from it skips it too.
    pub fn apply_resuming(&self, entry: &LogEntry) -> Result<()> {
        let mut recovered = self.recovered.lock();
        let Some((_, resume)) = recovered.as_mut() else {
            return self.apply(entry);
        };
        let Some(state) = resume else {
            drop(recovered);
            return self.apply(entry);
        };
        if entry.lsn > state.newest {
            *resume = None;
            drop(recovered);
            self.clear_marks();
            return self.apply(entry);
        }
        let base = state.base_lsn;
        let Resume { loaded, .. } = state;
        let drops = if loaded.copy {
            Drops::Copied
        } else {
            Drops::Loaded
        };
        self.apply_after_load(entry, base, &mut loaded.sources, &mut loaded.expired, drops)?;
        // A skipped entry is in the data as much as an applied one, so the log has reached it too.
        if self.latest_lsn() < entry.lsn {
            self.align_log(entry.lsn);
        }
        Ok(())
    }

    /// Keeps in each collection that was loaded what its shards reflect past `base`, so that a
    /// snapshot written before the log gets there says so too. [`load_to_resume`](Self::load_to_resume)
    /// gave each of those the shards of the loaded snapshot.
    fn mark_reflected(&self, base: u64, sources: &HashMap<String, SnapshotShards>) {
        for (name, source) in sources {
            if source.lsns.iter().all(|&lsn| lsn <= base) {
                continue;
            }
            if let Ok(collection) = self.collection(name) {
                collection.set_reflected(&source.lsns);
            }
        }
    }

    /// Keeps with each collection that was loaded the keys of its records that had expired, so
    /// that a snapshot written before the log has caught up names them too.
    fn mark_expired(&self, expired: &HashSet<(String, String)>) {
        for (name, key) in expired {
            if let Ok(collection) = self.collection(name) {
                collection.add_expired(key);
            }
        }
    }

    /// Takes away what [`mark_reflected`](Self::mark_reflected) and
    /// [`mark_expired`](Self::mark_expired) kept.
    fn clear_marks(&self) {
        let clear = |collection: &Collection| {
            collection.set_reflected(&[]);
            collection.clear_expired();
        };
        self.collections.read().values().for_each(clear);
        for held in self.held.lock().values() {
            clear(&held.collection);
        }
    }

    /// Whether the snapshot that [`open`](Self::open) loaded reflects entries after the LSN
    /// `applied` that [`apply_resuming`](Self::apply_resuming) has not been given yet. The data is
    /// then not that of a log that ends at `applied`.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    ///
    /// assert!(!Database::new(Config::default()).snapshot_reflects_past(0));
    /// ```
    pub fn snapshot_reflects_past(&self, applied: u64) -> bool {
        let recovered = self.recovered.lock();
        let resume = recovered.as_ref().and_then(|(_, resume)| resume.as_ref());
        resume.is_some_and(|resume| resume.newest > applied)
    }

    /// Ends [`apply_resuming`](Self::apply_resuming)'s skipping of what the loaded snapshot
    /// reflects: call it when the database's contents are replaced or a write of its own
    /// begins, since the snapshot no longer describes them.
    ///
    /// A database that is to write itself, or to feed another one (entries of
    /// [`log_from`](Self::log_from) after a snapshot), calls this right after [`open`](Self::open).
    /// Until then a snapshot it writes says that it reflects what the loaded one did, which may be
    /// past where its own log ends.
    pub fn stop_resuming(&self) {
        if let Some((_, resume)) = self.recovered.lock().as_mut() {
            *resume = None;
        }
        self.clear_marks();
    }

    /// [`load`](Self::load) for a database that the log is applied to afterwards. With the log on,
    /// the collections that reflect entries past the base LSN get the seed and the number of shards
    /// of the snapshot, so that each of their shards holds what a loaded one did, and a snapshot
    /// written before the log gets there can say so ([`mark_reflected`](Self::mark_reflected)). Their
    /// records are then indexed one shard at a time; those of the others on all CPUs.
    fn load_to_resume(&self, source: &mut (impl Read + Seek)) -> Result<(u64, Loaded)> {
        let as_stored = if self.config.log_enabled {
            reflecting(source)?
        } else {
            HashSet::new()
        };
        self.load_events(false, &as_stored, |on_event| {
            snapshot::parse_from(source, true, on_event)
        })
    }

    /// Loads the snapshot in `source` into this (empty) database, reading it once. After an error
    /// the database holds a part of it, which may be damaged, and must be thrown away. The error is
    /// [`Error::CorruptSnapshot`] whenever the snapshot is damaged, whatever failed first.
    pub(crate) fn load(&self, source: &mut (impl Read + Seek)) -> Result<(u64, Loaded)> {
        self.load_events(false, &HashSet::new(), |on_event| {
            snapshot::parse_from(source, true, on_event)
        })
    }

    /// Applies `entry` on top of a loaded snapshot unless the snapshot reflects it.
    fn apply_after_load(
        &self,
        entry: &LogEntry,
        base: u64,
        sources: &mut HashMap<String, SnapshotShards>,
        expired: &mut HashSet<(String, String)>,
        drops: Drops,
    ) -> Result<()> {
        if entry.lsn <= base {
            return Ok(());
        }
        // Also if the snapshot reflects it: then it has the definition from after the alter.
        if let Some(index) = registry::settled(&entry.op) {
            self.held.lock().remove(index);
        }
        if let Some((collection, key)) = entry.op.target() {
            let reflected = sources
                .get(collection)
                .is_some_and(|source| source.reflects(entry.lsn, key));
            if reflected {
                return Ok(());
            }
        }
        // A record that was already expired when the snapshot was loaded is gone here, unless it
        // was kept and still is. Later changes that would only modify it must not bring back a
        // partial record; a `Put` or `Delete` replaces or ends it, and so does a new expiry.
        if let Some((collection, key)) = entry.op.target() {
            let gone = (collection.to_owned(), key.to_owned());
            let ends = match entry.op {
                LogOp::Put { .. } | LogOp::Delete { .. } => true,
                _ if !expired.contains(&gone) => false,
                _ if self.due.removal_time(u64::MAX) == u64::MAX => return Ok(()),
                LogOp::Expire { .. } | LogOp::Persist { .. } => true,
                _ => false,
            };
            if ends && expired.remove(&gone) {
                if let Ok(collection) = self.collection(collection) {
                    collection.forget_expired(key);
                }
            }
        }
        match &entry.op {
            // Also not one whose alter is announced.
            LogOp::DropCollection { name } if drops == Drops::Copied => {
                self.drop_collection(name)?;
            }
            // While the snapshot arrives, its definition may be still to come: see `forget_dropped`.
            LogOp::DropCollection { name }
                if drops == Drops::Arriving
                    || defined_later(sources, name, entry.lsn)
                        && registry::is_defined(self, name) =>
            {
                self.hold(name, Some(entry.lsn))?;
            }
            _ => self.apply(entry)?,
        }
        // A collection dropped by the log is gone for good: a collection created under the
        // same name later is a new one with no snapshot.
        if let LogOp::DropCollection { name } = &entry.op {
            sources.remove(name);
            expired.retain(|(collection, _)| collection != name);
        }
        Ok(())
    }

    /// Applies `entry`, which arrived between the shards of a snapshot, to what has been loaded of it.
    /// `dropped` takes the names of the collections that were dropped before they arrived, with the
    /// LSN of the drop, and `None` once the definition of the index of that name came after it.
    fn apply_between_shards(
        &self,
        entry: &LogEntry,
        base: u64,
        sources: &mut HashMap<String, SnapshotShards>,
        expired: &mut HashSet<(String, String)>,
        dropped: &mut HashMap<String, Option<u64>>,
        drops: Drops,
    ) -> Result<()> {
        if let Some(index) = registry::settled(&entry.op) {
            if let Some(drop) = dropped.get_mut(index) {
                *drop = None;
            }
            // Here already: the entry is skipped below if its definitions are still to come.
            if entry.lsn > base {
                self.release(index);
            }
        }
        let missing = |name: &str| !self.collections.read().contains_key(name);
        match (&entry.op, entry.op.target()) {
            _ if entry.lsn <= base => Ok(()),
            // The collection is still to come, with the change.
            (_, Some((collection, _))) if missing(collection) => Ok(()),
            (LogOp::DropCollection { name }, _) if missing(name) => {
                dropped.insert(name.clone(), Some(entry.lsn));
                Ok(())
            }
            _ => self.apply_after_load(entry, base, sources, expired, drops),
        }
    }

    /// Validates the whole snapshot in `source` first (nothing is loaded if it is damaged
    /// or a collection already exists), then reads it again, creates its collections in this
    /// (empty) database and inserts their records in batches, so neither the snapshot nor
    /// more than a batch of parsed records (`LOAD_BATCH`, `LOAD_BATCH_BYTES`) is held in
    /// memory however big the snapshot is. Returns the snapshot's base LSN and, per
    /// collection name, what is needed to tell which shard of the snapshotted collection a
    /// key belonged to.
    fn load_from(&self, source: &mut (impl Read + Seek)) -> Result<(u64, Loaded)> {
        let mut headers = Vec::new();
        snapshot::parse_from(source, false, &mut |event| {
            if let snapshot::Event::Collection(header) = event {
                headers.push(header);
            }
            Ok(())
        })?;
        // Only now: a damaged snapshot is no reason to name an analyzer.
        for header in &headers {
            self.check_analyzers(&header.name, header.fields.iter().map(|(_, t)| t))?;
        }
        // Refuse up front, so a clash leaves this database untouched.
        {
            let existing = self.collections.read();
            if let Some(clash) = headers.iter().find(|h| existing.contains_key(&h.name)) {
                return Err(Error::CollectionExists(clash.name.clone()));
            }
        }
        self.load(source)
    }

    /// Loads what `parse` hands over: creates the collections in this (empty) database and
    /// inserts their records in batches. Returns what [`load_from`](Self::load_from) does.
    fn load_events(
        &self,
        copy: bool,
        // The collections that get the snapshot's seed and number of shards.
        as_stored: &HashSet<String>,
        parse: impl FnOnce(&mut dyn FnMut(snapshot::Event) -> Result<()>) -> Result<u64>,
    ) -> Result<(u64, Loaded)> {
        let _copying = self.copying.snapshot();
        self.held.lock().clear();
        let now = to_millis(self.config.clock.now());
        let removal_time = self.due.removal_time(now);
        let mut sources: HashMap<String, SnapshotShards> = HashMap::new();
        let mut expired = HashSet::new();
        // Collections that an entry dropped before they arrived.
        let mut dropped = HashMap::new();
        // `None` while the shards of a dropped collection arrive.
        let mut current: Option<(String, Collection)> = None;
        let mut batch: Vec<snapshot::ParsedRecord> = Vec::new();
        let mut batch_bytes = 0;
        let flush = |current: &Option<(String, Collection)>,
                     batch: &mut Vec<snapshot::ParsedRecord>|
         -> Result<()> {
            match current {
                Some((_, collection)) if !batch.is_empty() => {
                    collection.restore_records(std::mem::take(batch).into_iter())
                }
                _ => Ok(()),
            }
        };
        let mut tag = Vec::new();
        let drops = if copy { Drops::Copied } else { Drops::Arriving };
        let base_lsn = parse(&mut |event| {
            match event {
                snapshot::Event::Tag(bytes) => tag = bytes,
                snapshot::Event::Collection(header) => {
                    flush(&current, &mut batch)?;
                    batch_bytes = 0;
                    // The definitions have arrived whole.
                    if matches!(&current, Some((name, _)) if name == registry::INDEXES) {
                        self.forget_undefined();
                    }
                    let drop = dropped.remove(&header.name);
                    // Also gone: one that no alter can need. Those of indexes are sent in name
                    // order, so after the definitions it is known whether this is one.
                    let no_index = header.name.as_str() > registry::INDEXES
                        && !registry::is_defined(self, &header.name);
                    if drop.is_some_and(|lsn: Option<u64>| lsn.is_none() || copy || no_index) {
                        current = None;
                        return Ok(());
                    }
                    let mut schema = Schema::new();
                    for (name, field_type) in &header.fields {
                        schema = schema.typed(name, field_type.clone());
                    }
                    if let Some(entry) = drop {
                        // Its index may be in the middle of an alter.
                        let collection = self.hold_new(&header.name, schema, entry)?;
                        current = Some((header.name, collection));
                        return Ok(());
                    }
                    let count = NonZeroUsize::new(header.shards)
                        .filter(|_| as_stored.contains(&header.name));
                    let collection = match count {
                        Some(count) => {
                            self.create_sharded(&header.name, schema, Some(header.seed), count)
                        }
                        None => self.create_collection(&header.name, schema),
                    }?
                    .as_logged();
                    sources.insert(
                        header.name.clone(),
                        SnapshotShards {
                            seed: header.seed,
                            count: header.shards,
                            lsns: Vec::new(),
                        },
                    );
                    current = Some((header.name, collection));
                }
                snapshot::Event::Shard(lsn) => {
                    if let Some(source) =
                        current.as_ref().and_then(|(name, _)| sources.get_mut(name))
                    {
                        source.lsns.push(lsn);
                    }
                }
                snapshot::Event::Record(record) => {
                    let Some((name, _)) = &current else {
                        return Ok(());
                    };
                    let due_by = |time| record.expires_at.is_some_and(|at| at <= time);
                    if due_by(now) {
                        // Only the key of a record that had expired: it is never stored.
                        let only_key = record.fields.is_empty()
                            && record.expires_at == Some(snapshot::EXPIRED_KEY);
                        let kept = !only_key && !due_by(removal_time);
                        // Not of one that was dropped: the later entries are not about its records.
                        if sources.contains_key(name) {
                            expired.insert((name.clone(), record.key.clone()));
                        }
                        if !kept {
                            return Ok(());
                        }
                    }
                    batch_bytes += record.memory();
                    batch.push(record);
                    if batch.len() >= LOAD_BATCH || batch_bytes >= LOAD_BATCH_BYTES {
                        flush(&current, &mut batch)?;
                        batch_bytes = 0;
                    }
                }
                snapshot::Event::Entries { base_lsn, entries } => {
                    flush(&current, &mut batch)?;
                    batch_bytes = 0;
                    for entry in &entries {
                        self.apply_between_shards(
                            entry,
                            base_lsn,
                            &mut sources,
                            &mut expired,
                            &mut dropped,
                            drops,
                        )?;
                        // A new one of the same name has nothing to do with the snapshot.
                        current.take_if(|(name, _)| {
                            !sources.contains_key(name) && !self.held.lock().contains_key(name)
                        });
                    }
                }
            }
            Ok(())
        })?;
        flush(&current, &mut batch)?;
        self.forget_dropped(&sources);
        registry::check_analyzers(self)?;
        Ok((
            base_lsn,
            Loaded {
                sources,
                expired,
                tag,
                copy,
            },
        ))
    }

    fn start_snapshots(&mut self, dir: PathBuf, interval: Option<Duration>, last: LastSnapshot) {
        let stop = Arc::new(ExpiryControl::default());
        let writing = Arc::new(Mutex::new(()));
        let last = Arc::new(Mutex::new(last));
        let thread = interval.and_then(|interval| {
            let interval = interval.max(Duration::from_millis(1));
            let collections = Arc::clone(&self.collections);
            let held = Arc::clone(&self.held);
            let stop = Arc::clone(&stop);
            let dir = dir.clone();
            let writing = Arc::clone(&writing);
            let last = Arc::clone(&last);
            let copying = Arc::clone(&self.copying);
            let log = self.log.clone();
            let tag = self.config.snapshot_tag.clone();
            let failed = self.config.snapshot_failed.clone();
            thread::Builder::new()
                .name("rations-snapshot".into())
                .spawn(move || {
                    while wait_tick(&stop, interval) {
                        let written = {
                            let _one_at_a_time = writing.lock();
                            let _copying = copying.snapshot();
                            let written = snapshot::write(
                                &dir,
                                &collections,
                                &held,
                                log.as_deref(),
                                tag.as_ref(),
                            );
                            last.lock().note(&written);
                            written
                        };
                        // The next tick tries again.
                        if let (Err(error), Some(SnapshotFailed(report))) = (written, &failed) {
                            report(&error);
                        }
                    }
                })
                .ok()
        });
        self.snapshots = Some(Snapshots {
            dir,
            writing,
            last,
            stop,
            thread: Mutex::new(thread),
        });
    }

    /// Writes a snapshot of every collection now: to a temporary file, then
    /// `fsync` and rename, keeping the previous snapshot. Shards are written one at a
    /// time under their read lock, so the snapshot is consistent per shard, not across
    /// shards; reads are never blocked and writes only wait for their own shard.
    ///
    /// Fails with an [`Error::Io`] of kind `InvalidInput` if the database has no
    /// snapshot directory (it was made by [`Database::new`], or `snapshot_dir` is
    /// `None`), and with [`Error::Io`] if the files cannot be written.
    pub fn snapshot(&self) -> Result<()> {
        let snapshots = self.snapshots.as_ref().ok_or_else(|| {
            Error::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "no snapshot directory: use Database::open with Config::snapshot_dir",
            ))
        })?;
        let _one_at_a_time = snapshots.writing.lock();
        let _copying = self.copying.snapshot();
        let written = snapshot::write(
            &snapshots.dir,
            &self.collections,
            &self.held,
            self.log.as_deref(),
            self.config.snapshot_tag.as_ref(),
        );
        snapshots.last.lock().note(&written);
        written
    }

    /// When the newest snapshot in the snapshot directory was written, and the error of the newest
    /// try if that failed, whether the interval, [`snapshot`](Self::snapshot) or
    /// [`close`](Self::close) made it. It waits for no snapshot that is being written. `None` for a
    /// database without a snapshot directory, as [`new`](Self::new) makes it.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    ///
    /// let dir = std::env::temp_dir().join(format!("rations-doc-last-{}", std::process::id()));
    /// # let _ = std::fs::remove_dir_all(&dir); // an earlier run may have left it
    /// let db = Database::open(Config { snapshot_dir: Some(dir.clone()), ..Config::default() })?;
    /// assert_eq!(db.last_snapshot().and_then(|last| last.written), None);
    /// db.snapshot()?;
    /// let last = db.last_snapshot().expect("it has a directory");
    /// assert!(last.written.is_some());
    /// assert_eq!(last.error, None);
    /// # drop(db);
    /// # std::fs::remove_dir_all(dir)?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn last_snapshot(&self) -> Option<LastSnapshot> {
        let snapshots = self.snapshots.as_ref()?;
        Some(snapshots.last.lock().clone())
    }

    /// Writes a snapshot of every collection to `out` instead of a file, for
    /// example to send it to a replica or to S3. Works on any database, with or without a
    /// snapshot directory; nothing is written to disk by the database itself.
    ///
    /// Like [`snapshot`](Self::snapshot) it reads one shard at a time under that shard's
    /// read lock, so writes continue meanwhile and reads are never blocked. With the log
    /// on ([`Config::log_enabled`]) the snapshot records the LSN each shard reflects, so
    /// that [`restore`](Self::restore) can apply exactly the later entries; take the
    /// entries to restore with from [`log_from`](Self::log_from) at the LSN after the one
    /// [`snapshot_lsn`](Self::snapshot_lsn) gave **before** this call (or earlier). With the
    /// log off every LSN is 0.
    ///
    /// The stream is buffered in memory one shard at a time, and `out` is buffered
    /// here, so it need not be. A failing `out` gives [`Error::Io`]; the stream is then
    /// incomplete and fails to load.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let config = Config { log_enabled: true, ..Config::default() };
    /// let primary = Database::new(config);
    /// let items = primary.create_collection("items", Schema::new().numeric("price"))?;
    /// items.insert("lamp", &[("price", b"12")])?;
    /// let from = primary.latest_lsn() + 1;
    /// let mut bytes = Vec::new();
    /// primary.snapshot_to(&mut bytes)?;
    /// items.insert("desk", &[("price", b"90")])?; // after the snapshot
    ///
    /// let replica = Database::new(Config::default());
    /// // `None` would mean the entries are no longer buffered: take a new snapshot.
    /// let entries = primary.log_from(from).expect("still buffered");
    /// replica.restore(bytes.as_slice(), &entries)?;
    /// assert_eq!(replica.collection("items")?.len(), 2);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn snapshot_to(&self, out: impl Write) -> Result<()> {
        self.stream_snapshot(out, None)
    }

    fn stream_snapshot(&self, out: impl Write, keep: Option<snapshot::Keep<'_>>) -> Result<()> {
        self.write_snapshot(std::io::BufWriter::new(out), keep, &mut |_, _| Ok(()))
    }

    fn write_snapshot<W: Write>(
        &self,
        out: W,
        keep: Option<snapshot::Keep<'_>>,
        before_shard: snapshot::BeforeShard<'_, W>,
    ) -> Result<()> {
        let _copying = self.copying.snapshot();
        let captured = snapshot::capture(
            &self.collections,
            &self.held,
            self.log.as_deref(),
            self.config.snapshot_tag.as_ref(),
        );
        snapshot::write_stream(out, &captured, keep, before_shard)
    }

    /// Writes a snapshot like [`snapshot_to`](Self::snapshot_to), and calls `before_shard` before the
    /// bytes of each shard, with `out` and the LSN that the shard reflects. No lock on the records is
    /// held then, so it may wait; the snapshot goes on when it returns, or ends with its error.
    ///
    /// It is for sending the log along with the snapshot: if `before_shard` passes on every entry
    /// up to that LSN that it has not passed on yet, the log only has to hold what is
    /// written while one shard is sent, not all that is written during the snapshot.
    /// [`restore_with_entries`](Self::restore_with_entries) loads both. The entries are no part of the
    /// snapshot: do not write them into its bytes.
    ///
    /// Everything before the shard has been written to `out`, but not flushed. `out` is not buffered
    /// here: it gets each shard at once, and what is between them in small pieces.
    ///
    /// ```
    /// use std::io;
    /// use rations::db::{Config, Database, SnapshotPart};
    /// use rations::schema::Schema;
    ///
    /// let primary = Database::new(Config { log_enabled: true, ..Config::default() });
    /// let items = primary.create_collection("items", Schema::new())?;
    /// items.insert("lamp", &[])?;
    ///
    /// let mut next = primary.latest_lsn() + 1;
    /// let (mut parts, mut writes) = (Vec::new(), 0);
    /// let mut bytes = Vec::new();
    /// primary.snapshot_between_shards(&mut bytes, |bytes, lsn| {
    ///     // `None` would mean the entries are no longer buffered.
    ///     let mut entries = primary.log_from(next).ok_or(io::ErrorKind::Other)?;
    ///     entries.retain(|entry| entry.lsn <= lsn);
    ///     next = lsn + 1;
    ///     parts.push(SnapshotPart::Bytes(std::mem::take(*bytes)));
    ///     parts.push(SnapshotPart::Entries(entries));
    ///     // Written while the snapshot is.
    ///     writes += 1;
    ///     items.insert(&format!("desk{writes}"), &[]).map_err(io::Error::other)
    /// })?;
    /// parts.push(SnapshotPart::Bytes(bytes));
    ///
    /// let replica = Database::new(Config::default());
    /// let mut restored = replica.restore_with_entries(parts.into_iter().map(Ok))?;
    /// for entry in primary.log_from(next).expect("still buffered") {
    ///     replica.apply_restored(&mut restored, &entry)?;
    /// }
    /// assert_eq!(replica.collection("items")?.len(), 1 + writes);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn snapshot_between_shards<W: Write>(
        &self,
        out: W,
        mut before_shard: impl FnMut(&mut W, u64) -> io::Result<()>,
    ) -> Result<()> {
        self.write_snapshot(out, None, &mut |out, lsn| Ok(before_shard(out, lsn)?))
    }

    /// Does what [`snapshot_between_shards`](Self::snapshot_between_shards) does, for a snapshot that
    /// holds only the records for which `keep` is true, as with
    /// [`snapshot_where`](Self::snapshot_where): pass on only the entries that are named there.
    /// `before_shard` is called for every shard, also for one without such a record.
    ///
    /// ```
    /// use std::io;
    /// use rations::db::{Config, Database, SnapshotPart};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config { log_enabled: true, ..Config::default() });
    /// let items = db.create_collection("items", Schema::new())?;
    /// items.insert("a:lamp", &[])?;
    /// items.insert("b:desk", &[])?;
    ///
    /// let keep = |_: &str, key: &str| key.starts_with("a:");
    /// let mut next = db.latest_lsn() + 1;
    /// let (mut parts, mut writes) = (Vec::new(), 0);
    /// let mut bytes = Vec::new();
    /// db.snapshot_where_between_shards(&mut bytes, keep, |bytes, lsn| {
    ///     let mut entries = db.log_from(next).ok_or(io::ErrorKind::Other)?;
    ///     entries.retain(|e| e.lsn <= lsn && e.op.target().is_none_or(|(c, key)| keep(c, key)));
    ///     next = lsn + 1;
    ///     parts.push(SnapshotPart::Bytes(std::mem::take(*bytes)));
    ///     parts.push(SnapshotPart::Entries(entries));
    ///     // Written while the snapshot is.
    ///     writes += 1;
    ///     items.insert(&format!("a:{writes}"), &[]).map_err(io::Error::other)?;
    ///     items.insert(&format!("b:{writes}"), &[]).map_err(io::Error::other)
    /// })?;
    /// parts.push(SnapshotPart::Bytes(bytes));
    ///
    /// let part = Database::new(Config::default());
    /// let mut restored = part.restore_with_entries(parts.into_iter().map(Ok))?;
    /// for entry in db.log_from(next).expect("still buffered") {
    ///     if entry.op.target().is_none_or(|(c, key)| keep(c, key)) {
    ///         part.apply_restored(&mut restored, &entry)?;
    ///     }
    /// }
    /// let items = part.collection("items")?;
    /// assert_eq!(items.len(), 1 + writes);
    /// assert!(!items.exists("b:desk"));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn snapshot_where_between_shards<W: Write>(
        &self,
        out: W,
        keep: impl Fn(&str, &str) -> bool,
        mut before_shard: impl FnMut(&mut W, u64) -> io::Result<()>,
    ) -> Result<()> {
        self.write_snapshot(out, Some(&keep), &mut |out, lsn| {
            Ok(before_shard(out, lsn)?)
        })
    }

    /// Writes a snapshot like [`snapshot_to`](Self::snapshot_to) that holds only the records for
    /// which `keep`, given the collection's name and the key, is true. Every collection is in it,
    /// with its schema, also one without such a record.
    ///
    /// `keep` runs under the read lock of the record's shard: it must be quick and must not use
    /// this database. To follow the log after such a snapshot, pass on the entries of the same
    /// records ([`LogOp::target`]) and those that create or drop a collection.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config::default());
    /// let items = db.create_collection("items", Schema::new())?;
    /// items.insert("a:lamp", &[("price", b"12")])?;
    /// items.insert("b:desk", &[("price", b"90")])?;
    /// let mut bytes = Vec::new();
    /// db.snapshot_where(&mut bytes, |_, key| key.starts_with("a:"))?;
    ///
    /// let part = Database::new(Config::default());
    /// part.restore(bytes.as_slice(), &[])?;
    /// let items = part.collection("items")?;
    /// assert!(items.exists("a:lamp") && !items.exists("b:desk"));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn snapshot_where(&self, out: impl Write, keep: impl Fn(&str, &str) -> bool) -> Result<()> {
        self.stream_snapshot(out, Some(&keep))
    }

    /// Loads a snapshot read from `snapshot`, then applies the `entries` that are newer
    /// than it. Call it on an empty database, as with
    /// [`apply`](Self::apply).
    ///
    /// The snapshot is one written by [`snapshot_to`](Self::snapshot_to) or
    /// [`snapshot`](Self::snapshot), format version 1 or 2. It is read completely and
    /// checked (format, version, checksums) before anything is loaded: a truncated or
    /// damaged stream gives [`Error::CorruptSnapshot`], a failing reader [`Error::Io`],
    /// and neither changes this database; neither does a snapshot collection whose name
    /// is already registered ([`Error::CollectionExists`]). The whole stream is held in
    /// memory until this returns, with no size limit: wrap `snapshot` in
    /// [`Read::take`] to bound it (a stream cut short by the limit is corrupt). For a snapshot
    /// that is in memory already, [`restore_bytes`](Self::restore_bytes) makes no copy.
    ///
    /// With `entries`, records that are due are [kept](Self::keep_due) until all are applied: a
    /// record whose expiry an entry extends or takes away is there afterwards, also if its old
    /// expiry has passed on this database's clock. Then those that are still due are removed as
    /// usual, unless [`keep_due`](Self::keep_due) was on before the call.
    ///
    /// An entry is applied only if it is newer than the snapshot: its LSN must be above
    /// the snapshot's base LSN, and, if it touches a record, above the LSN of the shard
    /// of the snapshotted collection that record belongs to. Entries need not start at
    /// the snapshot: older ones are skipped, so the whole [`log_from`](Self::log_from)
    /// can be passed. They must be in LSN order, and must include every entry above the
    /// snapshot's LSNs (otherwise changes are missing). A version 1 snapshot carries no
    /// LSNs, so every entry is applied.
    ///
    /// An index whose analyzer this build lacks is an [`Error::MissingAnalyzer`]. It may show only
    /// after the records are loaded: drop every collection then.
    ///
    /// Entries that fail to apply stop the restore with their error (see
    /// [`apply`](Self::apply)); the database then holds the state up to that entry.
    pub fn restore(&self, snapshot: impl Read, entries: &[LogEntry]) -> Result<()> {
        self.restore_bytes(&snapshot::read_stream(snapshot)?, entries)
    }

    /// Does what [`restore`](Self::restore) does, with a snapshot the caller holds in memory: it is
    /// read where it is, twice, first to check all of it and then to load it, and not copied.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let primary = Database::new(Config::default());
    /// primary.create_collection("items", Schema::new())?.insert("lamp", &[])?;
    /// let mut bytes = Vec::new();
    /// primary.snapshot_to(&mut bytes)?;
    ///
    /// let replica = Database::new(Config::default());
    /// assert!(replica.restore_bytes(&bytes[1..], &[]).is_err()); // damaged: nothing is loaded
    /// replica.restore_bytes(&bytes, &[])?;
    /// assert!(replica.collection("items")?.exists("lamp"));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn restore_bytes(&self, snapshot: &[u8], entries: &[LogEntry]) -> Result<()> {
        let _kept = (!entries.is_empty()).then(|| self.hold_due());
        let (
            base,
            Loaded {
                mut sources,
                mut expired,
                ..
            },
        ) = self.load_from(&mut std::io::Cursor::new(snapshot))?;
        for entry in entries {
            self.apply_after_load(entry, base, &mut sources, &mut expired, Drops::Loaded)?;
        }
        registry::complete_schemas(self, true);
        Ok(())
    }

    /// Loads a snapshot that is still arriving: one shard at a time, each once it has been read
    /// and its checksum is right, so that no more than one stored shard is held in memory beside
    /// the data. Call it on an empty database; then pass the later entries, in LSN order, to
    /// [`apply_restored`](Self::apply_restored), which skips what the snapshot holds. Both
    /// together give what [`restore`](Self::restore) gives if [`keep_due`](Self::keep_due) is on
    /// from before the first call until the last entry is applied. Without it, a record that has
    /// expired by this database's clock when it is loaded is dropped, and so are later entries
    /// that only change it (`SetFields`, `RemoveFields`, `Expire`, `Persist`).
    ///
    /// Unlike `restore`, **an error leaves what was loaded until then**: a truncated or damaged
    /// stream ([`Error::CorruptSnapshot`]) or a failing reader ([`Error::Io`]) shows only when it
    /// is reached. Drop every collection then, and do not serve the data before this returns.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let primary = Database::new(Config { log_enabled: true, ..Config::default() });
    /// let items = primary.create_collection("items", Schema::new().numeric("price"))?;
    /// items.insert("lamp", &[("price", b"12")])?;
    /// let from = primary.latest_lsn() + 1;
    /// let mut bytes = Vec::new();
    /// primary.snapshot_to(&mut bytes)?;
    /// items.insert("desk", &[("price", b"90")])?; // after the snapshot
    ///
    /// let replica = Database::new(Config::default());
    /// let mut restored = replica.restore_by_shard(bytes.as_slice())?;
    /// for entry in primary.log_from(from).expect("still buffered") {
    ///     replica.apply_restored(&mut restored, &entry)?;
    /// }
    /// assert_eq!(replica.collection("items")?.len(), 2);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn restore_by_shard(&self, snapshot: impl Read) -> Result<RestoredSnapshot> {
        let (base_lsn, loaded) = self.load_events(false, &HashSet::new(), |on_event| {
            snapshot::parse_stream(snapshot::Plain(snapshot), on_event)
        })?;
        Ok(RestoredSnapshot { base_lsn, loaded })
    }

    /// Does what [`restore_by_shard`](Self::restore_by_shard) does, for a snapshot that arrives with
    /// log entries between its shards, as
    /// [`snapshot_between_shards`](Self::snapshot_between_shards) (see there for an example) lets its
    /// caller send them. Each part is taken only when those before it are loaded or applied, but for
    /// one shard that has not arrived whole.
    ///
    /// The entries come in LSN order, each before a shard whose LSN is not below its own, and none is
    /// left out: those above the LSN of the last shard follow through
    /// [`apply_restored`](Self::apply_restored). An entry is applied to what has arrived. It is
    /// skipped if the snapshot holds its change, also in a part that is still to come. A
    /// collection that an entry drops is not loaded any further.
    ///
    /// Entries anywhere else, such as inside a shard, are damage ([`Error::CorruptSnapshot`]). After
    /// that or any other error the database holds a part of the data, as with `restore_by_shard`. An
    /// index whose analyzer this build lacks is an [`Error::MissingAnalyzer`], in the snapshot and in
    /// an entry.
    pub fn restore_with_entries(
        &self,
        parts: impl IntoIterator<Item = io::Result<SnapshotPart>>,
    ) -> Result<RestoredSnapshot> {
        self.load_parts(false, parts)
    }

    /// [`restore_with_entries`](Self::restore_with_entries) for a copy of another database's records
    /// that is thrown away and begun anew if it breaks off: it keeps no collection from before an
    /// `alter_index` to [undo one](registry::undo_unfinished_alters) with, while it loads and in
    /// [`apply_restored`](Self::apply_restored). A snapshot or the log of this database, which tell
    /// the load in an order of their own, would not fit such a collection.
    ///
    /// ```
    /// use rations::db::{Config, Database, SnapshotPart};
    /// use rations::schema::Schema;
    ///
    /// let source = Database::new(Config::default());
    /// source.create_collection("items", Schema::new())?;
    /// let mut bytes = Vec::new();
    /// source.snapshot_to(&mut bytes)?;
    ///
    /// let copy = Database::new(Config::default());
    /// copy.restore_copy_with_entries([Ok(SnapshotPart::Bytes(bytes))])?;
    /// assert_eq!(copy.list_collections(), ["items"]);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn restore_copy_with_entries(
        &self,
        parts: impl IntoIterator<Item = io::Result<SnapshotPart>>,
    ) -> Result<RestoredSnapshot> {
        self.load_parts(true, parts)
    }

    fn load_parts(
        &self,
        copy: bool,
        parts: impl IntoIterator<Item = io::Result<SnapshotPart>>,
    ) -> Result<RestoredSnapshot> {
        let source = snapshot::Parts::new(parts.into_iter());
        let (base_lsn, loaded) = self.load_events(copy, &HashSet::new(), |on_event| {
            snapshot::parse_stream(source, on_event)
        })?;
        Ok(RestoredSnapshot { base_lsn, loaded })
    }

    /// Applies `entry` after [`restore_by_shard`](Self::restore_by_shard) or
    /// [`restore_with_entries`](Self::restore_with_entries), unless the snapshot
    /// holds the change already or the record had expired when it was loaded and is not kept.
    pub fn apply_restored(&self, restored: &mut RestoredSnapshot, entry: &LogEntry) -> Result<()> {
        let RestoredSnapshot { base_lsn, loaded } = restored;
        let Loaded {
            sources,
            expired,
            copy,
            ..
        } = loaded;
        let drops = if *copy { Drops::Copied } else { Drops::Loaded };
        self.apply_after_load(entry, *base_lsn, sources, expired, drops)
    }

    /// Stops the expiry thread and waits for it to finish. Safe to call more than
    /// once. The database stays usable: reads and queries stay exact and writes still
    /// remove their shard's due records; only the background removal stops. Dropping
    /// the database does the same. A call of
    /// [`free_unused_memory`](Self::free_unused_memory) that runs gives up, and later ones do
    /// nothing.
    ///
    /// For a database with a snapshot directory it also stops the snapshot timer and
    /// writes a final snapshot (each call writes one, so writes made after an earlier
    /// `close` are still saved when the database is dropped). **A failed final snapshot
    /// is silent** (`close` returns nothing); call [`snapshot`](Self::snapshot) before
    /// `close` if you need to know whether it succeeded.
    pub fn close(&self) {
        // Never taken back: no copy of a shard goes on or begins.
        self.copying.waiting.fetch_add(1, Ordering::AcqRel);
        *self.expiry.stopped.lock() = true;
        self.expiry.wake.notify_all();
        // Joined while holding the lock, so every `close()` returns only after the
        // thread has finished.
        let mut thread = self.thread.lock();
        if let Some(handle) = thread.take() {
            // A panic inside the thread is not reported; writes still remove due records.
            let _ = handle.join();
        }
        drop(thread);
        if let Some(snapshots) = &self.snapshots {
            *snapshots.stop.stopped.lock() = true;
            snapshots.stop.wake.notify_all();
            if let Some(handle) = snapshots.thread.lock().take() {
                let _ = handle.join();
            }
            let _ = self.snapshot();
        }
    }

    /// Creates a named collection and returns its handle. The empty name is valid.
    ///
    /// Returns [`Error::CollectionExists`] if `name` is already registered, or
    /// a schema resolution error if the schema cannot be used: [`Error::DuplicateField`],
    /// or [`Error::TooManyFields`] if its new field names do not all fit under
    /// [`Config::max_field_names`]. On error nothing is registered or interned.
    ///
    /// A schema with an analyzer that this build lacks, or whose dictionary is missing, is an
    /// [`Error::MissingAnalyzer`].
    pub fn create_collection(&self, name: &str, schema: Schema) -> Result<Collection> {
        self.create_sharded(name, schema, None, self.config.shards_per_collection)
    }

    /// [`create_collection`](Self::create_collection) with the hash seed `seed` (random for `None`)
    /// and `shards` shards.
    fn create_sharded(
        &self,
        name: &str,
        schema: Schema,
        seed: Option<u64>,
        shards: NonZeroUsize,
    ) -> Result<Collection> {
        let schema = self.runnable(name, schema)?;
        let mut collections = self.collections.write();
        match collections.entry(name.to_owned()) {
            Entry::Occupied(_) => Err(Error::CollectionExists(name.to_owned())),
            Entry::Vacant(entry) => {
                let collection = self.new_sharded(name, schema, seed, shards)?;
                // Logged under the registry lock, before the handle is shared.
                collection.log_created();
                entry.insert(collection.clone());
                Ok(collection)
            }
        }
    }

    /// `schema` with the dictionaries of its analyzers, for the collection `name`.
    fn runnable(&self, name: &str, schema: Schema) -> Result<Schema> {
        let types: Vec<FieldType> = schema.fields().map(|(_, field_type)| field_type).collect();
        self.check_analyzers(name, &types)?;
        Ok(schema.with_dictionaries(&self.config.features))
    }

    /// An empty collection that is not registered yet, with a schema from [`runnable`](Self::runnable).
    fn new_collection(&self, name: &str, schema: Schema) -> Result<Collection> {
        self.new_sharded(name, schema, None, self.config.shards_per_collection)
    }

    /// [`new_collection`](Self::new_collection) with the given hash seed (random for `None`) and
    /// number of shards.
    fn new_sharded(
        &self,
        name: &str,
        schema: Schema,
        seed: Option<u64>,
        shards: NonZeroUsize,
    ) -> Result<Collection> {
        let schema = schema.resolve(&self.names)?;
        let link = self
            .log
            .as_ref()
            .map(|log| LogLink::new(Arc::clone(log), name));
        let collection = Collection::new(
            schema,
            Arc::clone(&self.names),
            shards,
            seed,
            Arc::clone(&self.config.clock),
            Arc::clone(&self.due),
            link,
        );
        if let Some(rule) = &*self.leaving.read() {
            collection.set_leaving_rule(rule.of(name));
        }
        Ok(collection)
    }

    /// Refuses the collection `name` with fields of `types` if an analyzer of one cannot run here.
    fn check_analyzers<'a>(
        &self,
        name: &str,
        types: impl IntoIterator<Item = &'a FieldType>,
    ) -> Result<()> {
        types.into_iter().try_for_each(|field_type| {
            match field_type {
                FieldType::Tag(options) => options.analyzer.as_ref(),
                FieldType::Text | FieldType::Numeric => None,
            }
            .map_or(Ok(()), |analyzer| {
                let features = &self.config.features;
                features.check_stored(name, analyzer.definition())
            })
        })
    }

    /// What the analyzers of this database can use.
    #[doc(hidden)]
    pub fn features(&self) -> &Features {
        &self.config.features
    }

    /// An empty database in memory that can load what this one can, to try data on.
    #[doc(hidden)]
    pub fn scratch(&self) -> Database {
        Database::new(Config {
            features: self.config.features.clone(),
            dictionary_dir: self.config.dictionary_dir.clone(),
            ..Config::default()
        })
    }

    /// Removes a named collection from the registry.
    ///
    /// Returns [`Error::UnknownCollection`] if the name is not registered.
    /// Existing handles remain usable and are isolated from any new collection
    /// created under the same name.
    pub fn drop_collection(&self, name: &str) -> Result<()> {
        let mut collections = self.collections.write();
        let removed = collections
            .remove(name)
            .ok_or_else(|| Error::UnknownCollection(name.to_owned()))?;
        // Logged under the registry lock, so a collection created again under this
        // name is logged after the drop.
        removed.log_dropped();
        if name == registry::INDEXES {
            // Everything goes, as when a slot copy begins anew: there is no alter left to undo.
            self.held.lock().clear();
        }
        Ok(())
    }

    /// Gives the collection `name` the schema `schema`, with every record it stores, those that are
    /// due but kept too, and their expiry times. Nothing is logged: for data that was just loaded. On
    /// an error the collection stays as it was. It keeps its shards.
    pub(crate) fn rebuild(&self, name: &str, schema: Schema) -> Result<()> {
        let old = self.collection(name)?;
        let count = NonZeroUsize::new(old.shard_count()).unwrap_or(NonZeroUsize::MIN);
        let schema = self.runnable(name, schema)?;
        let new = self.new_sharded(name, schema, Some(old.hash_seed()), count)?;
        if let Some(rule) = old.leaving_rule() {
            new.set_leaving_rule(rule);
        }
        new.take_over_expired(&old);
        new.set_logged(false);
        let loading = new.as_logged();
        for index in 0..old.shard_count() {
            let mut records = Vec::new();
            old.export_shard(index, |record| {
                let fields = record.fields();
                records.push(snapshot::ParsedRecord {
                    key: record.key.to_owned(),
                    expires_at: record.expires_at,
                    fields: fields.map(|(n, v)| (n.to_owned(), v.to_bytes())).collect(),
                });
            });
            loading.restore_records(records.into_iter())?;
        }
        new.set_logged(true);
        self.collections.write().insert(name.to_owned(), new);
        Ok(())
    }

    /// Whether [`hold`](Self::hold) keeps a collection of the index `name`: its alter has not ended.
    pub(crate) fn is_held(&self, name: &str) -> bool {
        self.held.lock().contains_key(name)
    }

    /// Drops the collection of an index that is altered, like
    /// [`drop_collection`](Self::drop_collection), but keeps it aside: until the definition that ends
    /// the alter is there the index can be put back ([`put_back`](Self::put_back)), and a snapshot
    /// holds the index as it was, from before the drop. If one is kept already, that one stays.
    /// `entry` is the LSN of the drop if another database logged it.
    pub(crate) fn hold(&self, name: &str, entry: Option<u64>) -> Result<()> {
        let mut collections = self.collections.write();
        let collection = collections
            .remove(name)
            .ok_or_else(|| Error::UnknownCollection(name.to_owned()))?;
        let base = self.latest_lsn();
        collection.log_dropped();
        self.held.lock().entry(name.to_owned()).or_insert(Held {
            collection,
            base,
            entry,
        });
        Ok(())
    }

    /// Keeps a new collection aside like [`hold`](Self::hold): the one that an entry dropped before
    /// it arrived with its snapshot.
    fn hold_new(&self, name: &str, schema: Schema, entry: Option<u64>) -> Result<Collection> {
        let collection = self.new_collection(name, self.runnable(name, schema)?)?;
        collection.set_logged(false);
        let held = Held {
            collection: collection.clone(),
            base: self.latest_lsn(),
            entry,
        };
        self.held.lock().insert(name.to_owned(), held);
        Ok(collection.as_logged())
    }

    /// The alter of the index `name` is done: what [`hold`](Self::hold) kept of it goes.
    pub(crate) fn release(&self, name: &str) {
        let released = self.held.lock().remove(name);
        // Freed without the lock.
        drop(released);
    }

    /// Of the collections kept while a snapshot arrived, forgets those that were not dropped to alter
    /// an index: the definitions are all there now.
    fn forget_dropped(&self, sources: &HashMap<String, SnapshotShards>) {
        // Not under the lock: the definitions are read through the registry.
        let held = self.held.lock();
        let drops: Vec<_> = held.iter().map(|(n, h)| (n.clone(), h.entry)).collect();
        drop(held);
        for (name, entry) in drops {
            let later = entry.is_some_and(|lsn| defined_later(sources, &name, lsn));
            if !registry::is_announced(self, &name) && !(later && registry::is_defined(self, &name))
            {
                self.release(&name);
            }
        }
    }

    /// Of the collections kept while a snapshot arrives, forgets those that have no definition.
    fn forget_undefined(&self) {
        // Not under the lock: the definitions are read through the registry.
        let names: Vec<String> = self.held.lock().keys().cloned().collect();
        for name in names {
            if !registry::is_defined(self, &name) {
                self.release(&name);
            }
        }
    }

    /// The indexes whose alter in the log of another database has not ended, with their collections
    /// from before.
    pub(crate) fn unfinished(&self) -> Vec<(String, Collection)> {
        let held = self.held.lock();
        let of_log = held.iter().filter(|(_, held)| held.entry.is_some());
        of_log
            .map(|(name, held)| (name.clone(), held.collection.clone()))
            .collect()
    }

    /// Puts the collection that [`hold`](Self::hold) kept in the place of the one there is. The log
    /// does not tell its records: call [`reset_log`](Self::reset_log) after it.
    pub(crate) fn put_back(&self, name: &str) {
        let mut collections = self.collections.write();
        let Some(held) = self.held.lock().remove(name) else {
            return;
        };
        let collection = held.collection;
        // It may have changed since the collection was dropped.
        match &*self.leaving.read() {
            Some(rule) => collection.set_leaving_rule(rule.of(name)),
            None => collection.clear_leaving(),
        }
        collection.set_logged(true);
        if let Some(part) = collections.insert(name.to_owned(), collection) {
            part.log_dropped();
        }
    }

    /// Forgets what this database keeps to
    /// [undo unfinished alters](registry::undo_unfinished_alters) whose index was dropped up to `lsn`;
    /// all with `u64::MAX`. For data that is thrown away, and when the database it follows has gone on
    /// from the middle of the alter.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    ///
    /// let db = Database::new(Config::default());
    /// db.forget_unfinished_alters(u64::MAX);
    /// assert!(!rations::registry::undo_unfinished_alters(&db));
    /// ```
    pub fn forget_unfinished_alters(&self, lsn: u64) {
        let mut held = self.held.lock();
        held.retain(|_, held| held.entry.is_some_and(|entry| entry > lsn));
    }

    /// While `on`, records stay stored when they are due, for a database that follows another one
    /// and may lag behind it: a later entry of the log can still extend or take away their expiry.
    ///
    /// Reads never see a due record, whatever this says. While it is on, no due record is removed
    /// by the expiry thread; [`apply`](Self::apply) and its variants find them, as the database that
    /// logged the change did; a snapshot that is loaded keeps those it has, and one that is written
    /// has them too. Any other write treats them as gone and removes those of its shard. Once it is
    /// off again, they are removed as usual. It is off at first and saved nowhere.
    ///
    /// Due records take memory until then, so turn it off when the log has been applied.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::{Duration, UNIX_EPOCH};
    /// use rations::db::{Config, Database};
    /// use rations::expiry::ManualClock;
    /// use rations::schema::Schema;
    ///
    /// let primary = Database::new(Config { log_enabled: true, ..Config::default() });
    /// let items = primary.create_collection("items", Schema::new())?;
    /// items.insert_with_ttl("lamp", &[], Duration::from_secs(10))?;
    /// items.persist("lamp");
    /// let log = primary.log_from(1).unwrap_or_default();
    ///
    /// // It applies the last entry only after the old expiry.
    /// let late = std::time::SystemTime::now() + Duration::from_secs(60);
    /// let clock = Arc::new(ManualClock::new(late));
    /// let replica = Database::new(Config { clock, ..Config::default() });
    /// replica.keep_due(true);
    /// replica.apply(&log[0])?;
    /// replica.apply(&log[1])?;
    /// assert!(!replica.collection("items")?.exists("lamp"));
    /// replica.apply(&log[2])?;
    /// replica.keep_due(false);
    /// assert!(replica.collection("items")?.exists("lamp"));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn keep_due(&self, on: bool) {
        self.keep_due_after(if on { 0 } else { u64::MAX });
    }

    /// Like [`keep_due`](Self::keep_due), but keeps only the records whose expiry is after `time`,
    /// in milliseconds since the Unix epoch: for a database that follows another one that also tells
    /// its clock ([`log_time`](Self::log_time)). Those that are due at `time` are removed as usual,
    /// once this database's own clock says so too.
    ///
    /// Call it again with each later time, after every entry that was logged before that time has
    /// been applied. `keep_due(true)` is the same as the time 0, `keep_due(false)` as `u64::MAX`.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::{Duration, UNIX_EPOCH};
    /// use rations::db::{Config, Database};
    /// use rations::expiry::ManualClock;
    /// use rations::schema::Schema;
    ///
    /// let clock = Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(100)));
    /// let config = Config { clock: clock.clone(), log_enabled: true, ..Config::default() };
    /// let primary = Database::new(config);
    /// let items = primary.create_collection("items", Schema::new())?;
    /// items.insert_with_ttl("lamp", &[], Duration::from_secs(10))?;
    ///
    /// // The clock of the replica is a minute ahead.
    /// let ahead = Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(160)));
    /// let replica = Database::new(Config { clock: ahead, ..Config::default() });
    /// let mut next = 1;
    /// let mut follow = || {
    ///     let (lsn, time) = primary.log_time();
    ///     for entry in primary.log_from(next).expect("still buffered") {
    ///         replica.apply(&entry)?;
    ///         next = entry.lsn + 1;
    ///     }
    ///     assert!(next > lsn);
    ///     replica.keep_due_after(time);
    ///     Ok::<(), rations::Error>(())
    /// };
    /// follow()?;
    /// items.persist("lamp");
    /// follow()?;
    /// assert!(replica.collection("items")?.exists("lamp"));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn keep_due_after(&self, time: u64) {
        self.due.set_until(time);
    }

    /// The newest log sequence number and a time of this database's clock, in milliseconds since the
    /// Unix epoch, such that every change that was made before that time has that number or a
    /// lower one. A database that has applied the log up to there can remove what is due at that
    /// time ([`keep_due_after`](Self::keep_due_after)): this database has removed it too, so no later
    /// entry changes it, also if the clock steps back. Only a record that is written after such a
    /// step can be due at that time once more; [`refuse_missing`](Self::refuse_missing) finds out if
    /// the other database removed one of those too early.
    ///
    /// The time is never later than the one up to which this database itself removes due records.
    /// Waits for the writes that are running, shard by shard. The number is 0 if the log is off.
    pub fn log_time(&self) -> (u64, u64) {
        let time = self.due.removal_time(to_millis(self.config.clock.now()));
        // A write that read the clock before may not be logged yet; it holds its shard.
        for (_, collection) in self.handles() {
            collection.remove_due_at(time, EXPIRY_BATCH);
        }
        (self.latest_lsn(), time)
    }

    /// Keeps every record that is due for as long as the returned value lives, whatever
    /// [`keep_due`](Self::keep_due) and [`keep_due_after`](Self::keep_due_after) say or are told
    /// meanwhile. Afterwards the last of those counts again. [`restore`](Self::restore) does this by
    /// itself while it applies entries.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::{Duration, UNIX_EPOCH};
    /// use rations::db::{Config, Database};
    /// use rations::expiry::ManualClock;
    /// use rations::schema::Schema;
    ///
    /// let primary = Database::new(Config { log_enabled: true, ..Config::default() });
    /// let items = primary.create_collection("items", Schema::new())?;
    /// items.insert_with_ttl("lamp", &[], Duration::from_secs(10))?;
    /// items.persist("lamp");
    ///
    /// let late = Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(1 << 32)));
    /// let copy = Database::new(Config { clock: late, ..Config::default() });
    /// let held = copy.hold_due();
    /// copy.keep_due(false);
    /// for entry in primary.log_from(1).unwrap_or_default() {
    ///     copy.apply(&entry)?;
    /// }
    /// drop(held);
    /// assert!(copy.collection("items")?.exists("lamp"));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn hold_due(&self) -> Switch {
        Switch::on(&self.due, DueRule::holds)
    }

    /// For as long as the returned value lives, [`apply`](Self::apply) and its variants refuse a
    /// change of a record that this database does not have (`SetFields`, `RemoveFields`, `Expire`,
    /// `Persist`) with [`Error::MissingRecord`], and change nothing.
    ///
    /// A database logs such a change only of a record that it has. So one that follows it has lost
    /// a record, for example because it removed it by the clock of the database it followed
    /// before, and needs a new snapshot. Without this it would leave the change out, or keep the
    /// changed fields as a record of their own. Not for a log of a version of this library that logged a
    /// merge into a new record as `SetFields`.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::log::{LogEntry, LogOp};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config::default());
    /// let items = db.create_collection("items", Schema::new())?;
    /// let op = LogOp::SetFields {
    ///     collection: "items".into(),
    ///     key: "lamp".into(),
    ///     fields: vec![("price".into(), b"12".to_vec())],
    /// };
    /// let refusing = db.refuse_missing();
    /// assert!(db.apply(&LogEntry { lsn: 1, op }).is_err());
    /// assert!(!items.exists("lamp"));
    /// drop(refusing);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn refuse_missing(&self) -> Switch {
        Switch::on(&self.due, DueRule::refusals)
    }

    pub(crate) fn has_log(&self) -> bool {
        self.log.is_some()
    }

    /// Keeps every append and read of the log waiting while the value lives (tests only).
    #[cfg(test)]
    pub(crate) fn hold_log(&self) -> Option<impl Drop + '_> {
        self.log.as_deref().map(crate::log::Log::hold)
    }

    /// Logs the encoded changes `bodies` as the entries from `first` on.
    pub(crate) fn append_log<'a>(&self, first: u64, bodies: impl Iterator<Item = &'a [u8]>) {
        if let Some(log) = &self.log {
            log.append_from(first, bodies);
        }
    }

    /// Whether [`apply_resuming`](Self::apply_resuming) still skips what a snapshot holds.
    pub(crate) fn is_resuming(&self) -> bool {
        matches!(*self.recovered.lock(), Some((_, Some(_))))
    }

    /// Whether an index is being altered, so its collection of before is held.
    pub(crate) fn is_altering(&self) -> bool {
        !self.held.lock().is_empty()
    }

    pub(crate) fn refuses_missing(&self) -> bool {
        self.due.refuses_missing()
    }

    /// The answer to a logged change that found no record `key`.
    pub(crate) fn found_none(&self, key: &str) -> Result<()> {
        if self.due.refuses_missing() {
            return Err(Error::MissingRecord(key.to_owned()));
        }
        Ok(())
    }

    /// Sets a rule on the collection and the key that marks records as leaving
    /// ([`Collection::set_leaving`]) in every collection there is and in every one created later:
    /// by a call, by a log entry, by a snapshot that is loaded, or because an index is created,
    /// changed or dropped. It replaces the rules the collections have. Set or clear one at a time.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config::default());
    /// let items = db.create_collection("items", Schema::new())?;
    /// items.insert("old:1", &[])?;
    /// db.set_leaving(|_, key| key.starts_with("old:"));
    /// let later = db.create_collection("later", Schema::new())?;
    /// later.insert("old:2", &[])?;
    /// assert!(items.is_empty() && later.is_empty());
    ///
    /// assert!(db.leaving_key().is_some());
    /// while db.remove_leaving(100) > 0 {}
    /// assert_eq!(db.leaving_key(), None);
    /// db.clear_leaving();
    /// assert!(items.is_empty() && later.is_empty());
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn set_leaving(&self, rule: impl Fn(&str, &str) -> bool + Send + Sync + 'static) {
        let rule = DatabaseRule(Arc::new(rule));
        // First for the collections to come, so that none is created between without it.
        *self.leaving.write() = Some(rule.clone());
        for (name, collection) in self.handles() {
            collection.set_leaving_rule(rule.of(&name));
        }
    }

    /// Forgets the rule of [`set_leaving`](Self::set_leaving) and those of the collections: reads
    /// see the records again that are still stored.
    pub fn clear_leaving(&self) {
        *self.leaving.write() = None;
        for (_, collection) in self.handles() {
            collection.clear_leaving();
        }
    }

    /// Deletes at most `budget` leaving records of all collections, as
    /// [`Collection::remove_leaving`] does, and returns how many: less than `budget` once none is
    /// left.
    pub fn remove_leaving(&self, budget: usize) -> usize {
        let mut removed = 0;
        for (_, collection) in self.handles() {
            removed += collection.remove_leaving(budget - removed);
        }
        removed
    }

    /// The collection and the key of some record that is leaving; `None` if none is stored.
    pub fn leaving_key(&self) -> Option<(String, String)> {
        self.handles().into_iter().find_map(|(name, collection)| {
            let key = collection.leaving_key()?;
            Some((name, key.to_string()))
        })
    }

    /// Gives back the memory that deleted and expired records left behind in one shard, the one
    /// with the most of it, and returns whether it did: call it again until it returns `false`.
    ///
    /// A deleted record frees its key and its values at once, but its place in the tables of its
    /// shard stays for the records that come later. This call copies one shard into new tables
    /// where at least a fifth of its tables is unused, and leaves the others as they are. The
    /// database never does it by itself: it keeps a CPU busy for some seconds per million records,
    /// and needs memory for the copy until that takes the place of the shard. Reads and writes go
    /// on meanwhile. Reads stay exact, also in their order. Writes wait for a few milliseconds at a
    /// time, and longer, up to about a second, if they change the shard faster than it is copied.
    /// If that is not enough either, the call gives up and returns `false`, and so does every call
    /// in the minute after it.
    ///
    /// Nothing else changes: records keep their expiry, and nothing is logged. A scan by
    /// [`Collection::scan_keys`] that is under way in the copied shard is refused with
    /// [`Error::OutdatedPosition`] and has to begin that shard again;
    /// [`Collection::matching_keys`] and the page tokens of a search are not affected.
    ///
    /// A snapshot that is written or loaded takes memory too, and goes first: the call then does
    /// nothing, or gives up, and returns `false`. See
    /// [`has_unused_memory`](Self::has_unused_memory) for whether there was something to do.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config::default());
    /// let items = db.create_collection("items", Schema::new().numeric("n"))?;
    /// for i in 0..10_000 {
    ///     items.insert(&format!("k{i}"), &[("n", i.to_string().as_bytes())])?;
    /// }
    /// assert!(!db.free_unused_memory());
    ///
    /// for i in 100..10_000 {
    ///     items.delete(&format!("k{i}"));
    /// }
    /// while db.free_unused_memory() {}
    /// assert_eq!(items.len(), 100);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn free_unused_memory(&self) -> bool {
        let stop = || self.copying.waiting.load(Ordering::Acquire) > 0;
        if stop() {
            return false;
        }
        let Some(_no_snapshot) = self.copying.turn.try_write() else {
            return false;
        };
        let behind = *self.copying.behind.lock();
        if behind.is_some_and(|at| at.elapsed() < BEHIND_PAUSE) {
            return false;
        }
        let handles = self.handles();
        let shards = handles.iter().flat_map(|(_, collection)| {
            let shards = collection.unused_room();
            shards.map(move |(unused, shard)| (unused, collection, shard))
        });
        let most = shards.max_by_key(|&(unused, ..)| unused);
        let Some((_, collection, shard)) = most else {
            return false;
        };
        let freed = collection.free_unused_room(shard, stop);
        *self.copying.behind.lock() = (freed == Freed::Behind).then(Instant::now);
        freed == Freed::Done
    }

    /// Whether some shard has so much unused memory that
    /// [`free_unused_memory`](Self::free_unused_memory) gives it back, now or later: no snapshot may be
    /// written or loaded, and writes may not be too fast. Cheap: it reads a few numbers of each shard.
    pub fn has_unused_memory(&self) -> bool {
        let mut handles = self.handles().into_iter();
        handles.any(|(_, collection)| collection.unused_room().next().is_some())
    }

    fn handles(&self) -> Vec<(String, Collection)> {
        let collections = self.collections.read();
        let handle = |(name, c): (&String, &Collection)| (name.clone(), c.clone());
        collections.iter().map(handle).collect()
    }

    /// The newest log sequence number, or 0 if nothing has been logged (or the log is
    /// off, see [`Config::log_enabled`]).
    pub fn latest_lsn(&self) -> u64 {
        self.log.as_ref().map_or(0, |log| log.latest())
    }

    /// The LSN of a snapshot that begins now: the log from the next entry on completes it. It is
    /// [`latest_lsn`](Self::latest_lsn), but while an index is being altered it is the LSN from before
    /// that began, because the snapshot then holds the index as it was.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config { log_enabled: true, ..Config::default() });
    /// db.create_collection("items", Schema::new())?;
    /// assert_eq!(db.snapshot_lsn(), 1);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn snapshot_lsn(&self) -> u64 {
        let _registry = self.collections.read();
        first_held(&self.held.lock(), self.latest_lsn())
    }

    /// Makes `latest` the newest LSN of this database's log, so a replica can
    /// number its log like its master does: afterwards the next entry gets `latest + 1`.
    ///
    /// If `latest` already is the newest LSN nothing changes. Otherwise every buffered
    /// entry is dropped (they were numbered differently), so [`log_from`](Self::log_from)
    /// answers only for entries logged after this call. Does nothing if the log is off.
    /// A replica calls it before applying the master's entry `n` with `align_log(n - 1)`,
    /// so that an entry that logs here gets the master's LSN `n`.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config { log_enabled: true, ..Config::default() });
    /// db.align_log(41);
    /// db.create_collection("items", Schema::new().numeric("n"))?;
    /// assert_eq!(db.latest_lsn(), 42);
    /// assert_eq!(db.log_from(42).map(|e| e.len()), Some(1));
    /// assert!(db.log_from(1).is_none());
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn align_log(&self, latest: u64) {
        if let Some(log) = &self.log {
            log.align(latest);
        }
    }

    /// Drops every buffered log entry and makes `latest` the newest LSN, whatever it was:
    /// like [`align_log`](Self::align_log) but without keeping entries that happen to fit.
    /// A replica calls it after replacing its data from a snapshot, because the entries that
    /// loading logged locally are not the master's. Does nothing if the log is off.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config { log_enabled: true, ..Config::default() });
    /// db.create_collection("items", Schema::new().numeric("n"))?;
    /// db.reset_log(1);
    /// assert_eq!(db.latest_lsn(), 1);
    /// assert_eq!(db.log_from(1).map(|e| e.len()), None);
    /// assert_eq!(db.log_from(2).map(|e| e.len()), Some(0));
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn reset_log(&self, latest: u64) {
        if let Some(log) = &self.log {
            log.reset(latest);
        }
        // Numbered like the log it was loaded from.
        for held in self.held.lock().values_mut() {
            held.base = held.entry.map_or(latest, |entry| entry.saturating_sub(1));
        }
    }

    /// About how many bytes of memory the buffered log entries take now, with what the allocator
    /// adds to each: what [`Config::log_buffer_bytes`] limits. 0 if the log is off. Cheap: it
    /// takes no lock.
    ///
    /// The buffer fills with every write, deletes too, so this does not fall when records go.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations::schema::Schema;
    ///
    /// let db = Database::new(Config { log_enabled: true, ..Config::default() });
    /// assert_eq!(db.log_memory_bytes(), 0);
    /// let items = db.create_collection("items", Schema::new())?;
    /// items.insert("lamp", &[("note", &[b'x'; 1000])])?;
    /// assert!(db.log_memory_bytes() > 1000);
    /// db.reset_log(2);
    /// assert_eq!(db.log_memory_bytes(), 0);
    /// # Ok::<(), rations::Error>(())
    /// ```
    pub fn log_memory_bytes(&self) -> usize {
        self.log.as_ref().map_or(0, |log| log.memory())
    }

    /// The most bytes of memory the log takes ([`Config::log_buffer_bytes`]), or 0 if the log is
    /// off.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    ///
    /// let config = Config { log_enabled: true, log_buffer_bytes: 4096, ..Config::default() };
    /// assert_eq!(Database::new(config).log_buffer_bytes(), 4096);
    /// assert_eq!(Database::new(Config::default()).log_buffer_bytes(), 0);
    /// ```
    pub fn log_buffer_bytes(&self) -> usize {
        self.log.as_ref().map_or(0, |log| log.limit())
    }

    /// The logged entries from `lsn` on, in LSN order. LSN 0 means 1.
    ///
    /// Returns `None` if the log is off, or if entries from `lsn` on are no longer all
    /// buffered: older ones were dropped to stay under [`Config::log_buffer_bytes`]. An
    /// entry larger than the whole buffer is dropped at once, and takes every older
    /// entry with it, so a replica can then only catch up with a full sync.
    /// An `lsn` past the newest entry gives `Some` of an empty list. The entries are a
    /// copy: later writes do not change them.
    pub fn log_from(&self, lsn: u64) -> Option<Vec<LogEntry>> {
        self.log_range(lsn, usize::MAX)
    }

    /// Reads a contiguous prefix of [`log_from`](Self::log_from) within an encoded byte
    /// budget. If the first entry exceeds the budget, returns that entry alone, even for
    /// a zero budget. Continue at the last returned LSN plus one.
    pub fn log_range(&self, lsn: u64, max_bytes: usize) -> Option<Vec<LogEntry>> {
        self.log.as_ref()?.range(lsn, max_bytes)
    }

    /// Applies one logged change to this database, as a replica does.
    ///
    /// Apply the entries of a primary in LSN order, starting from an empty database,
    /// to get the same records, values and expiries. The entry's LSN is not checked or
    /// kept: this database numbers its own log (if it has one) like any other writes.
    ///
    /// Fails like the matching direct call: for example [`Error::UnknownCollection`] if
    /// an entry is applied before the collection's creation entry, or
    /// [`Error::CollectionExists`] if it is applied twice. A record write that finds
    /// the record already gone (for example an `Expire` of a record this database has
    /// already removed because it is due) is not an error, unless
    /// [`refuse_missing`](Self::refuse_missing) is on. Entries should be applied
    /// before the expiry times of the records they touch pass on this database's clock:
    /// a record this database has already removed as due is gone for good (see the
    /// [`log`](crate::log) module docs). [`keep_due`](Self::keep_due) lifts that limit.
    pub fn apply(&self, entry: &LogEntry) -> Result<()> {
        match &entry.op {
            LogOp::CreateCollection { name, fields } => {
                let mut schema = Schema::new();
                for (field, field_type) in fields {
                    schema = schema.typed(field, field_type.clone());
                }
                self.create_collection(name, schema).map(|_| ())
            }
            LogOp::DropCollection { name } if registry::is_announced(self, name) => {
                self.hold(name, Some(entry.lsn))
            }
            LogOp::DropCollection { name } => self.drop_collection(name),
            LogOp::Put {
                collection,
                key,
                fields,
                expires_at,
            } => {
                if collection == registry::INDEXES {
                    registry::check_logged(self, key, fields)?;
                }
                self.logged(collection)?
                    .restore(key, &borrow_fields(fields), *expires_at)?;
                if let Some(index) = registry::settled(&entry.op) {
                    self.release(index);
                }
                Ok(())
            }
            LogOp::SetFields {
                collection,
                key,
                fields,
            } => self
                .logged(collection)?
                .set_fields(key, &borrow_fields(fields)),
            LogOp::RemoveFields {
                collection,
                key,
                names,
            } => {
                let names: Vec<&str> = names.iter().map(String::as_str).collect();
                let records = self.logged(collection)?;
                if records.remove_fields(key, &names) == 0 && records.expiry(key).is_none() {
                    return self.found_none(key);
                }
                Ok(())
            }
            LogOp::Delete { collection, key } => {
                self.logged(collection)?.delete(key);
                if collection == registry::INDEXES {
                    self.read_definitions.write().remove(key);
                }
                if let Some(index) = registry::settled(&entry.op) {
                    self.release(index);
                }
                // One that went while its index was being altered does not come back.
                if let Some(held) = self.held.lock().get(collection) {
                    held.collection.as_logged().delete(key);
                }
                Ok(())
            }
            LogOp::Expire {
                collection,
                key,
                expires_at,
            } => {
                let records = self.logged(collection)?;
                if !records.set_expires_at(key, Some(*expires_at)) {
                    return self.found_none(key);
                }
                Ok(())
            }
            LogOp::Persist { collection, key } => {
                if !self.logged(collection)?.set_expires_at(key, None) {
                    return self.found_none(key);
                }
                Ok(())
            }
        }
    }

    /// The collection `name` for a change that another database logged.
    fn logged(&self, name: &str) -> Result<Collection> {
        self.collection(name)
            .map(|collection| collection.as_logged())
    }

    /// Looks up a collection by name. Returns [`Error::UnknownCollection`] if missing.
    pub fn collection(&self, name: &str) -> Result<Collection> {
        self.collection_until(name, crate::deadline::Deadline::default())
    }

    pub(crate) fn collection_until(
        &self,
        name: &str,
        deadline: crate::deadline::Deadline,
    ) -> Result<Collection> {
        deadline
            .read(&self.collections)?
            .get(name)
            .cloned()
            .ok_or_else(|| Error::UnknownCollection(name.to_owned()))
    }

    /// Lists the currently registered names in lexical order.
    pub fn list_collections(&self) -> Vec<String> {
        self.collections.read().keys().cloned().collect()
    }
}

fn borrow_fields(fields: &[(String, Vec<u8>)]) -> Vec<(&str, &[u8])> {
    fields
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_slice()))
        .collect()
}

impl Drop for Database {
    fn drop(&mut self) {
        self.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn database() -> Database {
        Database::new(Config {
            shards_per_collection: NonZeroUsize::MIN,
            ..Config::default()
        })
    }

    #[test]
    fn defaults_to_twice_available_parallelism() {
        let cpus = thread::available_parallelism().map_or(1, NonZeroUsize::get);
        assert_eq!(
            Config::default().shards_per_collection.get(),
            cpus.saturating_mul(2)
        );
    }

    #[test]
    fn registry_errors_and_sorted_listing() -> Result<()> {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Database>();
        let db = database();
        db.create_collection("z", Schema::new().text("shared"))?;
        db.create_collection("", Schema::new().numeric("shared"))?;
        db.create_collection("a", Schema::new())?;
        assert_eq!(db.names.len(), 1);
        assert_eq!(db.list_collections(), vec!["", "a", "z"]);
        assert!(matches!(
            db.create_collection("z", Schema::new().text("unused")),
            Err(Error::CollectionExists(name)) if name == "z"
        ));
        assert!(matches!(
            db.create_collection("invalid", Schema::new().text("bad").numeric("bad")),
            Err(Error::DuplicateField(name)) if name == "bad"
        ));
        assert_eq!(db.names.len(), 1);
        assert!(matches!(
            db.collection("invalid"),
            Err(Error::UnknownCollection(name)) if name == "invalid"
        ));
        assert!(matches!(
            db.drop_collection("missing"),
            Err(Error::UnknownCollection(name)) if name == "missing"
        ));
        Ok(())
    }

    #[test]
    fn dropping_detaches_existing_handles_from_recreated_name() -> Result<()> {
        let db = database();
        let old = db.create_collection("items", Schema::new())?;
        db.collection("items")?.insert("old", &[])?;
        assert!(old.exists("old"));
        db.drop_collection("items")?;
        assert!(db.list_collections().is_empty());
        assert!(matches!(
            db.collection("items"),
            Err(Error::UnknownCollection(name)) if name == "items"
        ));
        let new = db.create_collection("items", Schema::new())?;
        assert!(new.is_empty());
        new.insert("new", &[])?;
        old.insert("detached", &[])?;
        assert!(old.exists("old"));
        assert!(!old.exists("new"));
        assert!(!new.exists("detached"));
        Ok(())
    }

    #[test]
    fn unused_memory_waits_for_snapshots_and_stays_after_close() -> Result<()> {
        let db = database();
        let items = db.create_collection("items", Schema::new())?;
        for round in 0..2 {
            for i in 0..5000 {
                items.insert(&format!("k{i}"), &[])?;
            }
            for i in 0..5000 {
                items.delete(&format!("k{i}"));
            }
            assert!(db.has_unused_memory());
            if round == 0 {
                let snapshot = db.copying.snapshot();
                assert!(!db.free_unused_memory());
                drop(snapshot);
                while db.free_unused_memory() {}
                assert!(!db.has_unused_memory());
            }
        }
        // It gives up when a snapshot waits.
        let (_, shard) = items.unused_room().next().expect("a shard");
        assert_eq!(items.free_unused_room(shard, || true), Freed::Nothing);
        assert!(items.unused_room().any(|(_, index)| index == shard));
        // After a copy that fell behind the writes there is none for a while.
        *db.copying.behind.lock() = Some(Instant::now());
        assert!(!db.free_unused_memory());
        assert!(db.has_unused_memory());
        *db.copying.behind.lock() = Instant::now().checked_sub(BEHIND_PAUSE);
        assert!(db.free_unused_memory());
        assert!(db.copying.behind.lock().is_none());
        while db.free_unused_memory() {}
        for i in 0..5000 {
            items.insert(&format!("k{i}"), &[])?;
        }
        for i in 0..5000 {
            items.delete(&format!("k{i}"));
        }
        db.close();
        assert!(!db.free_unused_memory());
        assert!(db.has_unused_memory());
        Ok(())
    }

    #[test]
    fn the_thread_removes_due_records_and_stops_on_close() -> Result<()> {
        use crate::expiry::ManualClock;
        let clock = Arc::new(ManualClock::new(std::time::UNIX_EPOCH));
        let db = Database::new(Config {
            shards_per_collection: NonZeroUsize::new(4).expect("nonzero"),
            clock: clock.clone(),
            expiry_tick: Duration::from_millis(1),
            ..Config::default()
        });
        let items = db.create_collection("items", Schema::new().text("t"))?;
        for i in 0..200 {
            items.insert_with_ttl(&format!("k{i}"), &[("t", b"x")], Duration::from_secs(1))?;
        }
        assert_eq!(items.stored_len(), 200);
        clock.advance(Duration::from_secs(1));
        let start = std::time::Instant::now();
        while items.stored_len() > 0 {
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "thread never ran"
            );
            thread::sleep(Duration::from_millis(2));
        }
        assert!(items.is_empty());

        db.close();
        db.close();
        items.insert_with_ttl("late", &[], Duration::from_secs(1))?;
        clock.advance(Duration::from_secs(1));
        thread::sleep(Duration::from_millis(50));
        assert_eq!(items.stored_len(), 1); // no thread: still stored, yet invisible
        assert!(!items.exists("late"));
        Ok(())
    }

    /// The snapshot has the last version of `k`; an entry before it says nothing about the one after.
    #[test]
    fn an_entry_that_the_snapshot_holds_does_not_revive_an_expired_record() -> Result<()> {
        use crate::expiry::ManualClock;
        let start = std::time::UNIX_EPOCH + Duration::from_secs(1000);
        let database = |now| {
            Database::new(Config {
                log_enabled: true,
                clock: Arc::new(ManualClock::new(now)),
                ..Config::default()
            })
        };
        let primary = database(start);
        let items = primary.create_collection("items", Schema::new())?;
        let base = primary.latest_lsn();
        items.insert_with_ttl("k", &[("a", b"1")], Duration::from_secs(10))?;
        let mut snapshot = Vec::new();
        primary.snapshot_to(&mut snapshot)?;
        items.set_fields("k", &[("b", b"2")])?;
        let entries = primary.log_from(base + 1).unwrap_or_default();
        assert_eq!(entries.len(), 2);

        let replica = database(start + Duration::from_secs(11));
        let mut restored = replica.restore_by_shard(snapshot.as_slice())?;
        // As if the snapshot had begun before the record was written.
        restored.base_lsn = base;
        for entry in &entries {
            replica.apply_restored(&mut restored, entry)?;
        }
        assert!(!replica.collection("items")?.exists("k"));
        Ok(())
    }

    fn scratch(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("rations-db-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn a_snapshot_carries_its_tag_and_open_hands_it_back_with_the_log_numbering() -> Result<()> {
        let dir = scratch("tag");
        let tag = Arc::new(Mutex::new(b"history one".to_vec()));
        let shared = Arc::clone(&tag);
        let config = Config {
            snapshot_dir: Some(dir.clone()),
            snapshot_interval: None,
            log_enabled: true,
            snapshot_tag: Some(SnapshotTag::new(move || shared.lock().clone())),
            ..Config::default()
        };
        let db = Database::open(config.clone())?;
        assert_eq!(db.recovered(), None);
        let items = db.create_collection("items", Schema::new().numeric("n"))?;
        items.insert("a", &[("n", b"1")])?;
        db.snapshot()?;
        let base = db.latest_lsn();
        // The tag is read when the snapshot is written, not when the database is opened.
        *tag.lock() = b"history two".to_vec();
        items.insert("b", &[("n", b"2")])?;
        let mut stream = Vec::new();
        db.snapshot_to(&mut stream)?;
        assert!(stream.windows(11).any(|w| w == b"history two"));
        drop(items);
        std::mem::forget(db); // a crash: no final snapshot

        let db = Database::open(config)?;
        let recovered = db.recovered().expect("loaded a snapshot");
        assert_eq!(recovered.tag, b"history one");
        assert_eq!(recovered.base_lsn, base);
        assert_eq!(
            db.latest_lsn(),
            base,
            "the log continues the snapshot's numbering"
        );
        assert!(db.collection("items")?.exists("a"));
        assert!(
            !db.collection("items")?.exists("b"),
            "written after the snapshot"
        );
        drop(db);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    /// A new seed spreads each batch of a snapshot over the shards, so it is loaded on all CPUs.
    #[test]
    fn only_a_collection_that_reflects_past_the_base_lsn_is_loaded_with_the_stored_shards(
    ) -> Result<()> {
        let dir = scratch("seeds");
        let config = Config {
            log_enabled: true,
            snapshot_dir: Some(dir.clone()),
            snapshot_interval: None,
            ..Config::default()
        };
        let db = Database::open(config.clone())?;
        for name in ["quiet", "written"] {
            db.create_collection(name, Schema::new())?
                .insert("a", &[])?;
        }
        let seed = |db: &Database, name: &str| db.collection(name).map(|c| c.hash_seed());
        let (quiet, written) = (seed(&db, "quiet")?, seed(&db, "written")?);
        let mut bytes = Vec::new();
        let mut shards = 0;
        db.snapshot_between_shards(&mut bytes, |_, _| {
            // Before the last shard of "written", the second collection, is read.
            shards += 1;
            if shards == 2 * db.config.shards_per_collection.get() - 1 {
                let written = db.collection("written").map_err(io::Error::other)?;
                written.insert("b", &[]).map_err(io::Error::other)?;
            }
            Ok(())
        })?;
        std::mem::forget(db);
        std::fs::create_dir_all(&dir)?;
        std::fs::write(dir.join("snapshot-00000000000000000001.rsnap"), bytes)?;

        let back = Database::open(config)?;
        assert_ne!(seed(&back, "quiet")?, quiet);
        assert_eq!(seed(&back, "written")?, written);
        drop(back);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    #[test]
    fn resuming_applies_what_follows_the_snapshot_and_skips_what_it_holds() -> Result<()> {
        let dir = scratch("resume");
        let config = Config {
            snapshot_dir: Some(dir.clone()),
            snapshot_interval: None,
            log_enabled: true,
            ..Config::default()
        };
        let source = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        let items = source.create_collection("items", Schema::new().numeric("n"))?;
        items.insert("a", &[("n", b"1")])?;
        items.insert("b", &[("n", b"2")])?;
        // The replica's snapshot, written after the first entries it applied.
        let replica = Database::open(config.clone())?;
        for entry in source.log_from(1).expect("buffered") {
            replica.apply(&entry)?;
        }
        replica.snapshot()?;
        // The master carries on; the replica is gone and comes back.
        items.insert("c", &[("n", b"3")])?;
        items.delete("a");
        std::mem::forget(replica);

        let back = Database::open(config)?;
        let base = back.recovered().expect("a snapshot").base_lsn;
        assert_eq!(base, 3, "a collection and two records");
        // Everything is offered, as a master with a long log would: what the snapshot holds
        // (the collection's creation included) is skipped, the rest applied.
        for entry in source.log_from(1).expect("buffered") {
            back.apply_resuming(&entry)?;
        }
        let items = back.collection("items")?;
        assert!(!items.exists("a") && items.exists("b") && items.exists("c"));
        drop(back);
        std::fs::remove_dir_all(dir)?;
        Ok(())
    }

    /// The newest snapshot is good and a build with the analyzer opens it. An older one would lose what
    /// was written after it.
    #[cfg(feature = "chinese")]
    #[test]
    fn an_index_without_its_analyzer_stops_the_open() -> Result<()> {
        use crate::engine::{IndexDefinition, IndexField, Rations};

        for field in [
            IndexField::text("t").analyzer("chinese"),
            IndexField::text("t").languages(&[("en", "english"), ("zh", "chinese")]),
            // Not in the schema of the collection, only in the definition.
            IndexField::text("t").analyzer("chinese").no_index(),
        ] {
            let dir = scratch("analyzer");
            let config = |features| Config {
                snapshot_dir: Some(dir.clone()),
                snapshot_interval: None,
                features,
                ..Config::default()
            };
            let engine = Rations::over(Database::open(config(Features::default()))?);
            engine.hash_set("a", &[("t", b"1")])?;
            engine.db().snapshot()?;
            engine.create_index(&IndexDefinition::new("shop").field(field.clone()))?;
            engine.db().snapshot()?;
            let files = snapshot::list(&dir)?;
            assert_eq!(files.len(), 2, "an older snapshot without the index");
            std::mem::forget(engine);

            let refused = Database::open(config(Features::none())).unwrap_err();
            assert!(matches!(refused, Error::MissingAnalyzer { .. }));
            let text = refused.to_string();
            for part in [
                "\"shop\"",
                "\"chinese\"",
                "not in this build",
                "Cargo feature",
            ] {
                assert!(text.contains(part), "{part} is not in: {text}");
            }
            // Nor is it loaded any other way, and nothing of it stays.
            let bytes = std::fs::read(&files[0].1)?;
            let stream = Database::new(config(Features::none()));
            let error = stream.restore_by_shard(&bytes[..]).unwrap_err();
            assert!(matches!(error, Error::MissingAnalyzer { .. }), "{error}");
            let whole = Database::new(config(Features::none()));
            let error = whole.restore_bytes(&bytes, &[]).unwrap_err();
            assert!(matches!(error, Error::MissingAnalyzer { .. }), "{error}");
            // Damage comes first, also where the index is read before the checksum: the older
            // snapshot is loaded as ever.
            let copy = scratch("analyzer-damaged");
            std::fs::create_dir_all(&copy)?;
            for (_, path) in &files {
                std::fs::copy(path, copy.join(path.file_name().expect("a file")))?;
            }
            let mut damaged = bytes.clone();
            *damaged.last_mut().expect("not empty") ^= 1;
            std::fs::write(copy.join(files[0].1.file_name().expect("a file")), damaged)?;
            let older = Rations::over(Database::open(Config {
                snapshot_dir: Some(copy.clone()),
                ..config(Features::none())
            })?);
            assert!(older.list_indexes()?.is_empty());
            assert!(older.hash_get("a", "t")?.is_some());
            drop(older);
            std::fs::remove_dir_all(&copy)?;
            // The files are as they were, and a build that has it opens the newest.
            assert_eq!(snapshot::list(&dir)?, files);
            let opened = Rations::over(Database::open(config(Features::default()))?);
            assert_eq!(opened.index_info("shop")?.definition.name, "shop");
            drop(opened);

            // A newest snapshot that is damaged is passed over as ever, and then the index is found.
            let newest = snapshot::list(&dir)?[0].1.clone();
            std::fs::write(&newest, b"damaged")?;
            let refused = Database::open(config(Features::none())).unwrap_err();
            assert!(matches!(refused, Error::MissingAnalyzer { .. }));
            std::fs::remove_dir_all(&dir)?;
        }
        Ok(())
    }

    /// The calls say it as a wrong argument, and the log stops where the index begins.
    #[cfg(feature = "chinese")]
    #[test]
    fn an_index_without_its_analyzer_is_not_created_nor_applied() -> Result<()> {
        use crate::analyzer::{Analyzer, AnalyzerRef, Dictionary};
        use crate::engine::{IndexDefinition, IndexField, Rations};

        let database = |features| {
            Database::new(Config {
                log_enabled: true,
                features,
                ..Config::default()
            })
        };
        let refused = |what: &str, result: Result<()>| match result {
            Err(Error::InvalidArgument(text)) => {
                assert!(text.contains("not in this build"), "{what}: {text}");
            }
            other => panic!("{what}: {other:?}"),
        };
        let without = Rations::over(database(Features::none()));
        let chinese = || IndexField::text("t").analyzer("chinese");
        let index = IndexDefinition::new("i").field(chinese());
        refused("create", without.create_index(&index).map(drop));
        let plain = IndexDefinition::new("i").field(IndexField::text("a"));
        without.create_index(&plain)?;
        refused("alter", without.alter_index("i", &[chinese()]).map(drop));
        let inline = Analyzer::Dictionary(Dictionary::Chinese).definition();
        for analyzer in [
            AnalyzerRef::Builtin("chinese".to_owned()),
            AnalyzerRef::Index {
                index: "i".to_owned(),
                name: "chinese".to_owned(),
            },
            AnalyzerRef::Inline(inline),
        ] {
            refused("analyze", without.analyze(analyzer, b"a").map(drop));
        }

        let master = Rations::over(database(Features::default()));
        master.create_index(&plain)?;
        let before = master.db().latest_lsn();
        for field in [
            chinese(),
            IndexField::text("n").analyzer("chinese").no_index(),
        ] {
            master.alter_index("i", &[field])?;
        }
        let other = IndexDefinition::new("other").field(chinese().no_index());
        let from = master.db().latest_lsn();
        master.create_index(&other)?;
        let follow = |entries: Vec<LogEntry>| {
            let replica = database(Features::none());
            entries.iter().try_for_each(|entry| replica.apply(entry))
        };
        let entries = master.db().log_from(1).expect("buffered");
        let (old, _) = entries.split_at(usize::try_from(before).expect("small"));
        follow(old.to_vec())?;
        let missing = |entries| matches!(follow(entries), Err(Error::MissingAnalyzer { .. }));
        assert!(missing(entries.clone()));
        // Without the entries of `i` after its creation, only the definition of `other` names it.
        let mut only_other = old.to_vec();
        only_other.extend(master.db().log_from(from + 1).expect("buffered"));
        assert!(missing(only_other));
        Ok(())
    }

    #[test]
    fn a_rebuilt_collection_keeps_the_due_records_that_are_kept() -> Result<()> {
        let clock = Arc::new(crate::expiry::ManualClock::new(SystemTime::now()));
        let db = Database::new(Config {
            clock: clock.clone(),
            keep_due: true,
            log_enabled: true,
            ..Config::default()
        });
        let items = db.create_collection("items", Schema::new())?;
        items.insert_with_ttl("due", &[("n", b"7")], Duration::from_secs(1))?;
        clock.advance(Duration::from_secs(5));
        let lsn = db.latest_lsn();
        db.rebuild("items", Schema::new().numeric("n"))?;
        assert_eq!(db.latest_lsn(), lsn);
        let rebuilt = db.collection("items")?;
        assert_eq!((rebuilt.stored_len(), rebuilt.len()), (1, 0));
        assert_eq!(rebuilt.schema().len(), 1);
        // What does not fit leaves the collection as it was.
        rebuilt.insert("word", &[("m", b"x")])?;
        assert!(db.rebuild("items", Schema::new().numeric("m")).is_err());
        assert_eq!(db.collection("items")?.schema().len(), 1);
        assert!(db.collection("items")?.exists("word"));
        Ok(())
    }

    /// A full sync loads a collection that was dropped before it arrived only while it may be that of
    /// an index being altered.
    #[test]
    fn a_full_sync_keeps_no_dropped_collection_that_no_alter_can_need() -> Result<()> {
        let logged = || {
            Database::new(Config {
                log_enabled: true,
                ..Config::default()
            })
        };
        let master = logged();
        let definitions = master.create_collection(registry::INDEXES, Schema::new())?;
        definitions.insert("Other", &[("made", b"1")])?;
        // One sorts before the definitions, one after.
        for name in ["Big", "big"] {
            let big = master.create_collection(name, Schema::new())?;
            big.insert("k", &[("a", b"1")])?;
        }
        let mut next = master.snapshot_lsn() + 1;
        let (mut bytes, mut parts) = (Vec::new(), Vec::new());
        let mut dropped = false;
        master.snapshot_between_shards(&mut bytes, |bytes, lsn| {
            if !std::mem::replace(&mut dropped, true) {
                for name in ["Big", "big"] {
                    master.drop_collection(name).map_err(io::Error::other)?;
                }
            }
            let mut entries = master.log_from(next).unwrap_or_default();
            entries.retain(|entry| entry.lsn <= lsn);
            next = next.max(lsn + 1);
            parts.push(SnapshotPart::Bytes(std::mem::take(bytes)));
            parts.push(SnapshotPart::Entries(entries));
            Ok(())
        })?;
        parts.push(SnapshotPart::Bytes(bytes));
        let replica = logged();
        let mut kept = Vec::new();
        let parts = parts.into_iter().map(|part| {
            kept.push(replica.held.lock().keys().cloned().collect::<Vec<_>>());
            Ok(part)
        });
        replica.restore_with_entries(parts)?;
        let arrived = |held: &Vec<String>| held.iter().any(|name| name == "big");
        assert!(!kept.iter().any(arrived), "after the definitions: {kept:?}");
        assert_eq!(kept.last(), Some(&Vec::new()), "{kept:?}");
        assert_eq!(replica.list_collections(), [registry::INDEXES]);
        Ok(())
    }
}
