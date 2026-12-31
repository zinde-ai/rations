//! The S3 sink: the master of a partition continuously uploads its write
//! log in **segments** and, now and then, a **snapshot**, through the `object_store` crate
//! (S3, MinIO, or the in-memory store in tests).
//!
//! Objects, under `<prefix>/<cluster>/p<n>/e<epoch>/`:
//!
//! * `log/<first LSN>-<last LSN>.seg`: log entries, LSNs zero-padded to 20 digits so that
//!   listing order is LSN order. A segment is cut every `segment_interval` or at
//!   `segment_bytes` (8 MiB), whichever comes first. Segments are gapless: each starts
//!   right after the previous one ends. Format: see [`encode_segment`].
//! * `snap/<LSN>.snap`: a snapshot in the library's snapshot format (a checksum per shard),
//!   taken every `snapshot_interval`. Its LSN is the log's newest LSN read **before** the
//!   snapshot started, so the snapshot reflects at least everything up to it, and the
//!   segments after it complete it (`Database::restore` skips what a shard already has).
//! * Retention: the latest `snapshots_kept` snapshots stay, and every segment that ends
//!   after the oldest of them; older objects are deleted. It runs once the uploaded segments
//!   have reached the newest snapshot.
//!
//! The slot table of the cluster is beside the partitions ([`saved_table`](crate::saved_table)).
//!
//! Uploads never block writes: they run in their own task, failures are retried with a
//! growing wait (the same segment is tried again, so no gap opens), and the last uploaded
//! LSN, the number of failures and the last error are in `ClusterStatus`. Segments keep
//! being cut and uploaded while a periodic snapshot uploads (T063).
//!
//! Each term reserves a fresh epoch with a conditional create before uploading its baseline.
//! Earlier epochs remain recoverable until enough snapshots can reach the new epoch's tip.

use std::fmt;
use std::future::Future;
use std::io::{self, Write};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::TryStreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
use parking_lot::Mutex;
use rations::log::LogEntry;

use tokio::sync::{mpsc, oneshot, watch, Notify};

use crate::saved_table::{keep_saved, SavedTable, TableArchive};
use crate::Node;

/// A sink operation failed (the store, a damaged segment, a failed task).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SinkError(pub String);

impl fmt::Display for SinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for SinkError {}

fn store_error(what: &str, e: impl fmt::Display) -> SinkError {
    SinkError(format!("{what}: {e}"))
}

/// Settings of the sink.
#[derive(Clone, Debug)]
pub struct SinkConfig {
    /// Path prefix inside the bucket; may be empty.
    pub prefix: String,
    /// The cluster's name, the second path level.
    pub cluster: String,
    /// The partition this node serves, shown as `p<n>`.
    pub partition: u32,
    /// The longest a log entry waits before it is uploaded (default 1 s).
    pub segment_interval: Duration,
    /// Upload a segment as soon as this many bytes of entries are waiting (default 8 MiB).
    pub segment_bytes: usize,
    /// How often a snapshot is uploaded (default 5 min).
    pub snapshot_interval: Duration,
    /// How many snapshots are kept (default 3, at least 1).
    pub snapshots_kept: usize,
}

impl Default for SinkConfig {
    fn default() -> Self {
        Self {
            prefix: String::new(),
            cluster: "rations".to_owned(),
            partition: 0,
            segment_interval: Duration::from_secs(1),
            segment_bytes: 8 << 20,
            snapshot_interval: Duration::from_secs(300),
            snapshots_kept: 3,
        }
    }
}

/// `parts` as one path, without those that are empty.
pub(crate) fn join_path(parts: &[&str]) -> String {
    let parts: Vec<_> = parts.iter().filter(|p| !p.is_empty()).copied().collect();
    parts.join("/")
}

/// The path of everything that the cluster of `config` stores.
pub(crate) fn cluster_dir(config: &SinkConfig) -> String {
    join_path(&[config.prefix.trim_matches('/'), &config.cluster])
}

/// The names of the objects of one partition.
#[derive(Clone, Debug)]
pub struct Layout {
    base: String,
}

impl Layout {
    /// The layout of the partition `config` names.
    pub fn new(config: &SinkConfig) -> Self {
        let partition = format!("p{}", config.partition);
        Self {
            base: join_path(&[&cluster_dir(config), &partition]),
        }
    }

    /// Object names within a storage epoch. Epoch zero uses the original partition layout.
    pub fn epoch(&self, epoch: u64) -> Self {
        if epoch == 0 {
            return self.clone();
        }
        Self {
            base: format!("{}/e{epoch:020}", self.base),
        }
    }

    fn reservation(&self) -> Path {
        Path::from(format!("{}/reserved", self.base))
    }

    pub(crate) async fn epochs(&self, store: &dyn ObjectStore) -> Result<Vec<u64>, SinkError> {
        let listing = store
            .list_with_delimiter(Some(&Path::from(self.base.clone())))
            .await
            .map_err(|e| store_error("listing epochs", e))?;
        let mut epochs = vec![0];
        for prefix in listing.common_prefixes {
            if let Some(number) = prefix.filename().and_then(|s| s.strip_prefix('e')) {
                if number.len() == 20 && number.bytes().all(|b| b.is_ascii_digit()) {
                    if let Ok(epoch @ 1..) = number.parse() {
                        epochs.push(epoch);
                    }
                }
            }
        }
        epochs.sort_unstable();
        Ok(epochs)
    }

    /// The directory of the log segments.
    pub fn segment_dir(&self) -> Path {
        Path::from(format!("{}/log", self.base))
    }

    /// The directory of the snapshots.
    pub fn snapshot_dir(&self) -> Path {
        Path::from(format!("{}/snap", self.base))
    }

    /// The object holding the entries `first..=last`.
    pub fn segment(&self, first: u64, last: u64) -> Path {
        Path::from(format!("{}/log/{first:020}-{last:020}.seg", self.base))
    }

    /// The object holding the snapshot at `lsn`.
    pub fn snapshot(&self, lsn: u64) -> Path {
        Path::from(format!("{}/snap/{lsn:020}.snap", self.base))
    }

    /// The `(first, last)` LSNs a segment object name says, if it is one.
    pub fn parse_segment(path: &Path) -> Option<(u64, u64)> {
        let name = path.filename()?.strip_suffix(".seg")?;
        let (first, last) = name.split_once('-')?;
        Some((first.parse().ok()?, last.parse().ok()?))
    }

    /// The LSN a snapshot object name says, if it is one.
    pub fn parse_snapshot(path: &Path) -> Option<u64> {
        path.filename()?.strip_suffix(".snap")?.parse().ok()
    }
}

// ------------------------------------------------------------------ segment format

const SEGMENT_MAGIC: &[u8; 5] = b"RQSG\x01";

/// Packs log entries into the bytes of a segment: the magic `RQSG` and version 1, then each
/// entry as a 4-byte little-endian length and its [`LogEntry::encode`] form (which has its own
/// CRC).
///
/// ```
/// use rations::db::{Config, Database};
/// use rations::schema::Schema;
/// use rations_server::sink::{decode_segment, encode_segment};
///
/// let db = Database::new(Config { log_enabled: true, ..Config::default() });
/// db.create_collection("items", Schema::new().numeric("n"))?;
/// let entries = db.log_from(1).expect("buffered");
/// let bytes = encode_segment(&entries);
/// assert_eq!(decode_segment(&bytes)?, entries);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub fn encode_segment(entries: &[LogEntry]) -> Vec<u8> {
    let mut out = SEGMENT_MAGIC.to_vec();
    for entry in entries {
        let encoded = entry.encode();
        // An entry is far below 4 GiB (a client message is capped at 64 MiB).
        let len = u32::try_from(encoded.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&encoded);
    }
    out
}

/// Reads the entries of a segment written by [`encode_segment`].
pub fn decode_segment(bytes: &[u8]) -> Result<Vec<LogEntry>, SinkError> {
    let mut rest = bytes
        .strip_prefix(SEGMENT_MAGIC.as_slice())
        .ok_or_else(|| SinkError("not a segment (bad magic or version)".to_owned()))?;
    let mut entries = Vec::new();
    while !rest.is_empty() {
        let (len, tail) = rest
            .split_first_chunk::<4>()
            .ok_or_else(|| SinkError("segment ends inside an entry length".to_owned()))?;
        let len = u32::from_le_bytes(*len) as usize;
        if tail.len() < len {
            return Err(SinkError("segment ends inside an entry".to_owned()));
        }
        let (entry, tail) = tail.split_at(len);
        entries.push(LogEntry::decode(entry).map_err(|e| store_error("damaged entry", e))?);
        rest = tail;
    }
    Ok(entries)
}

// ------------------------------------------------------------------ retention

/// What retention deletes: given the LSNs of all snapshots and the
/// `(first, last)` of all segments, keep the newest `kept` snapshots and every segment that
/// ends after the oldest kept snapshot; everything older goes. Returns the snapshot LSNs and
/// the segments to delete.
pub fn plan_retention(
    snapshots: &[u64],
    segments: &[(u64, u64)],
    kept: usize,
) -> (Vec<u64>, Vec<(u64, u64)>) {
    let kept = kept.max(1);
    let mut sorted: Vec<u64> = snapshots.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    if sorted.len() <= kept {
        return (Vec::new(), Vec::new());
    }
    let oldest_kept = sorted[sorted.len() - kept];
    let old_snapshots = sorted.into_iter().filter(|&l| l < oldest_kept).collect();
    let old_segments = segments
        .iter()
        .copied()
        .filter(|&(_, last)| last <= oldest_kept)
        .collect();
    (old_snapshots, old_segments)
}

/// Lists the snapshots and segments in the store.
pub(crate) async fn list_objects(
    store: &dyn ObjectStore,
    layout: &Layout,
) -> Result<(Vec<u64>, Vec<(u64, u64)>), SinkError> {
    let snaps = store
        .list(Some(&layout.snapshot_dir()))
        .try_collect::<Vec<_>>()
        .await
        .map_err(|e| store_error("listing snapshots", e))?;
    let segs = store
        .list(Some(&layout.segment_dir()))
        .try_collect::<Vec<_>>()
        .await
        .map_err(|e| store_error("listing segments", e))?;
    let snapshots = snaps
        .iter()
        .filter_map(|m| Layout::parse_snapshot(&m.location))
        .collect();
    let segments = segs
        .iter()
        .filter_map(|m| Layout::parse_segment(&m.location))
        .collect();
    Ok((snapshots, segments))
}

/// Applies retention to the store: deletes the objects [`plan_retention`] names.
pub async fn apply_retention(
    store: &dyn ObjectStore,
    layout: &Layout,
    kept: usize,
) -> Result<(), SinkError> {
    let (snapshots, segments) = list_objects(store, layout).await?;
    let (old_snapshots, old_segments) = plan_retention(&snapshots, &segments, kept);
    for lsn in old_snapshots {
        store
            .delete(&layout.snapshot(lsn))
            .await
            .map_err(|e| store_error("deleting a snapshot", e))?;
    }
    for (first, last) in old_segments {
        store
            .delete(&layout.segment(first, last))
            .await
            .map_err(|e| store_error("deleting a segment", e))?;
    }
    Ok(())
}

// ------------------------------------------------------------------ status

/// What the sink reports (`ClusterStatus`).
#[derive(Debug, Default)]
pub(crate) struct SinkStatus {
    /// Everything up to this LSN is in the store and restorable (0: nothing yet). While a
    /// snapshot that covers a log rollover uploads, the segments already after it are not
    /// counted: they follow a hole until that snapshot is in.
    pub(crate) last_uploaded_lsn: AtomicU64,
    /// How many uploads failed so far.
    pub(crate) errors: AtomicU64,
    /// The latest failure, empty if none.
    pub(crate) last_error: Mutex<String>,
    /// The slot table that the store has, as far as this node knows.
    pub(crate) saved: Mutex<Option<SavedTable>>,
    /// Whether this node has a sink.
    on: AtomicBool,
    /// The term whose baseline is in the store: `last_uploaded_lsn` is about its log.
    term: AtomicU64,
    /// Entries up to this LSN are uploaded without waiting for a full segment.
    wanted: AtomicU64,
    /// The last answer of [`restorable`](Self::restorable) while the slot table was saved.
    restorable: AtomicU64,
}

impl SinkStatus {
    /// Whether this node ships its log to S3 when it leads.
    pub(crate) fn is_on(&self) -> bool {
        self.on.load(Ordering::Acquire)
    }

    /// Up to which LSN a restore would find everything, given whether the store has the slot table
    /// by which it is found.
    pub(crate) fn restorable(&self, table_is_saved: bool) -> u64 {
        let stored = self.last_uploaded_lsn.load(Ordering::Acquire);
        if table_is_saved {
            self.restorable.store(stored, Ordering::Release);
            return stored;
        }
        self.restorable.load(Ordering::Acquire).min(stored)
    }

    /// Up to which LSN of the log of `term` the store has everything.
    pub(crate) fn stored(&self, term: u64) -> u64 {
        match self.term.load(Ordering::Acquire) == term {
            true => self.last_uploaded_lsn.load(Ordering::Acquire),
            false => 0,
        }
    }

    /// Has the entries up to `lsn` uploaded as soon as possible.
    pub(crate) fn want(&self, lsn: u64) {
        self.wanted.fetch_max(lsn, Ordering::AcqRel);
    }

    fn fail(&self, error: &SinkError) {
        self.errors.fetch_add(1, Ordering::Relaxed);
        *self.last_error.lock() = error.to_string();
    }
}

/// Waits until the store has everything that this master wrote up to `lsn`; `false` if it has not
/// by `deadline`.
pub(crate) async fn stored_up_to(node: &Node, lsn: u64, deadline: Instant) -> bool {
    let term = node.term();
    node.sink.want(lsn);
    while node.sink.stored(term) < lsn {
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    true
}

// ------------------------------------------------------------------ the task

const BACKOFF_START: Duration = Duration::from_millis(100);
const BACKOFF_MAX: Duration = Duration::from_secs(5);

/// The sink's state while this node leads in one term.
struct Active {
    epoch: u64,
    retention_due: bool,
    term: u64,
    /// The first LSN not yet uploaded, or zero while the baseline PUT is pending.
    next: u64,
    /// When entries last waited for nothing or were cut into a segment.
    last_cut: Instant,
    last_snapshot: Instant,
    last_snapshot_lsn: u64,
}

/// Runs the sink of `node` for as long as the future runs: while the node leads, it uploads
/// log segments and snapshots to `store` as [`SinkConfig`] says and applies retention.
/// Failures are retried (with a growing wait) and reported in `ClusterStatus`; writes are
/// never waited for. On a node that is not the master it does nothing.
///
/// With a slot table that can change ([`Router::with_store`](crate::Router::with_store)) the store
/// gets that too ([`saved_table`](crate::saved_table)), and slots change owner only once the store
/// has their records under the new one. This counts from the call on, before the future runs.
pub fn run_sink(
    node: Arc<Node>,
    store: Arc<dyn ObjectStore>,
    config: SinkConfig,
) -> impl Future<Output = ()> + Send {
    node.sink.on.store(true, Ordering::Release);
    async move {
        let archive = TableArchive::new(Arc::clone(&store), &config);
        tokio::join!(ship(&node, store, config), keep_saved(&node, &archive));
    }
}

/// Uploads what `node` writes while it leads.
async fn ship(node: &Arc<Node>, store: Arc<dyn ObjectStore>, config: SinkConfig) {
    let layout = Layout::new(&config);
    let tick = tick(&config);
    let mut active: Option<Active> = None;
    let mut backoff = BACKOFF_START;
    loop {
        if !node.is_leading() {
            active = None;
            // Nothing this node holds is known to be in the store any more.
            node.sink.last_uploaded_lsn.store(0, Ordering::Release);
            tokio::time::sleep(tick).await;
            continue;
        }
        match step(node, store.as_ref(), &layout, &config, &mut active).await {
            Ok(()) => {
                backoff = BACKOFF_START;
                tokio::time::sleep(tick).await;
            }
            Err(e) => {
                report(node, &e);
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(BACKOFF_MAX);
            }
        }
    }
}

/// How often the sink looks for due segments: every `segment_interval`, but at least every
/// 100 ms and at most every 1 ms.
fn tick(config: &SinkConfig) -> Duration {
    config
        .segment_interval
        .clamp(Duration::from_millis(1), Duration::from_millis(100))
}

/// One pass: activate on a new term, upload due segments, a due snapshot, retention.
async fn step(
    node: &Arc<Node>,
    store: &dyn ObjectStore,
    layout: &Layout,
    config: &SinkConfig,
    active: &mut Option<Active>,
) -> Result<(), SinkError> {
    let term = node.term();
    if active.as_ref().is_none_or(|state| state.term != term) {
        *active = Some(reserve_epoch(node, store, layout, term).await?);
    }
    let Some(state) = active else {
        return Ok(());
    };
    let current = layout.epoch(state.epoch);
    if state.next == 0 {
        // Keep the reservation across transient baseline PUT failures.
        let lsn = upload_snapshot(node, store, &current, term, None).await?;
        state.next = lsn + 1;
        state.last_snapshot_lsn = lsn;
        state.last_snapshot = Instant::now();
        node.sink.term.store(term, Ordering::Release);
    }
    if upload_segments(node, store, &current, config, state, true).await? == Shipped::LogRolledOver
    {
        cover_gap(node, store, &current, config, state).await?;
    }
    let latest = node.db.latest_lsn();
    if state.last_snapshot.elapsed() >= config.snapshot_interval
        && latest != state.last_snapshot_lsn
    {
        let lsn = snapshot_while_shipping(node, store, &current, config, state, false).await?;
        state.last_snapshot = Instant::now();
        state.last_snapshot_lsn = lsn;
        state.retention_due = true;
    }
    // A snapshot can reach the store before the segments up to it. Until then too few snapshots
    // can look usable, and an idle partition would never ask again.
    if state.retention_due && state.next > state.last_snapshot_lsn {
        retain_epochs(node, store, layout, state, config.snapshots_kept.max(1)).await?;
        state.retention_due = false;
    }
    Ok(())
}

/// Reserve a unique epoch even if two leaders' store requests overlap.
async fn reserve_epoch(
    node: &Arc<Node>,
    store: &dyn ObjectStore,
    root: &Layout,
    term: u64,
) -> Result<Active, SinkError> {
    node.sink.last_uploaded_lsn.store(0, Ordering::Release);
    // The log may have been numbered afresh since.
    node.sink.wanted.store(0, Ordering::Release);
    node.sink.restorable.store(0, Ordering::Release);
    let epochs = root.epochs(store).await?;
    let epoch = epochs
        .last()
        .copied()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| SinkError("storage epoch exhausted".into()))?;
    let layout = root.epoch(epoch);
    ensure_leading(node, term)?;
    store
        .put_opts(
            &layout.reservation(),
            PutPayload::default(),
            object_store::PutMode::Create.into(),
        )
        .await
        .map_err(|e| store_error("reserving storage epoch", e))?;
    Ok(Active {
        epoch,
        retention_due: true,
        term,
        next: 0,
        last_cut: Instant::now(),
        last_snapshot: Instant::now(),
        last_snapshot_lsn: 0,
    })
}

/// Validate the retained restore points before retiring any fallback history.
async fn retain_epochs(
    node: &Node,
    store: &dyn ObjectStore,
    root: &Layout,
    state: &Active,
    kept: usize,
) -> Result<(), SinkError> {
    let current = root.epoch(state.epoch);
    let (mut snaps, mut segments) = list_objects(store, &current).await?;
    snaps.sort_unstable_by(|a, b| b.cmp(a));
    segments.sort_unstable();
    if snaps.len() < kept {
        return Ok(());
    }
    let tip = snaps[0].max(segments.iter().map(|s| s.1).max().unwrap_or(0));
    let mut usable = 0;
    let mut retain_count = 0;
    for &lsn in &snaps {
        retain_count += 1;
        if crate::restore::reaches_tip(node, store, &current, &segments, lsn, tip).await? {
            usable += 1;
            if usable == kept {
                break;
            }
        }
    }
    if usable < kept {
        return Ok(());
    }
    ensure_leading(node, state.term)?;
    apply_retention(store, &current, retain_count).await?;
    for epoch in root
        .epochs(store)
        .await?
        .into_iter()
        .take_while(|&n| n < state.epoch)
    {
        let old = root.epoch(epoch);
        let (snaps, segments) = list_objects(store, &old).await?;
        let mut paths: Vec<_> = snaps.into_iter().map(|lsn| old.snapshot(lsn)).collect();
        paths.extend(segments.into_iter().map(|(a, b)| old.segment(a, b)));
        if epoch != 0 {
            paths.push(old.reservation());
        }
        for path in paths {
            ensure_leading(node, state.term)?;
            store
                .delete(&path)
                .await
                .map_err(|e| store_error("retiring old epoch", e))?;
        }
    }
    Ok(())
}

/// Fails unless this node still leads in `term`: a master that lost its lease must not write
/// to the store (a new master may be writing the same names).
fn ensure_leading(node: &Node, term: u64) -> Result<(), SinkError> {
    if node.is_leading() && node.term() == term {
        Ok(())
    } else {
        Err(SinkError(
            "this node no longer leads; upload abandoned".to_owned(),
        ))
    }
}

// S3 requires all non-final parts to be at least 5 MiB.
const SNAPSHOT_PART_BYTES: usize = 8 << 20;

struct SnapshotPart {
    data: Vec<u8>,
    uploaded: oneshot::Sender<()>,
}

/// Blocking side of the upload. Wait for the consumer before allocating another part.
struct SnapshotWriter {
    parts: mpsc::Sender<SnapshotPart>,
    buffer: Vec<u8>,
}

impl SnapshotWriter {
    fn send_part(&mut self) -> io::Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }
        let (uploaded, receipt) = oneshot::channel();
        self.parts
            .blocking_send(SnapshotPart {
                data: std::mem::take(&mut self.buffer),
                uploaded,
            })
            .map_err(|_| io::ErrorKind::BrokenPipe)?;
        receipt
            .blocking_recv()
            .map_err(|_| io::ErrorKind::BrokenPipe.into())
    }
}

impl Write for SnapshotWriter {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        if self.buffer.capacity() == 0 && !input.is_empty() {
            self.buffer.reserve_exact(SNAPSHOT_PART_BYTES);
        }
        let len = input.len().min(SNAPSHOT_PART_BYTES - self.buffer.len());
        self.buffer.extend_from_slice(&input[..len]);
        if self.buffer.len() == SNAPSHOT_PART_BYTES {
            self.send_part()?;
        }
        Ok(len)
    }

    fn flush(&mut self) -> io::Result<()> {
        // Only the final part may be short. Finalize explicitly after snapshot_to succeeds.
        Ok(())
    }
}

/// Streams a snapshot into a single atomic multipart upload. A failed part causes the
/// sink to retry the snapshot in a fresh upload, preserving the order of its parts.
///
/// `started`, if given, receives the snapshot's LSN as soon as it is read, before any byte is
/// uploaded, so a caller can ship the segments after it meanwhile (T064).
async fn upload_snapshot(
    node: &Arc<Node>,
    store: &dyn ObjectStore,
    layout: &Layout,
    term: u64,
    started: Option<&watch::Sender<u64>>,
) -> Result<u64, SinkError> {
    let lsn = loop {
        ensure_leading(node, term)?;
        // While an index is being altered the snapshot is from before that. If the log lacks what
        // follows, it would leave a gap: wait for the end.
        let lsn = node.db.snapshot_lsn();
        if lsn == node.db.latest_lsn() || node.db.log_range(lsn + 1, 0).is_some() {
            break lsn;
        }
        tokio::time::sleep(BACKOFF_START).await;
    };
    if let Some(started) = started {
        started.send_replace(lsn);
    }
    let upload = store
        .put_multipart(&layout.snapshot(lsn))
        .await
        .map_err(|e| store_error("starting snapshot upload", e))?;
    // Cancellation drops the guard too. S3 retains unfinished parts until explicitly aborted.
    let mut upload = scopeguard::guard(upload, |mut upload| {
        tokio::spawn(async move {
            if let Err(error) = upload.abort().await {
                eprintln!("rations-server: aborting snapshot upload: {error}");
            }
        });
    });
    let (parts, mut incoming) = mpsc::channel(1);
    let worker = Arc::clone(node);
    let producer = tokio::task::spawn_blocking(move || {
        let mut writer = SnapshotWriter {
            parts,
            buffer: Vec::new(),
        };
        worker
            .db
            .snapshot_to(&mut writer)
            .map_err(|e| store_error("taking a snapshot", e))?;
        writer
            .send_part()
            .map_err(|e| store_error("sending final snapshot part", e))
    });
    while let Some(part) = incoming.recv().await {
        ensure_leading(node, term)?;
        upload
            .put_part(part.data.into())
            .await
            .map_err(|e| store_error("uploading snapshot part", e))?;
        let _ = part.uploaded.send(());
    }
    producer
        .await
        .map_err(|e| store_error("snapshot task", e))??;
    ensure_leading(node, term)?;
    upload
        .complete()
        .await
        .map_err(|e| store_error("completing snapshot upload", e))?;
    drop(scopeguard::ScopeGuard::into_inner(upload));
    node.sink.last_uploaded_lsn.fetch_max(lsn, Ordering::AcqRel);
    Ok(lsn)
}

/// Reports a sink failure: on stderr and in `ClusterStatus`.
pub(crate) fn report(node: &Node, error: &SinkError) {
    eprintln!("rations-server: sink: {error}");
    node.sink.fail(error);
}

/// Uploads a snapshot that covers the entries the write log dropped before they were
/// uploaded. Segments after the snapshot's LSN ship while it uploads (T064).
///
/// Segments shipped meanwhile may outlive a snapshot that never completes (the lead is lost,
/// the process dies): they then follow a hole. Restore and retention cope: `read_chain` stops
/// at a hole and skips or trims segments a snapshot already holds, so such segments are never
/// replayed after an older snapshot, and `reaches_tip` finds no usable older snapshot to count.
/// (Read from the code; no test exercises an aborted gap snapshot or a second rollover
/// during one.)
async fn cover_gap(
    node: &Arc<Node>,
    store: &dyn ObjectStore,
    layout: &Layout,
    config: &SinkConfig,
    state: &mut Active,
) -> Result<(), SinkError> {
    let lsn = snapshot_while_shipping(node, store, layout, config, state, true).await?;
    state.retention_due = true;
    state.last_snapshot = Instant::now();
    state.last_snapshot_lsn = lsn;
    node.sink.fail(&SinkError(
        "the write log rolled over before it was uploaded; a snapshot covers the gap".to_owned(),
    ));
    Ok(())
}

/// The snapshot upload `snapshot_while_shipping` is waiting for.
type Attempt<'a> = Pin<Box<dyn Future<Output = Result<u64, SinkError>> + Send + 'a>>;

/// Uploads a snapshot while it keeps cutting and uploading log segments (T063):
/// however long the snapshot takes, entries still reach the store within about
/// `segment_interval` plus upload time. Both run in this task, polled
/// together.
///
/// * A failed segment upload is reported and retried after a growing wait; a failed
///   snapshot is reported and retried after a growing wait too, while segments keep going.
/// * Losing the lead ends both at once with an error.
/// * With `gap` (the snapshot covers a log rollover, T064) the segments before the
///   snapshot's LSN are not uploadable, so the loop first waits for the LSN the snapshot
///   reads when it starts, then ships the segments after it while the snapshot uploads.
///   If the snapshot fails and is retried at a newer LSN, the segments in between are
///   redundant, not wrong: restore skips entries a shard already holds.
/// * Without `gap`, if the write log rolls over, segments pause until the snapshot is done
///   (and the rollover is reported). The snapshot covers every entry up to its LSN, so
///   segments then continue after it; if the log dropped entries after that LSN too,
///   `step` covers that gap with another snapshot ([`cover_gap`]).
/// * Once the snapshot is in, the segment loop is stopped between uploads, never inside
///   one, so `state` always matches the store.
///
/// Retention runs only after the call, so it never counts a snapshot that is not complete.
async fn snapshot_while_shipping(
    node: &Arc<Node>,
    store: &dyn ObjectStore,
    layout: &Layout,
    config: &SinkConfig,
    state: &mut Active,
    gap: bool,
) -> Result<u64, SinkError> {
    let term = state.term;
    let tick = tick(config);
    let stop = Notify::new();
    let (started, mut snapshot_lsn) = watch::channel(0u64);
    // The segment loop borrows `state`; it ends with this block.
    let (lsn, rolled_over) = {
        // Ends with whether the log rolled over, once stopped; or early with an error.
        let shipping = async {
            let mut wait = tick;
            if gap {
                // Nothing before the snapshot's LSN can be uploaded; start right after it.
                let from = tokio::select! {
                    changed = snapshot_lsn.wait_for(|&lsn| lsn > 0) => match changed {
                        Ok(lsn) => *lsn + 1,
                        Err(_) => return Ok(false),
                    },
                    () = stop.notified() => return Ok(false),
                };
                state.next = state.next.max(from);
                state.last_cut = Instant::now();
            }
            loop {
                tokio::select! {
                    () = tokio::time::sleep(wait) => {}
                    () = stop.notified() => return Ok(false),
                }
                ensure_leading(node, term)?;
                match upload_segments(node, store, layout, config, &mut *state, !gap).await {
                    Ok(Shipped::UpToDate) => wait = tick,
                    Ok(Shipped::LogRolledOver) => {
                        let what = if gap {
                            "the write log rolled over again during the gap snapshot; segments \
                             wait for it, and another snapshot may follow"
                        } else {
                            "the write log rolled over before it was uploaded; the snapshot \
                             in progress covers the gap"
                        };
                        report(node, &SinkError(what.to_owned()));
                        stop.notified().await;
                        return Ok(true);
                    }
                    Err(e) => {
                        report(node, &e);
                        ensure_leading(node, term)?;
                        wait = (wait * 2).clamp(BACKOFF_START, BACKOFF_MAX);
                    }
                }
            }
        };
        tokio::pin!(shipping);
        let mut attempt: Attempt<'_> =
            Box::pin(upload_snapshot(node, store, layout, term, Some(&started)));
        let mut backoff = BACKOFF_START;
        let lsn = loop {
            tokio::select! {
                result = &mut attempt => match result {
                    Ok(lsn) => break lsn,
                    Err(e) => {
                        report(node, &e);
                        ensure_leading(node, term)?;
                        let wait = backoff;
                        backoff = (backoff * 2).min(BACKOFF_MAX);
                        let started = &started;
                        attempt = Box::pin(async move {
                            tokio::time::sleep(wait).await;
                            upload_snapshot(node, store, layout, term, Some(started)).await
                        });
                    }
                },
                // Ends early only with an error: otherwise it waits to be stopped.
                result = &mut shipping => {
                    result?;
                    return Err(SinkError("segment shipping stopped early".to_owned()));
                }
            }
        };
        stop.notify_one();
        (lsn, shipping.await?)
    };
    if (rolled_over || gap) && state.next <= lsn {
        // The snapshot holds every entry up to `lsn`, the ones the log dropped included.
        // Only after a rollover or for a gap snapshot: otherwise every entry still goes into
        // a segment, so older snapshots keep reaching the tip.
        state.next = lsn + 1;
    }
    if gap {
        // Segments shipped meanwhile follow this snapshot with no hole: publish them now.
        node.sink
            .last_uploaded_lsn
            .fetch_max(state.next.saturating_sub(1), Ordering::AcqRel);
    }
    Ok(lsn)
}

/// What [`upload_segments`] found.
#[derive(Debug, PartialEq, Eq)]
enum Shipped {
    /// Every due segment is uploaded.
    UpToDate,
    /// The write log dropped entries after `state.next` before they were uploaded: a
    /// segment would leave a gap, so only a new snapshot can cover it ([`cover_gap`]).
    LogRolledOver,
}

/// Uploads the log after `state.next` in segments, as far as they are due.
async fn upload_segments(
    node: &Arc<Node>,
    store: &dyn ObjectStore,
    layout: &Layout,
    config: &SinkConfig,
    state: &mut Active,
    publish: bool,
) -> Result<Shipped, SinkError> {
    loop {
        let from = state.next;
        let waiting = node.db.latest_lsn().saturating_add(1).saturating_sub(from);
        if waiting == 0 {
            state.last_cut = Instant::now();
            return Ok(Shipped::UpToDate);
        }
        // Looking at the entries costs a copy: do it only when a segment may be due, by
        // time or (at 16 bytes an entry at least) by size.
        let wanted = node.sink.wanted.load(Ordering::Acquire) >= from;
        let due_by_time = wanted || state.last_cut.elapsed() >= config.segment_interval;
        let may_be_full = waiting.saturating_mul(16) >= config.segment_bytes as u64;
        if !due_by_time && !may_be_full {
            return Ok(Shipped::UpToDate);
        }
        let worker = Arc::clone(node);
        let pending = tokio::task::spawn_blocking(move || worker.db.log_from(from))
            .await
            .map_err(|e| store_error("log task", e))?;
        let Some(entries) = pending else {
            return Ok(Shipped::LogRolledOver);
        };
        if entries.is_empty() {
            state.last_cut = Instant::now();
            return Ok(Shipped::UpToDate);
        }
        // Gather one segment: up to `segment_bytes`, at least one entry.
        let mut size = 0usize;
        let mut count = 0usize;
        for entry in &entries {
            size += entry.encode().len();
            count += 1;
            if size >= config.segment_bytes {
                break;
            }
        }
        let full = size >= config.segment_bytes;
        if !full && !wanted && state.last_cut.elapsed() < config.segment_interval {
            return Ok(Shipped::UpToDate);
        }
        let chunk = &entries[..count];
        ensure_leading(node, state.term)?;
        let first = chunk.first().map_or(from, |e| e.lsn);
        let last = chunk.last().map_or(from, |e| e.lsn);
        store
            .put(
                &layout.segment(first, last),
                PutPayload::from(encode_segment(chunk)),
            )
            .await
            .map_err(|e| store_error("uploading a segment", e))?;
        state.next = last + 1;
        state.last_cut = Instant::now();
        if publish {
            node.sink
                .last_uploaded_lsn
                .fetch_max(last, Ordering::AcqRel);
        }
        if count == entries.len() {
            return Ok(Shipped::UpToDate);
        }
    }
}

// ------------------------------------------------------------------ S3

/// An S3 (or S3-compatible, like MinIO) store for `bucket`. Credentials come from the
/// environment the usual way (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
/// `AWS_SESSION_TOKEN`, or the web identity of an IAM role for service accounts). With an
/// `endpoint` requests use path-style addressing, and plain `http://` is allowed (MinIO).
///
/// Call [`crate::install_crypto_provider`] once before this (the binary does): the HTTP
/// client panics without a process-wide rustls provider.
pub fn s3_store(
    bucket: &str,
    region: Option<&str>,
    endpoint: Option<&str>,
) -> Result<Arc<dyn ObjectStore>, SinkError> {
    let mut builder = object_store::aws::AmazonS3Builder::from_env().with_bucket_name(bucket);
    if let Some(region) = region {
        builder = builder.with_region(region);
    }
    if let Some(endpoint) = endpoint {
        builder = builder
            .with_endpoint(endpoint)
            .with_allow_http(endpoint.starts_with("http://"))
            .with_virtual_hosted_style_request(false);
    }
    let store = builder.build().map_err(|e| store_error("S3 settings", e))?;
    Ok(Arc::new(store))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rations::db::{Config, Database};
    use rations::schema::Schema;

    #[test]
    fn names_sort_in_lsn_order_and_parse_back() {
        let layout = Layout::new(&SinkConfig {
            prefix: "/pre/".into(),
            cluster: "c".into(),
            partition: 3,
            ..SinkConfig::default()
        });
        let seg = layout.segment(7, 12);
        assert_eq!(
            seg.as_ref(),
            "pre/c/p3/log/00000000000000000007-00000000000000000012.seg"
        );
        assert_eq!(Layout::parse_segment(&seg), Some((7, 12)));
        let snap = layout.snapshot(42);
        assert_eq!(snap.as_ref(), "pre/c/p3/snap/00000000000000000042.snap");
        assert_eq!(Layout::parse_snapshot(&snap), Some(42));
        assert!(layout.segment(9, 10) < layout.segment(10, 11));
        assert!(Layout::parse_snapshot(&seg).is_none());
        // No prefix: the cluster is the first level.
        let bare = Layout::new(&SinkConfig::default());
        assert_eq!(
            bare.snapshot(1).as_ref(),
            "rations/p0/snap/00000000000000000001.snap"
        );
    }

    #[tokio::test]
    async fn snapshot_writer_waits_for_receipt_before_buffering_more() {
        let (parts, mut incoming) = mpsc::channel(1);
        let producer = tokio::task::spawn_blocking(move || {
            let mut writer = SnapshotWriter {
                parts,
                buffer: Vec::new(),
            };
            let input = vec![1; SNAPSHOT_PART_BYTES + 1];
            let consumed = writer.write(&input).unwrap();
            assert_eq!(consumed, SNAPSHOT_PART_BYTES);
            assert_eq!(writer.buffer.capacity(), 0);
        });
        let part = incoming.recv().await.unwrap();
        assert_eq!(part.data.len(), SNAPSHOT_PART_BYTES);
        assert!(!producer.is_finished());
        drop(part.data);
        part.uploaded.send(()).unwrap();
        producer.await.unwrap();
    }

    /// The same node leads again: what the store had of its older term says nothing about this one.
    #[tokio::test]
    async fn a_new_term_counts_nothing_as_uploaded_until_the_table_is_saved() {
        use crate::election::Holder;
        use crate::slots::SlotTable;
        use crate::{MemorySlotStore, Router, RouterConfig};

        let pods = (0..2).map(|p| vec![format!("p{p}:1")]).collect();
        let table = SlotTable::first(pods).unwrap();
        let router = Router::new(RouterConfig::of_table(1, &table)).unwrap();
        let router = Arc::new(router.with_store(Arc::new(MemorySlotStore::default())));
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        db.create_collection("items", Schema::new()).unwrap();
        let node = Arc::new(Node::elected(db, "a").with_router(Arc::clone(&router)));
        node.sink.on.store(true, Ordering::Release);
        *node.sink.saved.lock() = Some(SavedTable::of(&table));
        let store = object_store::memory::InMemory::new();
        let config = SinkConfig::default();
        let layout = Layout::new(&config);
        let mut active = None;
        let lead = |term| {
            let until = Instant::now() + Duration::from_secs(3600);
            node.promote(&Holder::new("a", "p1:1"), term, until, None, false, false)
        };

        assert!(lead(1));
        step(&node, &store, &layout, &config, &mut active)
            .await
            .unwrap();
        let uploaded = node.db.latest_lsn();
        assert!(uploaded > 0);
        assert_eq!(node.last_uploaded_lsn(), uploaded);

        // This partition gets a slot, and the store does not have that table yet.
        router
            .set_table(table.with_moved(&[0], 1).unwrap())
            .unwrap();
        assert_eq!(node.last_uploaded_lsn(), uploaded);
        assert!(lead(2));
        step(&node, &store, &layout, &config, &mut active)
            .await
            .unwrap();
        assert_eq!(node.sink.stored(2), uploaded);
        assert_eq!(node.last_uploaded_lsn(), 0);
        *node.sink.saved.lock() = Some(SavedTable::of(&router.table()));
        assert_eq!(node.last_uploaded_lsn(), uploaded);
    }

    #[tokio::test]
    async fn retention_requires_loadable_snapshots_with_unbroken_replay_to_tip() {
        let store = object_store::memory::InMemory::new();
        let node = Arc::new(Node::new(
            Database::new(Config {
                log_enabled: true,
                ..Config::default()
            }),
            "master",
        ));
        let root = Layout::new(&SinkConfig::default());
        let legacy = root.snapshot(42);
        store
            .put(&legacy, PutPayload::from_static(b"old history"))
            .await
            .unwrap();
        let term = node.term();
        let state = reserve_epoch(&node, &store, &root, term).await.unwrap();
        let current = root.epoch(state.epoch);
        upload_snapshot(&node, &store, &current, term, None)
            .await
            .unwrap();
        node.db.create_collection("items", Schema::new()).unwrap();
        let tip = upload_snapshot(&node, &store, &current, term, None)
            .await
            .unwrap();
        assert_eq!(tip, 1);

        // The baseline at zero cannot reach the later snapshot across the missing entry.
        retain_epochs(&node, &store, &root, &state, 2)
            .await
            .unwrap();
        assert!(store.head(&legacy).await.is_ok());
        let entries = node.db.log_from(1).unwrap();
        store
            .put(&current.segment(1, 1), encode_segment(&entries).into())
            .await
            .unwrap();
        let baseline = current.snapshot(0);
        let valid = store.get(&baseline).await.unwrap().bytes().await.unwrap();
        store
            .put(&baseline, PutPayload::from_static(b"damaged"))
            .await
            .unwrap();
        retain_epochs(&node, &store, &root, &state, 2)
            .await
            .unwrap();
        assert!(store.head(&legacy).await.is_ok());
        store.put(&baseline, valid.into()).await.unwrap();
        retain_epochs(&node, &store, &root, &state, 2)
            .await
            .unwrap();
        assert!(matches!(
            store.head(&legacy).await,
            Err(object_store::Error::NotFound { .. })
        ));
        assert!(store.head(&current.snapshot(tip)).await.is_ok());
    }

    #[test]
    fn segments_round_trip_and_damage_is_detected() {
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        let items = db
            .create_collection("items", Schema::new().numeric("n"))
            .unwrap();
        items.insert("a", &[("n", b"1")]).unwrap();
        let entries = db.log_from(1).unwrap();
        let bytes = encode_segment(&entries);
        assert_eq!(decode_segment(&bytes).unwrap(), entries);
        assert_eq!(decode_segment(SEGMENT_MAGIC).unwrap(), Vec::new());
        assert!(decode_segment(b"nope").is_err());
        assert!(decode_segment(&bytes[..bytes.len() - 1]).is_err());
        let mut flipped = bytes.clone();
        let last = flipped.len() - 1;
        flipped[last] ^= 0xff;
        assert!(decode_segment(&flipped).is_err());
    }

    #[test]
    fn retention_keeps_the_newest_snapshots_and_what_follows_the_oldest() {
        let snaps = [10, 20, 30, 40];
        let segs = [(1, 10), (11, 25), (26, 40), (41, 50)];
        let (old_snaps, old_segs) = plan_retention(&snaps, &segs, 2);
        // The oldest kept is 30: snapshots 10 and 20 go; segments ending at or before 30 go;
        // the one straddling 30 and the later one stay.
        assert_eq!(old_snaps, vec![10, 20]);
        assert_eq!(old_segs, vec![(1, 10), (11, 25)]);
        // Fewer snapshots than kept: nothing is deleted.
        assert_eq!(plan_retention(&[5], &segs, 3), (vec![], vec![]));
        // A segment ending exactly at the oldest kept snapshot is older than it.
        let (_, gone) = plan_retention(&[10, 20], &[(1, 10), (11, 20)], 1);
        assert_eq!(gone, vec![(1, 10), (11, 20)]);
    }
}
