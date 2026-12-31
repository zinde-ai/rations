//! Restoring a partition from S3.
//!
//! When no pod of a partition has data, the pod that wins the lease loads the newest valid
//! snapshot from the store and replays every later log segment in order before it serves
//! anything; its replicas then full-sync from it. This module has the two halves:
//!
//! * [`restore_database`] reads the store and rebuilds a node's database: the newest
//!   snapshot that loads (a corrupt one is skipped, the previous one is used with the
//!   segments after it), then the segments that follow it, up to the first gap. What it
//!   found is a [`RestoreReport`]. Data with keys of other partitions, or with an index whose
//!   analyzer this build lacks, is not skipped but an error: it is intact, so nothing may replace it.
//! * [`run_restore`] is the task that drives a master through a restore: while the node is
//!   [restoring](Node::is_restoring) it calls [`restore_database`], records the new
//!   generation (reason `restore`, the last LSN recovered) in the lease and only then lets
//!   the node serve. Until then every request gets `UNAVAILABLE` and the health service
//!   reports `NOT_SERVING`.
//!
//! The log numbers of the node after a restore are its own: loading the snapshot and the
//! segments writes entries to its fresh log. [`RestoreReport::last_lsn`] is the number in
//! the store's history (what `ClusterStatus` shows as the last LSN recovered).

use std::fmt;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use object_store::{ObjectStore, ObjectStoreExt};
use rations::log::LogEntry;

use crate::election::{Holder, LeaderElector};
use crate::sink::{decode_segment, list_objects, Layout, SinkConfig, SinkError};
use crate::Node;

const POLL: Duration = Duration::from_millis(50);
const BACKOFF_START: Duration = Duration::from_millis(100);
const BACKOFF_MAX: Duration = Duration::from_secs(5);

/// Log entries the store does not hold: the restore stopped before them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Gap {
    /// The first LSN that is missing; everything before it was recovered.
    pub first_missing: u64,
    /// The first LSN of the next segment in the store, if there is one (the gap ends
    /// before it); `None` when there is no readable next segment.
    pub next_available: Option<u64>,
}

/// What a restore found in the store.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RestoreReport {
    /// `true` if data was loaded into the database; `false` if the store held nothing, or
    /// nothing that could be loaded.
    pub restored: bool,
    /// The LSN of the snapshot that was loaded; `None` if none was (the log alone, or
    /// nothing).
    pub snapshot_lsn: Option<u64>,
    /// The last LSN of the store's history that is in the database now (0 if nothing).
    pub last_lsn: u64,
    /// How many log entries were replayed after the snapshot.
    pub entries_replayed: u64,
    /// Snapshots that were skipped because they could not be loaded, newest first, with
    /// the reason.
    pub skipped_snapshots: Vec<(u64, String)>,
    /// Where the log after the snapshot stops being gapless, if it does.
    pub gap: Option<Gap>,
    /// Why replaying the log alone (no snapshot loaded) failed, if it was tried and failed.
    pub log_only_failure: Option<String>,
}

impl RestoreReport {
    /// A sentence for `ClusterStatus`: what the restore skipped or missed. Empty if it was
    /// clean (or the store was empty).
    pub fn note(&self) -> String {
        let mut parts = Vec::new();
        for (lsn, why) in &self.skipped_snapshots {
            parts.push(format!("snapshot {lsn} could not be loaded ({why})"));
        }
        if !self.restored && (!self.skipped_snapshots.is_empty() || self.log_only_failure.is_some())
        {
            parts.push("nothing in the store could be loaded; the partition starts empty".into());
        }
        if let Some(why) = &self.log_only_failure {
            parts.push(format!("the log from LSN 1 could not be replayed ({why})"));
        }
        if let Some(gap) = &self.gap {
            parts.push(match gap.next_available {
                Some(next) => format!(
                    "the log is missing entries {}..={}; recovered up to LSN {}",
                    gap.first_missing,
                    next.saturating_sub(1),
                    self.last_lsn
                ),
                None => format!(
                    "the log segment after LSN {} is missing or damaged; recovered up to LSN {}",
                    self.last_lsn, self.last_lsn
                ),
            });
        }
        parts.join("; ")
    }
}

impl fmt::Display for RestoreReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.restored {
            return write!(f, "nothing restored");
        }
        match self.snapshot_lsn {
            Some(lsn) => write!(f, "snapshot {lsn}")?,
            None => write!(f, "log only")?,
        }
        write!(
            f,
            " + {} entries, recovered up to LSN {}",
            self.entries_replayed, self.last_lsn
        )
    }
}

fn store_error(what: &str, e: impl fmt::Display) -> SinkError {
    SinkError(format!("{what}: {e}"))
}

/// The entries after a snapshot, read from the segments in order.
struct Chain {
    entries: Vec<LogEntry>,
    /// The first LSN not covered (the one after the last entry read).
    next: u64,
    gap: Option<Gap>,
}

/// Reads the segments from LSN `from` on, until the first gap. A store error is an error
/// (the caller retries); a segment that is gone or cannot be decoded ends the chain.
async fn read_chain(
    store: &dyn ObjectStore,
    layout: &Layout,
    segments: &[(u64, u64)],
    from: u64,
) -> Result<Chain, SinkError> {
    let mut chain = Chain {
        entries: Vec::new(),
        next: from,
        gap: None,
    };
    for (i, &(first, last)) in segments.iter().enumerate() {
        if last < chain.next {
            continue;
        }
        if first > chain.next {
            chain.gap = Some(Gap {
                first_missing: chain.next,
                next_available: Some(first),
            });
            break;
        }
        let bytes = match store.get(&layout.segment(first, last)).await {
            Ok(got) => got
                .bytes()
                .await
                .map_err(|e| store_error("reading a segment", e))?,
            // Deleted since the listing (retention): the chain stops here.
            Err(object_store::Error::NotFound { .. }) => {
                chain.gap = Some(Gap {
                    first_missing: chain.next,
                    next_available: segments.get(i + 1).map(|&(next_first, _)| next_first),
                });
                break;
            }
            Err(e) => return Err(store_error("reading a segment", e)),
        };
        let usable = decode_segment(&bytes).ok().filter(|entries| {
            // The name promises `first..=last`, gapless.
            entries.len() as u64 == last.saturating_sub(first) + 1
                && entries
                    .iter()
                    .zip(first..)
                    .all(|(entry, expected)| entry.lsn == expected)
        });
        let Some(entries) = usable else {
            chain.gap = Some(Gap {
                first_missing: chain.next,
                next_available: None,
            });
            break;
        };
        chain
            .entries
            .extend(entries.into_iter().filter(|e| e.lsn >= chain.next));
        chain.next = last + 1;
    }
    Ok(chain)
}

/// Rebuilds `node`'s database from the store: the newest snapshot that
/// loads and every segment after it, in order, up to the first gap.
///
/// A snapshot that cannot be loaded (corrupt, or its entries do not apply) is skipped and
/// the previous one is tried, with the segments after it; if none loads, the segments alone
/// are replayed when they start at LSN 1 in the legacy layout. Newer epochs require a
/// loadable baseline, so an interrupted baseline upload leaves the previous epoch available. A gap in the segments stops the replay and is
/// reported ([`RestoreReport::gap`]), not an error. The database must be empty; after a
/// failed attempt it is empty again.
///
/// Errors are failures to read the store, and intact data that this node cannot serve: with keys of
/// other partitions ([`SlotTable::check_keys`](crate::slots::SlotTable::check_keys)), or an index
/// whose analyzer this build lacks ([`rations::Error::MissingAnalyzer`]). Starting without it would let newer snapshots replace it. The caller retries.
pub async fn restore_database(
    node: &Arc<Node>,
    store: &dyn ObjectStore,
    layout: &Layout,
) -> Result<RestoreReport, SinkError> {
    restore_inner(node, store, layout, false).await
}

/// As [`restore_database`]; with `gated` the node must still be restoring (as a master of
/// its term) when the data is loaded, or nothing is.
async fn restore_inner(
    node: &Arc<Node>,
    store: &dyn ObjectStore,
    layout: &Layout,
    gated: bool,
) -> Result<RestoreReport, SinkError> {
    let mut skipped = Vec::new();
    for epoch in layout.epochs(store).await?.into_iter().rev() {
        let mut report =
            restore_epoch(node, store, &layout.epoch(epoch), gated, epoch == 0).await?;
        skipped.append(&mut report.skipped_snapshots);
        if report.restored || epoch == 0 {
            report.skipped_snapshots = skipped;
            return Ok(report);
        }
    }
    Ok(RestoreReport::default())
}

/// Whether the snapshot `lsn` and the segments after it load up to `tip`, on a database like that of
/// `node`.
pub(crate) async fn reaches_tip(
    node: &Node,
    store: &dyn ObjectStore,
    layout: &Layout,
    segments: &[(u64, u64)],
    lsn: u64,
    tip: u64,
) -> Result<bool, SinkError> {
    let chain = read_chain(store, layout, segments, lsn + 1).await?;
    if chain.gap.is_some() || chain.next - 1 != tip {
        return Ok(false);
    }
    let bytes = store
        .get(&layout.snapshot(lsn))
        .await
        .map_err(|e| store_error("validating snapshot", e))?
        .bytes()
        .await
        .map_err(|e| store_error("reading snapshot", e))?;
    let scratch = node.db.scratch();
    tokio::task::spawn_blocking(move || scratch.restore_bytes(&bytes, &chain.entries).is_ok())
        .await
        .map_err(|e| store_error("validating restore point", e))
}

async fn restore_epoch(
    node: &Arc<Node>,
    store: &dyn ObjectStore,
    layout: &Layout,
    gated: bool,
    allow_log_only: bool,
) -> Result<RestoreReport, SinkError> {
    let (mut snapshots, mut segments) = list_objects(store, layout).await?;
    snapshots.sort_unstable_by(|a, b| b.cmp(a));
    snapshots.dedup();
    segments.sort_unstable();
    segments.dedup();
    let mut report = RestoreReport::default();
    for &lsn in &snapshots {
        let bytes = match store.get(&layout.snapshot(lsn)).await {
            Ok(got) => got
                .bytes()
                .await
                .map_err(|e| store_error("reading a snapshot", e))?,
            Err(object_store::Error::NotFound { .. }) => {
                report
                    .skipped_snapshots
                    .push((lsn, "it is gone".to_owned()));
                continue;
            }
            Err(e) => return Err(store_error("reading a snapshot", e)),
        };
        let chain = read_chain(store, layout, &segments, lsn + 1).await?;
        let replayed = chain.entries.len() as u64;
        match load(node, Some(bytes), chain.entries, gated).await? {
            Ok(()) => {
                report.restored = true;
                report.snapshot_lsn = Some(lsn);
                report.last_lsn = lsn.max(chain.next - 1);
                report.entries_replayed = replayed;
                report.gap = chain.gap.or_else(|| {
                    // A later baseline can be the only evidence of a missing tail.
                    snapshots
                        .first()
                        .is_some_and(|&tip| tip >= chain.next)
                        .then_some(Gap {
                            first_missing: chain.next,
                            next_available: None,
                        })
                });
                return Ok(report);
            }
            Err(why) => report.skipped_snapshots.push((lsn, why)),
        }
    }
    // No snapshot loaded: the log alone is enough if it starts at the beginning.
    if allow_log_only && segments.first().is_some_and(|&(first, _)| first <= 1) {
        let chain = read_chain(store, layout, &segments, 1).await?;
        if !chain.entries.is_empty() {
            let replayed = chain.entries.len() as u64;
            match load(node, None::<Vec<u8>>, chain.entries, gated).await? {
                Ok(()) => {
                    report.restored = true;
                    report.last_lsn = chain.next - 1;
                    report.entries_replayed = replayed;
                    report.gap = chain.gap;
                    return Ok(report);
                }
                Err(why) => report.log_only_failure = Some(why),
            }
        }
    }
    Ok(report)
}

/// Loads a snapshot (or none) and entries into the node's database on the blocking pool.
/// The outer error is a failed task, a node that is no longer restoring or intact data that this
/// node cannot serve; the inner one is data that could not be loaded. The database is empty
/// again after a load that failed, or keeps the data it was to replace.
async fn load<B: AsRef<[u8]> + Send + 'static>(
    node: &Arc<Node>,
    snapshot: Option<B>,
    entries: Vec<LogEntry>,
    gated: bool,
) -> Result<Result<(), String>, SinkError> {
    let worker = Arc::clone(node);
    tokio::task::spawn_blocking(move || {
        // A role change waits for this guard, and nothing is loaded into a node that is
        // not restoring any more.
        let _guard = worker.apply_guard.lock();
        if gated && !worker.is_restoring() {
            return Err(SinkError("this node is no longer restoring".to_owned()));
        }
        let db = &worker.db;
        if gated && worker.replace_on_restore.load(Ordering::Acquire) {
            // The node holds data nobody may continue from (T050): the restore replaces it,
            // numbering its log afresh like a node that started empty. What the store holds
            // is tried on a scratch database first, so data that cannot be replaced by
            // anything loadable is kept.
            let scratch = db.scratch();
            if let Err(refusal) = fill(&worker, &scratch, snapshot.as_ref(), &entries) {
                return refusal.into_outcome();
            }
            drop(scratch);
            for name in db.list_collections() {
                if let Err(e) = db.drop_collection(&name) {
                    return Ok(Err(e.to_string()));
                }
            }
            db.forget_unfinished_alters(u64::MAX);
            db.reset_log(0);
        }
        if let Err(refusal) = fill(&worker, db, snapshot.as_ref(), &entries) {
            // Leave an empty database for the next attempt.
            for name in db.list_collections() {
                let _ = db.drop_collection(&name);
            }
            db.forget_unfinished_alters(u64::MAX);
            return refusal.into_outcome();
        }
        Ok(Ok(()))
    })
    .await
    .map_err(|e| store_error("restore task", e))?
}

/// Why data from the store was not taken.
enum Refusal {
    /// It does not load: older data may.
    Corrupt(String),
    /// It is intact but this node cannot serve it, as it holds keys of other partitions or an index
    /// whose analyzer this build lacks: nothing else may be used instead.
    Intact(String),
}

impl Refusal {
    /// The result of [`load`] for this refusal.
    fn into_outcome(self) -> Result<Result<(), String>, SinkError> {
        match self {
            Self::Corrupt(why) => Ok(Err(why)),
            Self::Intact(why) => Err(SinkError(why)),
        }
    }
}

/// Loads a snapshot (or none) and entries into `db`, and checks that the keys belong to the
/// partition of `node`.
fn fill<B: AsRef<[u8]>>(
    node: &Node,
    db: &rations::db::Database,
    snapshot: Option<&B>,
    entries: &[LogEntry],
) -> Result<(), Refusal> {
    // An entry can extend the expiry of a record that is due by now.
    // The lease is renewed meanwhile, which sets the time up to which due records are removed.
    let held = db.hold_due();
    let loaded = match snapshot {
        Some(bytes) => db.restore_bytes(bytes.as_ref(), entries),
        None => entries.iter().try_for_each(|entry| db.apply(entry)),
    };
    if std::ptr::eq(db, &node.db) {
        node.keep_due_of_copy();
    }
    drop(held);
    loaded.map_err(|e| match e {
        rations::Error::MissingAnalyzer { .. } => Refusal::Intact(e.to_string()),
        e => Refusal::Corrupt(e.to_string()),
    })?;
    // The log may end in the middle of one.
    rations::registry::undo_unfinished_alters(db);
    node.check_keys(db)
        .map_err(|e| Refusal::Intact(e.to_string()))
}

/// Drives the restores of `node` for as long as the future runs: whenever the node is a
/// master that is [restoring](Node::is_restoring) (it won the lease holding no data, see
/// [`Node::with_restore`]), it loads the partition from `store` with [`restore_database`],
/// records the new generation in the lease through `elector` (reason `restore`, the last
/// LSN recovered; skipped when a first-ever master finds the store empty, since nothing was
/// lost) and lets the node serve. A failure to read the store, or a store with intact data that this
/// node cannot serve, is retried with a growing wait;
/// the node serves nothing until it succeeds. `config` names the objects (the same
/// settings as the sink's), `me` is the node's identity in the election.
pub async fn run_restore(
    node: Arc<Node>,
    store: Arc<dyn ObjectStore>,
    config: SinkConfig,
    elector: Arc<dyn LeaderElector>,
    me: Holder,
) {
    let layout = Layout::new(&config);
    let mut backoff = BACKOFF_START;
    loop {
        if !node.is_restoring() {
            backoff = BACKOFF_START;
            tokio::time::sleep(POLL).await;
            continue;
        }
        match restore_once(&node, store.as_ref(), &layout, elector.as_ref(), &me).await {
            Ok(()) => backoff = BACKOFF_START,
            Err(e) => {
                eprintln!("rations-server: restore: {e}");
                // A node that stepped down meanwhile has nothing to retry.
                if node.is_restoring() {
                    *node.restore_note.lock() = format!("restoring failed, retrying: {e}");
                }
                tokio::time::sleep(backoff).await;
                backoff = (backoff * 2).min(BACKOFF_MAX);
            }
        }
    }
}

/// One restore of the node, in its current term.
async fn restore_once(
    node: &Arc<Node>,
    store: &dyn ObjectStore,
    layout: &Layout,
    elector: &dyn LeaderElector,
    me: &Holder,
) -> Result<(), SinkError> {
    let term = node.term();
    let report = restore_inner(node, store, layout, true).await?;
    eprintln!("rations-server: {} restored: {report}", node.name());
    // Something may have been lost if data came back, or if an earlier master existed (a
    // first-ever master that finds the store empty has lost nothing).
    if report.restored || term > 1 {
        let mut backoff = BACKOFF_START;
        loop {
            if !(node.is_restoring() && node.term() == term) {
                // Another node leads now: its full sync replaces what was loaded.
                return Ok(());
            }
            match elector.mark_restored(me, term, report.last_lsn).await {
                Ok(lease) => {
                    node.observe_lease(&lease);
                    break;
                }
                Err(e) => {
                    eprintln!("rations-server: restore: {e}");
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(BACKOFF_MAX);
                }
            }
        }
    }
    node.finish_restore(term, report.note());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_note_names_skipped_snapshots_and_gaps() {
        let clean = RestoreReport {
            restored: true,
            snapshot_lsn: Some(10),
            last_lsn: 20,
            entries_replayed: 10,
            ..RestoreReport::default()
        };
        assert_eq!(clean.note(), "");
        assert_eq!(
            clean.to_string(),
            "snapshot 10 + 10 entries, recovered up to LSN 20"
        );
        let rough = RestoreReport {
            skipped_snapshots: vec![(30, "corrupt".into())],
            gap: Some(Gap {
                first_missing: 21,
                next_available: Some(25),
            }),
            ..clean
        };
        let note = rough.note();
        assert!(
            note.contains("snapshot 30 could not be loaded (corrupt)"),
            "{note}"
        );
        assert!(note.contains("entries 21..=24"), "{note}");
        assert!(note.contains("recovered up to LSN 20"), "{note}");
        let nothing = RestoreReport {
            skipped_snapshots: vec![(5, "corrupt".into())],
            ..RestoreReport::default()
        };
        assert!(nothing.note().contains("starts empty"));
        assert_eq!(nothing.to_string(), "nothing restored");
        assert_eq!(RestoreReport::default().note(), "");
    }

    /// The master that restores renews its lease meanwhile. A record that is due when the snapshot
    /// loads, and is extended by one of the last entries, is there afterwards.
    #[test]
    fn a_lease_renewed_during_a_restore_removes_nothing_that_is_extended_later() {
        use rations::db::{Config, Database};
        use rations::schema::Schema;
        use std::sync::atomic::AtomicBool;
        use std::time::Instant;

        let config = || Config {
            log_enabled: true,
            expiry_tick: Duration::from_millis(1),
            ..Config::default()
        };
        let source = Database::new(config());
        let a = source.create_collection("a", Schema::new()).unwrap();
        a.insert_with_ttl("k", &[("n", b"1")], Duration::from_secs(1))
            .unwrap();
        let mut snapshot = Vec::new();
        source.snapshot_to(&mut snapshot).unwrap();
        let from = source.latest_lsn() + 1;
        for i in 0..100_000 {
            a.insert(&format!("filler {i}"), &[("n", b"1")]).unwrap();
        }
        // The entry that extends it, whenever this machine gets here.
        let mut entries = source.log_from(from).unwrap();
        entries.push(LogEntry {
            lsn: source.latest_lsn() + 1,
            op: rations::log::LogOp::Persist {
                collection: "a".into(),
                key: "k".into(),
            },
        });
        std::thread::sleep(Duration::from_millis(1100));

        let node = Node::new(Database::new(config()), "restoring");
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                // Every 2 s in production, where a restore takes minutes.
                while !done.load(Ordering::Acquire) {
                    let until = Instant::now() + Duration::from_secs(10);
                    assert!(node.extend_lease(node.term(), until, None));
                    std::thread::sleep(Duration::from_millis(5));
                }
            });
            let filled = fill(&node, &node.db, Some(&snapshot), &entries);
            done.store(true, Ordering::Release);
            assert!(filled.is_ok());
        });
        let restored = node.db.collection("a").unwrap();
        assert_eq!(restored.len(), 100_001);
        assert!(restored.exists("k"), "the extended record is lost");
    }
}
