//! # rations-server
//!
//! A gRPC server around one in-memory [`rations`] database. A node
//! is a master or, with [`Node::replica`], a replica that follows a master
//! ([`follow_master`]). Without a router a node is one partition, partition 0,
//! and every response reports its generation. Writes choose their acks (`NONE`, `LEADER`,
//! `ALL`, see [`AckConfig`]); replicas report how far they have applied
//! so the master knows which are in sync.
//!
//! With [`Node::elected`] and [`run_election`] the role is not fixed: a lease decides which
//! pod is the master, a replica takes over when the master's lease runs out, and every
//! failover starts a new term and a new generation (module
//! [`election`]).
//!
//! With [`Node::with_restore`] and [`run_restore`], a master that holds no data (every pod
//! of the partition was lost) first loads the newest valid snapshot and the log segments after
//! it from S3, takes no requests meanwhile and starts a new generation (module [`restore`]).
//!
//! With [`Node::with_router`] a pod serves any request for any partition
//! (modules [`router`] and [`slots`]): a key goes to the partition that holds its slot (handled
//! here or forwarded to that partition's master), a batch is split by partition, `Query` and `Count` fan out to
//! every partition and are merged with `QueryParts`, and collection changes go to every
//! partition. Every response lists the generation of each partition it touched. In Kubernetes the
//! pods share one slot table and follow it (module [`slot_store`]). A partition that holds no slot
//! yet can copy some from the partition that has them ([`copy_slots`]), which then hands them over
//! ([`hand_over`]). [`run_splits`] does both for every partition that is added.
//! [`run_controller`] watches a cluster and says when it needs another partition (module [`grow`]);
//! [`KubePartitionStore`] then adds it in Kubernetes, which is what `rations-controller` runs.
//!
//! The API is `crates/rations-proto/proto/rations/v1/rations.proto`; the status code mapping is documented
//! there. Library calls run on tokio's blocking pool so they never stall the async
//! runtime.
//!
//! ```no_run
//! use std::sync::Arc;
//! use rations::db::{Config, Database};
//! use rations_server::{serve, Node};
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let node = Arc::new(Node::new(Database::new(Config::default()), "node-0"));
//! let listener = tokio::net::TcpListener::bind("127.0.0.1:50051").await?;
//! serve(node, listener, std::future::pending()).await?;
//! # Ok(())
//! # }
//! ```

mod acks;
mod call_limit;
mod call_times;
mod closing;
pub(crate) mod commands;
pub mod config;
pub mod controller;
mod convert;
pub mod election;
mod error_text;
mod free_memory;
mod gate;
pub mod grow;
mod hand_over;
mod isolation;
mod kube_lease;
pub mod kube_partitions;
mod kube_rollout;
mod kube_slots;
mod loading;
pub mod memory;
pub mod metrics;
mod orphan;
mod query_limit;
mod rations_service;
mod replication;
mod reply_limit;
pub mod reserved;
pub mod restore;
mod route;
mod routed;
pub mod router;
pub mod saved_table;
pub mod scrape;
mod service;
pub mod sink;
mod slot_copy;
pub mod slot_store;
pub mod slots;
mod snapshots;
mod split;
mod typed;

pub use acks::{AckConfig, AckLevel};
pub use controller::{
    run_controller, MemoryPartitionStore, PartitionStore, PartitionStoreError, Partitions,
};
pub use election::{
    run_election, shutdown_master, stop_writes, ElectionConfig, ElectionError, Holder, Intent,
    LeaderElector, LeaseState, MemoryElector, DRAIN_MAX, RELEASE_MAX, ROLE_MAX,
};
pub use grow::{Decision, Grow, GrowConfig, Verdict, Verdicts};
pub use hand_over::hand_over;
pub use kube_lease::KubeElector;
pub use kube_partitions::KubePartitionStore;
pub use loading::load;
pub use memory::{MemoryProbe, MemoryUsage, SystemMemory};
pub use replication::follow_master;
pub use restore::{restore_database, run_restore, RestoreReport};
pub use router::{partition_of, Router, RouterConfig, RouterError};
pub use saved_table::{SavedTable, TableArchive};
pub use sink::{run_sink, s3_store, SinkConfig, SinkError};
pub use slot_copy::copy_slots;
pub use slot_store::{
    follow_table, join_cluster, join_saved_cluster, KubeSlotStore, MemorySlotStore, Replaced,
    SlotStore, SlotStoreError,
};
pub use slots::{slot_of, SlotTable, Split, SLOTS};
pub use snapshots::SnapshotFailures;
pub use split::run_splits;

/// Selects the `ring` crypto provider for rustls, for the whole process (T049).
///
/// rustls 0.23 panics when the first TLS client is built if it cannot tell which provider to
/// use, which is the case when both `ring` (chosen for `kube`) and `aws-lc-rs` (pulled in by
/// the HTTP stack of `object_store`) are enabled. Call it once at startup, before building
/// the S3 store or the Kubernetes client. Calling it again, or after another provider was
/// installed, does nothing.
///
/// ```
/// rations_server::install_crypto_provider();
/// rations_server::install_crypto_provider();
/// ```
pub fn install_crypto_provider() {
    // `Err` only means a provider is already installed, which is fine.
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Completes on Ctrl-C or, on Unix, SIGTERM (how Kubernetes and Docker stop a process).
pub async fn shutdown_signal() {
    let ctrl_c = async {
        // If a handler cannot be installed, never complete rather than exit at once.
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}

/// The messages and gRPC services of `rations.v1` (the `rations-proto` crate).
pub use rations_proto::pb;

use std::collections::hash_map::RandomState;
use std::future::Future;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use rations::db::Database;
use tokio::net::TcpListener;
use tokio::sync::{watch, Notify};
use tokio_stream::wrappers::TcpListenerStream;
use tokio_stream::StreamExt;
use tonic::Status;

/// The default of [`Node::with_handover_pause`].
const DEFAULT_HANDOVER_PAUSE: Duration = Duration::from_secs(2);

/// After how much silence [`serve`] asks a client for a sign, and how long it waits for one before it
/// closes the connection.
const KEEP_ALIVE: (Duration, Duration) = (Duration::from_secs(30), Duration::from_secs(20));

/// A random, nonzero id (a history id).
///
/// Per-thread random keys make the hash of nothing differ between calls and processes.
pub(crate) fn random_id() -> u64 {
    RandomState::new().build_hasher().finish() | 1
}

/// Held by a write request from its admission until it has finished (T044).
pub(crate) struct WriteGuard<'a>(&'a AtomicU64);

impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The role of a node and what it knows about its partition.
#[derive(Debug)]
pub(crate) struct Cluster {
    /// `true` while this node is the master.
    pub(crate) master: bool,
    /// A master takes writes only until this time: its lease, as it renewed it last.
    /// `None`: no lease (a node without elections).
    pub(crate) valid_until: Option<Instant>,
    /// The renewal of the lease that `valid_until` comes from ([`election::LeaseState::renewal`]).
    /// The two change together.
    pub(crate) renewal: Option<String>,
    /// The master's term: this node's own on a master, the lease's last seen on a replica.
    pub(crate) term: u64,
    /// Who leads the partition, if known.
    pub(crate) leader: Option<election::Leader>,
    /// The generation of the partition.
    pub(crate) generation: u64,
    /// Why and when the generation last changed.
    pub(crate) change_reason: String,
    pub(crate) change_unix_ms: u64,
    /// For a change with reason `restore`: the last LSN recovered.
    pub(crate) change_lsn: u64,
    /// `true` while this master loads the partition's data from S3: it serves nothing.
    pub(crate) restoring: bool,
    /// Last election observation of a previously held lease.
    pub(crate) lease_expired: bool,
    /// `true` once this node is shutting down: it takes no more writes, also if it is promoted
    /// after that (T044).
    pub(crate) draining: bool,
}

/// When the master of `term` last told this replica whether it is in sync, and for how long
/// that counts.
#[derive(Debug)]
pub(crate) struct SyncVerdict {
    pub(crate) at: Instant,
    pub(crate) term: u64,
    /// The renewal of the master's lease whose write window the replica stays in sync for; empty
    /// if the master named none.
    pub(crate) renewal: String,
}

/// The partition as `ClusterStatus` reports it.
pub(crate) struct PartitionView {
    /// Whether this node is the master, also one whose lease has run out.
    pub(crate) is_master: bool,
    /// The master's term that this node knows.
    pub(crate) term: u64,
    pub(crate) waiting_for_eligible_replica: bool,
    pub(crate) master_lsn: u64,
    pub(crate) replicas: Vec<pb::ReplicaStatus>,
    /// This node's own memory, whatever its role.
    pub(crate) own: memory::Fill,
    /// The data above which this node would refuse new data as a master; 0: never, or unknown.
    pub(crate) own_guard_bytes: u64,
    /// Whether this node leads the partition: the master, unless its lease has run out.
    pub(crate) leads: bool,
    /// The master's memory; zeros in a replica's view.
    pub(crate) memory: MemoryUsage,
    /// The part of it that the write log takes; 0 in a replica's view.
    pub(crate) log_bytes: u64,
    /// The part of it that is freed already, but that threads keep; 0 in a replica's view.
    pub(crate) cached_bytes: u64,
    /// Whether the master refuses new data; `false` in a replica's view.
    pub(crate) writes_refused: bool,
    pub(crate) master: String,
    pub(crate) generation: u64,
    pub(crate) change_reason: String,
    pub(crate) change_unix_ms: u64,
    pub(crate) change_lsn: u64,
    pub(crate) restoring: bool,
    /// What the master hands over, set as long as its table has a split of its partition; `None` in
    /// a replica's view.
    pub(crate) split: Option<pb::SplitStatus>,
    /// The data above which the master refuses new data; 0 in a replica's view.
    pub(crate) guard_bytes: u64,
    /// How many slots the partition holds by this node's table.
    pub(crate) slots: u32,
    /// Whether the master's memory in use is about to fall; `false` in a replica's view.
    pub(crate) cleaning: bool,
    /// The master's last local snapshot; nothing in a replica's view.
    pub(crate) snapshot: snapshots::SnapshotNote,
}

/// The master a replica should follow.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Target {
    pub(crate) addr: String,
    pub(crate) term: u64,
}

/// Which history a node's data belongs to, shared with the database's snapshot tag so a
/// snapshot says what its data is (T067): the epoch and the term of the data, or that a full
/// sync had loaded only a part of it.
#[derive(Clone, Debug, Default)]
pub struct History {
    epoch: Arc<AtomicU64>,
    data_term: Arc<AtomicU64>,
    /// The node's [`loading`](Node::loading).
    loading: Arc<AtomicBool>,
}

/// The tag of a snapshot written while a full sync loads.
const INCOMPLETE_TAG: &[u8] = b"RH1 incomplete";

impl History {
    /// The tag for [`rations::db::Config::snapshot_tag`]: read when each snapshot is written.
    pub fn tag(&self) -> rations::db::SnapshotTag {
        let (epoch, data_term) = (Arc::clone(&self.epoch), Arc::clone(&self.data_term));
        let loading = Arc::clone(&self.loading);
        rations::db::SnapshotTag::new(move || {
            // The snapshot's collections are fixed after this, and `loading` is set before the
            // first of them is dropped: a tag without the mark never names a part of the data.
            if loading.load(Ordering::Acquire) {
                return INCOMPLETE_TAG.to_vec();
            }
            let mut tag = b"RH1".to_vec();
            tag.extend_from_slice(&epoch.load(Ordering::Acquire).to_le_bytes());
            tag.extend_from_slice(&data_term.load(Ordering::Acquire).to_le_bytes());
            tag
        })
    }

    /// `(epoch, data term)` of a tag [`tag`](Self::tag) wrote, or `None` for any other.
    pub(crate) fn decode(tag: &[u8]) -> Option<(u64, u64)> {
        let body = tag.strip_prefix(b"RH1")?;
        let epoch = u64::from_le_bytes(body.get(..8)?.try_into().ok()?);
        let data_term = u64::from_le_bytes(body.get(8..16)?.try_into().ok()?);
        (body.len() == 16).then_some((epoch, data_term))
    }
}

/// The state one server node shares between its gRPC handlers: the database, a lock
/// that serialises collection creation and removal, the write acknowledgement state, its
/// role (master or replica, fixed or elected) and, for a replica, how far it has followed
/// its master.
#[derive(Debug)]
pub struct Node {
    isolation: Option<isolation::Isolation>,
    pub(crate) db: Database,
    /// Held while the records of slots that this partition does not hold are marked.
    marking: Mutex<()>,
    /// The hand-over of slots to another partition, as `ClusterStatus` shows it.
    pub(crate) split: Mutex<Option<pb::SplitStatus>>,
    /// The copy of slots that this node makes as the master of a new partition.
    pub(crate) copy: Mutex<hand_over::CopyState>,
    /// Held while the unused memory of a shard is given back.
    pub(crate) freeing: Mutex<()>,
    /// The longest that writes wait for a hand-over.
    pub(crate) handover_pause: Duration,
    pub(crate) name: String,
    /// Serialises create and drop, so a retried create sees the first one's collection.
    pub(crate) admin: Mutex<()>,
    /// Key commands take this for reading and index management for writing, so a hash is never
    /// moved between collections while a command works on it. Each node has its own: nodes in one
    /// process do not wait for each other.
    pub(crate) index_lock: RwLock<()>,
    /// The indexes and their collections, so key commands need not read the definitions
    /// each time (T074); see [`commands::index::cached`].
    pub(crate) index_cache: RwLock<Option<commands::index::Cached>>,
    /// The definitions last read from the partition that was asked for them, see
    /// [`commands::index::ReadDefs`].
    pub(crate) read_defs: commands::index::ReadDefs,
    /// The node's role, term and generation.
    pub(crate) cluster: RwLock<Cluster>,
    /// The master a replica follows; `None` while it has none. [`follow_master`] watches it.
    pub(crate) follow: watch::Sender<Option<Target>>,
    /// The term the database's contents come from: the term of the master this node last
    /// followed, or its own term as a master. A replica whose data comes from another term
    /// than its new master's gets a full sync, unless its data is a prefix of what that master took
    /// over (T043, `shared_prefix`).
    pub(crate) data_term: Arc<AtomicU64>,
    /// What this replica had applied when it went on with the log of another master, without a full
    /// sync.
    pub(crate) resumed_at: AtomicU64,
    /// The id of the history this node's data belongs to (T039): random and new for a master
    /// that starts a history (a fresh process, a restore), inherited from the master a replica
    /// follows and kept when that replica is promoted. 0 on a replica that holds nothing yet.
    /// A replica resumes only against a master of the same epoch.
    pub(crate) epoch: Arc<AtomicU64>,
    /// What a master shares with the term before it: the term of the data
    /// it held when it was promoted and the LSN it had applied then, in that term's
    /// numbering, which its own log continues. A replica whose data is from that term and
    /// ends at or before that LSN resumes instead of doing a full sync. `(0, 0)`: nothing
    /// shared (a first master, a restore).
    pub(crate) shared_prefix: Mutex<(u64, u64)>,
    /// `true` if this replica was in sync at its last contact with the master (the master's
    /// verdict), so it may campaign for the lease. Always `true` on a master.
    pub(crate) eligible: AtomicBool,
    /// `true` once a run of entries failed part way: the data holds changes that the log and
    /// `applied_lsn` stop before. Such a replica asks for a full sync and may not lead.
    pub(crate) ahead_of_log: AtomicBool,
    /// The master's last verdict on this replica (`None`: never).
    pub(crate) verdict: Mutex<Option<SyncVerdict>>,
    /// Held while a replica applies what its master sent and while the role changes, so a
    /// promotion never overlaps a half-applied snapshot.
    pub(crate) apply_guard: Mutex<()>,
    /// `true` while a full sync replaces the data, for as long as the master takes to send it.
    /// Changes only under the `apply_guard`.
    pub(crate) loading: Arc<AtomicBool>,
    /// What the S3 sink has uploaded and which uploads failed.
    pub(crate) sink: sink::SinkStatus,
    /// `true` if a master of this node that holds no data restores the partition from S3
    /// before it serves.
    pub(crate) restore_enabled: bool,
    /// `true` if this node started from a local snapshot (T067, [`Node::with_history`]).
    pub(crate) recovered: bool,
    /// `true` while the restore of this master replaces data the node already holds (T050):
    /// the restore drops it just before loading.
    pub(crate) replace_on_restore: AtomicBool,
    /// Write requests admitted by [`Node::check_writable`] that have not finished yet, so a
    /// clean shutdown can wait for them (T044).
    pub(crate) writing: AtomicU64,
    /// Set by [`Node::close`]: from then on no call succeeds ([`closing`]).
    pub(crate) closed: AtomicBool,
    /// The partition this node serves.
    pub(crate) partition: u32,
    /// How this node reaches the other partitions; `None` for a node that answers only for
    /// its own database.
    pub(crate) router: Option<Arc<Router>>,
    /// What the latest restore found, or why it is failing; empty if nothing to report.
    pub(crate) restore_note: Mutex<String>,
    /// Why this replica last stopped following a master; empty if it never did.
    pub(crate) replication_note: Mutex<String>,
    /// The pipelined writes waiting to be applied (T110).
    pub(crate) write_rounds: commands::keys::WriteRounds,
    /// The aggregation cursors this pod keeps (T111): see [`commands::cursor`].
    pub(crate) cursors: commands::cursor::Cursors,
    /// The time up to which this node removes the records that are due, in milliseconds since the
    /// Unix epoch (0: none, `u64::MAX`: by its own clock). See [`Node::remove_due_until`].
    due_until: Mutex<u64>,
    /// The LSN of the master's log this replica has applied up to (0: nothing yet).
    pub(crate) applied_lsn: AtomicU64,
    /// Whether the replica is in sync with its master ([`Node::is_synced`]). Changes only with
    /// `orphan` locked.
    pub(crate) synced: AtomicBool,
    /// Set while a replica that was in sync has lost its master ([`orphan`]).
    pub(crate) orphan: Mutex<Option<orphan::Orphan>>,
    /// The LSN of another partition's log up to which, not including it, this master's copy of its
    /// slots has everything. 0: the full sync is not loaded; 1: it is, and that log is empty.
    pub(crate) copied_next: AtomicU64,
    /// How many full syncs this replica has done.
    pub(crate) full_syncs: AtomicU64,
    /// Tells the memory in use and the limit; `None`: unknown.
    memory: Option<Arc<dyn MemoryProbe>>,
    /// Refuses calls that add data when the memory in use is near the limit; `None`: never.
    memory_guard: Option<memory::MemoryGuard>,
    /// Tells when the guard is about to refuse them; `None`: never.
    memory_warning: Option<memory::Warning>,
    /// How many calls [`check_room`](Self::check_room) has refused.
    refusals: AtomicU64,
    /// How many local snapshots have failed.
    snapshot_failures: SnapshotFailures,
    /// Where [`serve`] records how long the calls of clients take; empty: nowhere.
    call_times: parking_lot::Mutex<Vec<opentelemetry::metrics::Histogram<f64>>>,
    /// The most calls of clients at once; 0: no limit.
    max_calls: u32,
    /// The most bytes of a reply to a search or a key listing; 0: no limit.
    max_reply_bytes: usize,
    /// How long a connection may be silent before [`serve`] asks its client for a sign, and how long
    /// it waits for that.
    keep_alive: (Duration, Duration),
    /// Write acknowledgement settings.
    pub(crate) acks: AckConfig,
    /// What a master knows about its replicas' progress.
    pub(crate) tracker: acks::Tracker,
    /// Woken after every write so replica feeds send new entries at once.
    pub(crate) log_notify: Notify,
    /// Woken when a replica has applied more, so it reports to its master at once.
    pub(crate) applied_notify: Notify,
    /// How many progress reports this replica process has sent: each has its number.
    pub(crate) reports: AtomicU64,
    /// The term and the name of the last renewal that this replica saw in the lease.
    pub(crate) seen_renewal: Mutex<Option<(u64, String)>>,
    /// The duration of the partition's lease in nanoseconds; 0 without elections.
    pub(crate) lease_nanos: AtomicU64,
    /// A random id of this process's node, sent with a replica's reports so the master
    /// can tell replicas apart even if they share a name.
    pub(crate) instance: u64,
}

impl Node {
    /// Wraps a database as a master. `name` is how the node calls itself in
    /// `ClusterStatus`. A master that replicas follow needs the database's log on
    /// ([`Config::log_enabled`](rations::db::Config::log_enabled)).
    pub fn new(db: Database, name: impl Into<String>) -> Self {
        Self::with_role(db, name, true, None)
    }

    fn with_role(
        db: Database,
        name: impl Into<String>,
        master: bool,
        follow: Option<Target>,
    ) -> Self {
        // A fixed master writes itself from the start and feeds its replicas: no log of another
        // node follows what it loaded from a snapshot, which its own snapshots must not claim.
        if master {
            db.stop_resuming();
        }
        let latest = db.latest_lsn();
        // A replica waits for the clock of its master, whoever that will be.
        let due_until = if master { u64::MAX } else { 0 };
        db.keep_due_after(due_until);
        Self {
            db,
            due_until: Mutex::new(due_until),
            marking: Mutex::new(()),
            split: Mutex::new(None),
            freeing: Mutex::new(()),
            copy: Mutex::default(),
            handover_pause: DEFAULT_HANDOVER_PAUSE,
            name: name.into(),
            admin: Mutex::new(()),
            index_lock: RwLock::new(()),
            index_cache: RwLock::new(None),
            read_defs: Default::default(),
            cluster: RwLock::new(Cluster {
                master,
                valid_until: None,
                renewal: None,
                term: 0,
                leader: follow.as_ref().map(|t| election::Leader {
                    name: String::new(),
                    addr: t.addr.clone(),
                }),
                generation: 1,
                change_reason: String::new(),
                change_unix_ms: 0,
                change_lsn: 0,
                restoring: false,
                lease_expired: false,
                draining: false,
            }),
            isolation: None,
            follow: watch::channel(follow).0,
            data_term: Arc::new(AtomicU64::new(0)),
            resumed_at: AtomicU64::new(0),
            epoch: Arc::new(AtomicU64::new(if master { random_id() } else { 0 })),
            recovered: false,
            shared_prefix: Mutex::new((0, 0)),
            eligible: AtomicBool::new(master),
            ahead_of_log: AtomicBool::new(false),
            verdict: Mutex::new(None),
            apply_guard: Mutex::new(()),
            loading: Arc::new(AtomicBool::new(false)),
            sink: sink::SinkStatus::default(),
            restore_enabled: false,
            replace_on_restore: AtomicBool::new(false),
            writing: AtomicU64::new(0),
            closed: AtomicBool::new(false),
            partition: 0,
            router: None,
            restore_note: Mutex::new(String::new()),
            replication_note: Mutex::new(String::new()),
            write_rounds: commands::keys::WriteRounds::default(),
            cursors: commands::cursor::Cursors::default(),
            applied_lsn: AtomicU64::new(0),
            synced: AtomicBool::new(false),
            orphan: Mutex::new(None),
            copied_next: AtomicU64::new(0),
            full_syncs: AtomicU64::new(0),
            memory: None,
            memory_guard: None,
            memory_warning: None,
            refusals: AtomicU64::new(0),
            snapshot_failures: SnapshotFailures::default(),
            call_times: parking_lot::Mutex::default(),
            max_calls: 0,
            max_reply_bytes: 0,
            keep_alive: KEEP_ALIVE,
            acks: AckConfig::default(),
            tracker: acks::Tracker::new(latest),
            log_notify: Notify::new(),
            applied_notify: Notify::new(),
            reports: AtomicU64::new(0),
            seen_renewal: Mutex::new(None),
            lease_nanos: AtomicU64::new(0),
            instance: RandomState::new().build_hasher().finish(),
        }
    }

    /// How far behind a replica may be for this node, as a master, to count it as in sync:
    /// `replica_lag_max`, but with a lease never less than the lease duration.
    pub(crate) fn lag_max(&self) -> Duration {
        let lease = Duration::from_nanos(self.lease_nanos.load(Ordering::Relaxed));
        self.acks.replica_lag_max.max(lease)
    }

    /// Sets the write acknowledgement settings (default: [`AckConfig::default`]).
    #[must_use]
    pub fn with_ack_config(mut self, config: AckConfig) -> Self {
        self.acks = config;
        self
    }

    /// Makes [`serve`] refuse calls of clients (`RESOURCE_EXHAUSTED`) while `max` of them are running
    /// on this node; 0, the default, means no limit.
    ///
    /// The calls of the services `Data` and `Rations` count, from their headers until their reply was
    /// handed over to the connection but for its last pieces: a client that stops reading a large
    /// reply keeps its place. Work that a call has begun on this node runs to its end when the client
    /// gives up, and the call counts until then (writes with `NONE` acks only until they are queued).
    /// A call that another pod passes on, replication, health and `Admin` are neither counted nor
    /// refused. A refused call has done nothing.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations_server::Node;
    ///
    /// let node = Node::new(Database::new(Config::default()), "node-0").with_max_calls(1024);
    /// # let _ = node;
    /// ```
    #[must_use]
    pub fn with_max_calls(mut self, max: u32) -> Self {
        self.max_calls = max;
        self
    }

    /// Sets the most bytes that the reply to a search or a key listing may take; 0, the default,
    /// means no limit. It holds for the part of each partition and for the merged reply; above it
    /// the call fails with `RESOURCE_EXHAUSTED` and nothing is cut short.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations_server::Node;
    ///
    /// let node = Node::new(Database::new(Config::default()), "node-0").with_max_reply_bytes(64 << 20);
    /// # let _ = node;
    /// ```
    #[must_use]
    pub fn with_max_reply_bytes(mut self, max: usize) -> Self {
        self.max_reply_bytes = max;
        self
    }

    /// Sets the most bytes that the rows of the open aggregation cursors may take on this node; 0, the
    /// default, means no limit. A cursor above it is refused with `RESOURCE_EXHAUSTED`, and the open
    /// ones go on. Call it before the node opens any cursor.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations_server::Node;
    ///
    /// let node = Node::new(Database::new(Config::default()), "node-0").with_max_cursor_bytes(64 << 20);
    /// # let _ = node;
    /// ```
    #[must_use]
    pub fn with_max_cursor_bytes(mut self, max: usize) -> Self {
        self.cursors = match max {
            0 => commands::cursor::Cursors::default(),
            max => commands::cursor::Cursors::with_max_bytes(max),
        };
        self
    }

    /// For tests: other times than 30 s and 20 s before [`serve`] asks a silent client for a sign and
    /// closes its connection without one.
    #[doc(hidden)]
    #[must_use]
    pub fn with_keep_alive(mut self, interval: Duration, timeout: Duration) -> Self {
        self.keep_alive = (interval, timeout);
        self
    }

    /// Sets the longest that a write waits while its slot changes owner ([`hand_over`]; default
    /// 2 s). If the new partition does not have everything by then, the writes go on here and the
    /// hand-over is tried again later.
    #[must_use]
    pub fn with_handover_pause(mut self, longest: Duration) -> Self {
        self.handover_pause = longest;
        self
    }

    /// Makes this node report the memory `probe` tells, in `ClusterStatus` and to its master.
    /// Without a probe it reports zeros, which mean "unknown".
    #[must_use]
    pub fn with_memory_probe(mut self, probe: impl MemoryProbe + 'static) -> Self {
        self.memory = Some(Arc::new(probe));
        self
    }

    /// The memory this node uses and may use; zeros without a probe
    /// ([`with_memory_probe`](Self::with_memory_probe)).
    pub fn memory(&self) -> MemoryUsage {
        self.memory
            .as_ref()
            .map_or_else(MemoryUsage::default, |probe| probe.usage())
    }

    /// The part of the live bytes without the write log that is freed already, but that threads keep.
    fn cached_bytes(&self, fill: memory::Fill) -> u64 {
        let cached = self.memory.as_ref().map_or(0, |probe| probe.cached_bytes());
        cached.min(fill.used())
    }

    /// The live bytes without the write log and without what threads keep: how much this partition
    /// holds beside another one. 0 without a probe.
    pub(crate) fn held_bytes(&self) -> u64 {
        let fill = self.fill();
        fill.used().saturating_sub(self.cached_bytes(fill))
    }

    /// The live bytes without the write log above which it refuses new data as a master; 0 without
    /// a guard or a known limit.
    pub(crate) fn guard_bytes(&self) -> u64 {
        let guard = self.memory_guard.as_ref();
        guard.map_or(0, |guard| guard.threshold(self.fill()))
    }

    /// Makes the metric `rations.snapshot.failures` of this node the number of `failures`, which
    /// its database reports to ([`SnapshotFailures::report`]). Without it the number stays 0.
    #[must_use]
    pub fn with_snapshot_failures(mut self, failures: SnapshotFailures) -> Self {
        self.snapshot_failures = failures;
        self
    }

    /// Makes this node refuse calls that add data (`RESOURCE_EXHAUSTED`) while it is a master
    /// that is nearly full, until its memory in use is 5 points lower again. Reads, deletes, expiry
    /// changes and what a replica applies from its master always go through.
    ///
    /// Nearly full means: the live bytes without the write log are above `percent` percent of the
    /// memory limit without the log buffer. So a full log refuses nothing, and deleting records
    /// always makes room. 0, the default, means no guard; more than 100 counts as 100. Has no
    /// effect while the live bytes or the limit are unknown
    /// ([`with_memory_probe`](Self::with_memory_probe)), or if the log buffer is as large as the
    /// limit.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations_server::{MemoryUsage, Node};
    ///
    /// let usage = MemoryUsage { live_bytes: 50, process_bytes: 60, limit_bytes: 100 };
    /// let node = Node::new(Database::new(Config::default()), "node-0")
    ///     .with_memory_probe(usage)
    ///     .with_memory_guard(45);
    /// assert!(node.refuses_new_data());
    /// ```
    #[must_use]
    pub fn with_memory_guard(mut self, percent: u8) -> Self {
        self.memory_guard = memory::MemoryGuard::new(percent);
        self
    }

    /// Makes this node say in its log, and with the metric `rations.partition.nearly_full`, when it
    /// is a master whose data is above `percent` percent of what the guard allows
    /// ([`with_memory_guard`](Self::with_memory_guard)). It says so once the data was above that for
    /// about 10 s, or at once when the guard refuses new data, and again when the data is 5 points
    /// lower. [`serve`] looks once a second.
    ///
    /// 0, the default, means no warning; more than 100 counts as 100. There is none either without a
    /// guard or a known limit, on a replica, and while the master restores.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations_server::Node;
    ///
    /// let node = Node::new(Database::new(Config::default()), "node-0")
    ///     .with_memory_guard(25)
    ///     .with_memory_warning(70);
    /// # let _ = node;
    /// ```
    #[must_use]
    pub fn with_memory_warning(mut self, percent: u8) -> Self {
        self.memory_warning = memory::Warning::new(percent);
        self
    }

    /// `true` while this node, as a master, refuses calls that add data
    /// ([`with_memory_guard`](Self::with_memory_guard)).
    pub fn refuses_new_data(&self) -> bool {
        let closed = |guard: &memory::MemoryGuard| guard.closed(self.fill());
        self.memory_guard.as_ref().is_some_and(closed)
    }

    /// The memory now, with the log's part of it.
    fn fill(&self) -> memory::Fill {
        let bytes = |n: usize| u64::try_from(n).unwrap_or(u64::MAX);
        let usage = self.memory();
        let log_bytes = bytes(self.db.log_memory_bytes());
        memory::Fill {
            usage,
            log_bytes: match usage.live_bytes {
                0 => log_bytes,
                live => log_bytes.min(live),
            },
            log_buffer: bytes(self.db.log_buffer_bytes()),
        }
    }

    /// One line for the log at start: from how many bytes on this node refuses new data, or why
    /// it never does.
    pub fn memory_guard_note(&self) -> String {
        memory::guard_note(self.memory_guard.as_ref(), self.fill())
    }

    /// Makes a master of this node that holds no data restore the partition from S3 before
    /// it serves anything, and lets a pod with no data take an expired lease
    /// for that. Only for nodes made with [`Node::elected`]. Run
    /// [`run_restore`] next to the election, or such a master never becomes ready.
    #[must_use]
    pub fn with_restore(mut self) -> Self {
        self.restore_enabled = true;
        self
    }

    /// Names the partition this node serves, as responses and `ClusterStatus` report it
    /// (default 0). [`with_router`](Self::with_router) sets it too.
    #[must_use]
    pub fn with_partition(mut self, partition: u32) -> Self {
        self.partition = partition;
        self
    }

    /// Makes this node route requests across partitions: a key owned by
    /// another partition, and every write this node cannot take itself, goes to the pod
    /// that can; queries fan out to every partition and are merged. Also sets the node's
    /// partition from the router. Without a router a node answers only for its own database.
    #[must_use]
    pub fn with_router(mut self, router: Arc<Router>) -> Self {
        self.partition = router.partition();
        self.router = Some(router);
        // What its data has of slots that the partition no longer holds.
        self.mark();
        self.keep_due_of_copy();
        self
    }

    /// The partition this node serves.
    pub fn partition(&self) -> u32 {
        self.partition
    }

    /// The partition to ask for what every partition with keys knows (the collections, the
    /// indexes, the aliases) when this node's partition holds no slot, and so knows none of it.
    pub(crate) fn partition_to_ask(&self, route: &route::Route) -> Option<u32> {
        self.router.as_ref()?;
        let holders = route.holders();
        if holders.binary_search(&self.partition).is_ok() {
            return None;
        }
        holders.first().copied()
    }

    /// Fails, saying why, if `db`, loaded from a snapshot for this node, holds keys of other
    /// partitions ([`SlotTable::check_keys`]).
    pub(crate) fn check_keys(&self, db: &Database) -> Result<(), RouterError> {
        match &self.router {
            Some(router) => router.table().check_keys(db, router.partition()),
            None => Ok(()),
        }
    }

    /// Wraps a database as a replica of the master at `master` (`host:port`, or a full
    /// `http://host:port` URI). The node rejects writes and serves `REPLICA_OK` reads;
    /// run [`follow_master`] to make it follow. The database should be empty.
    pub fn replica(db: Database, name: impl Into<String>, master: impl Into<String>) -> Self {
        let target = Target {
            addr: master.into(),
            term: 0,
        };
        Self::with_role(db, name, false, Some(target))
    }

    /// Wraps a database as a node whose role an elector decides: it
    /// starts as a replica with no master known, and [`run_election`] makes it the master
    /// or points it at the master. Run [`follow_master`] next to it. The database should be
    /// empty.
    pub fn elected(db: Database, name: impl Into<String>) -> Self {
        Self::with_role(db, name, false, None)
    }

    /// Makes this node keep the history its data belongs to (its epoch and the term of its
    /// data) in `history`, which the database's snapshots are tagged with
    /// ([`History::tag`]), and, if the database was opened from a snapshot, takes the history
    /// and the LSN that snapshot reached from it (T067): a replica then asks its master only
    /// for what follows, or for a full sync if its data is not a prefix of the master's.
    /// The data of a snapshot written while a full sync was loading is a part of the
    /// partition's: it is dropped, and the node starts empty.
    /// Open that database with [`Config::keep_due`](rations::db::Config::keep_due), or the replica
    /// lacks each record that was due when the snapshot was loaded and whose expiry the master has
    /// extended since.
    /// Call it right after building the node, before it serves.
    #[must_use]
    pub fn with_history(mut self, history: History) -> Self {
        self.epoch = history.epoch;
        self.data_term = history.data_term;
        self.loading = history.loading;
        let Some(recovered) = self.db.recovered() else {
            return self;
        };
        if recovered.tag == INCOMPLETE_TAG {
            eprintln!(
                "rations-server: {} drops the data of its snapshot: it was written while a full sync was loading",
                self.name
            );
            self.db.stop_resuming();
            self.drop_data();
            self.tracker.reset(0);
            return self;
        }
        self.recovered = true;
        // A fixed master starts a history of its own (a restart is a new epoch).
        if self.is_master() {
            // No log follows what it loaded.
            rations::registry::undo_unfinished_alters(&self.db);
        } else {
            if let Some((epoch, data_term)) = History::decode(&recovered.tag) {
                self.epoch.store(epoch, Ordering::Release);
                self.data_term.store(data_term, Ordering::Release);
                self.applied_lsn
                    .store(recovered.base_lsn, Ordering::Release);
            }
        }
        self
    }

    /// Says that the data of this node belongs to no known history (epoch 0, data term 0),
    /// which the tag of every snapshot written from now on repeats; a full sync sets both
    /// again when it is loaded.
    pub(crate) fn forget_history(&self) {
        self.epoch.store(0, Ordering::Release);
        self.data_term.store(0, Ordering::Release);
    }

    /// Keeps the records that are due for as long as the data is marked as a copy: a later change of
    /// the partition that it comes from may extend their expiry. To be called when the mark may have
    /// come or gone.
    pub(crate) fn keep_due_of_copy(&self) {
        let until = self.due_until.lock();
        self.settle_due(*until);
    }

    /// Removes the records that are due at `time` (milliseconds since the Unix epoch) from now on,
    /// and keeps those that are due later, whatever this node's clock says; `u64::MAX` leaves it to
    /// that clock. A copy of slots keeps them all.
    ///
    /// On a replica the time is its master's clock, once everything logged before is applied: what
    /// is due later may still be extended by a change on its way. On a master it is the end of its
    /// lease, or the time just before it releases it: another pod may lead after that.
    pub(crate) fn remove_due_until(&self, time: u64) {
        let mut until = self.due_until.lock();
        *until = time;
        self.settle_due(time);
    }

    /// Called with `due_until` locked, so that the last caller sees the mark as it is.
    fn settle_due(&self, until: u64) {
        let kept = self.has_copy_mark();
        self.db.keep_due_after(if kept { 0 } else { until });
    }

    /// Whether the data is marked as a copy of slots.
    pub(crate) fn has_copy_mark(&self) -> bool {
        let mark = reserved::copy_mark(self.partition);
        self.db.collection(&mark).is_ok()
    }

    /// Leaves an empty database whose log starts anew.
    pub(crate) fn drop_data(&self) {
        for name in self.db.list_collections() {
            // It can only fail because the collection is gone.
            let _ = self.db.drop_collection(&name);
        }
        self.db.forget_unfinished_alters(u64::MAX);
        self.db.reset_log(0);
        self.applied_lsn.store(0, Ordering::Release);
    }

    /// The [`apply_guard`](Self::apply_guard) for a change of role; `None` while a full sync
    /// loads. That takes as long as the master needs to send it, and leaves nothing to lead with
    /// until it is done.
    pub(crate) fn role_guard(&self) -> Option<parking_lot::MutexGuard<'_, ()>> {
        while !self.loading.load(Ordering::Acquire) {
            let wait = std::time::Duration::from_millis(10);
            if let Some(guard) = self.apply_guard.try_lock_for(wait) {
                return Some(guard);
            }
        }
        None
    }

    /// The database behind the server.
    pub fn database(&self) -> &Database {
        &self.db
    }

    /// Closes the database, which writes the final snapshot if there is a snapshot directory
    /// ([`Database::close`]). From now on the node takes no writes, and a call that still runs
    /// does not succeed, because what it writes may be missing in the snapshot: its client gets an
    /// error or no answer. Call [`stop_writes`] or [`shutdown_master`] before it, so that the
    /// writes in progress can finish.
    ///
    /// ```
    /// use rations::db::{Config, Database};
    /// use rations_server::Node;
    ///
    /// let node = Node::new(Database::new(Config::default()), "a");
    /// node.close();
    /// ```
    pub fn close(&self) {
        self.begin_drain();
        self.closed.store(true, Ordering::SeqCst);
        self.db.close();
    }

    /// `true` if this node follows a master instead of taking writes. With elections this
    /// changes over time.
    pub fn is_replica(&self) -> bool {
        !self.is_master()
    }

    /// `true` while this node is the master of its partition.
    pub fn is_master(&self) -> bool {
        self.cluster.read().master
    }

    /// The node's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The master's term this node knows: 0 for a node without elections.
    pub fn term(&self) -> u64 {
        self.cluster.read().term
    }

    /// The generation of the partition this node reports: 1 at the start,
    /// increased by every failover.
    pub fn generation(&self) -> u64 {
        self.cluster.read().generation
    }

    /// `true` while this master loads the partition's data from S3: it takes no
    /// reads or writes, feeds no replicas and reports not serving in the health service.
    pub fn is_restoring(&self) -> bool {
        self.cluster.read().restoring
    }

    /// What the latest restore found (a gap in the log, skipped snapshots) or why it is
    /// failing; empty if there is nothing to report.
    pub fn restore_note(&self) -> String {
        self.restore_note.lock().clone()
    }

    /// Why this replica last stopped following a master, also if it goes on by now; empty if it never
    /// did. The log has it too.
    pub fn replication_note(&self) -> String {
        self.replication_note.lock().clone()
    }

    /// `true` if this node may campaign for the lease: it is the master, or it was in sync
    /// at its last contact with the master.
    pub fn is_eligible(&self) -> bool {
        // Looked at here, so that no verdict of the master that is on its way can undo it.
        self.eligible.load(Ordering::Acquire) && !self.ahead_of_log.load(Ordering::Acquire)
    }

    /// The generation of every partition this node touches, for responses.
    pub(crate) fn generations(&self) -> Vec<pb::PartitionGeneration> {
        vec![pb::PartitionGeneration {
            partition: self.partition,
            generation: self.generation(),
        }]
    }

    /// What `ClusterStatus` says about the partition: who leads it and its generation.
    pub(crate) fn partition_view(&self) -> PartitionView {
        let mut view = self.quick_partition_view();
        // It looks through the database.
        view.cleaning = view.is_master && self.has_data_to_shed();
        view
    }

    /// [`partition_view`](Self::partition_view) without `cleaning`, which stays `false`: it waits
    /// for no reads or writes of the data.
    pub(crate) fn quick_partition_view(&self) -> PartitionView {
        // Before the lock, which a write also takes: a reading can wait for the system.
        let fill = self.fill();
        let own = fill.usage;
        let full = self.memory_guard.as_ref().is_some_and(|g| g.closed(fill));
        let guard = self.memory_guard.as_ref().map_or(0, |g| g.threshold(fill));
        // Before `cleaning`: whoever sees that slots have gone must also see what is left of them.
        let table = self.router.as_ref().map(|router| router.table());
        let slots = table
            .as_ref()
            .map_or(slots::SLOTS, |table| table.slots_of(self.partition));
        // Of the same table as `slots`. The new partition copies by it, also while the hand-over here
        // has not begun or waits for the slot table store.
        let given = table.as_ref().and_then(|table| table.split());
        let given = given.filter(|split| split.from == self.partition);
        let given = given.map(|split| pb::SplitStatus {
            step: pb::split_status::Step::Copying.into(),
            to: split.to,
            copied_lsn: 0,
        });
        let snapshot = snapshots::SnapshotNote::of(&self.db);
        let cluster = self.cluster.read();
        let isolated =
            cluster.lease_expired && self.paused(cluster.term, isolation::Pause::Election);
        let master = if cluster.master && !isolated {
            self.name.clone()
        } else if cluster.lease_expired {
            String::new()
        } else {
            cluster
                .leader
                .as_ref()
                .map(|leader| {
                    if leader.name.is_empty() {
                        leader.addr.clone()
                    } else {
                        leader.name.clone()
                    }
                })
                .unwrap_or_default()
        };
        let (master_lsn, replicas, memory, log_bytes, snapshot) = if cluster.master {
            let replicas = self.replica_status();
            let lsn = self.db.latest_lsn();
            (lsn, replicas, own, fill.log_bytes, snapshot)
        } else {
            // The stream establishes this lower bound in the master's LSN space.
            let applied = self.applied_lsn();
            let replica = pb::ReplicaStatus {
                node: self.name.clone(),
                lsn: applied,
                lag_ms: 0,
                in_sync: self.is_synced() && self.is_eligible(),
                memory_used_bytes: own.live_bytes,
                memory_process_bytes: own.process_bytes,
                memory_limit_bytes: own.limit_bytes,
                last_snapshot_unix_ms: snapshot.unix_ms,
                last_snapshot_error: snapshot.error,
            };
            // How much the master uses, and its snapshots, only the master knows.
            let none = snapshots::SnapshotNote::default();
            (applied, vec![replica], MemoryUsage::default(), 0, none)
        };
        PartitionView {
            is_master: cluster.master,
            term: cluster.term,
            own: fill,
            own_guard_bytes: guard,
            leads: cluster.master
                && !isolated
                && cluster
                    .valid_until
                    .is_none_or(|until| Instant::now() < until),
            waiting_for_eligible_replica: cluster.lease_expired
                && !cluster.master
                && !self.is_eligible(),
            master_lsn,
            replicas,
            memory,
            log_bytes,
            cached_bytes: if cluster.master {
                self.cached_bytes(fill)
            } else {
                0
            },
            // Only the master takes writes, so only its guard counts.
            writes_refused: cluster.master && full,
            master,
            generation: cluster.generation,
            change_reason: cluster.change_reason.clone(),
            change_unix_ms: cluster.change_unix_ms,
            change_lsn: cluster.change_lsn,
            restoring: cluster.restoring,
            split: self.split.lock().or(given).filter(|_| cluster.master),
            guard_bytes: if cluster.master { guard } else { 0 },
            slots,
            cleaning: false,
            snapshot,
        }
    }

    /// `true` while this node is the master, is not restoring and its lease has not run
    /// out.
    pub(crate) fn is_leading(&self) -> bool {
        let cluster = self.cluster.read();
        cluster.master
            && !cluster.restoring
            && cluster
                .valid_until
                .is_none_or(|until| Instant::now() < until)
    }

    /// The LSN of the master's log this replica has applied up to: every entry up to it
    /// is applied, none after. 0 on a master and on a replica that has applied nothing.
    pub fn applied_lsn(&self) -> u64 {
        self.applied_lsn.load(Ordering::Acquire)
    }

    /// `true` while this replica is in sync with its current master: it has caught up, and
    /// stays so until it disconnects, loads a snapshot or steps down. Always `false` on a master.
    /// A replica with elections that was in sync when it lost its master is no longer, but it serves
    /// `REPLICA_OK` reads and stays ready, as one in sync does, until it follows the next master.
    pub fn is_synced(&self) -> bool {
        self.synced.load(Ordering::Acquire)
    }

    /// How far [`copy_slots`] is: this node holds every change to the copied slots up to this LSN
    /// of the source's log. 0 while it copies nothing or the full sync has not been loaded, and also
    /// when it has been loaded from a source whose log is empty.
    pub fn copied_lsn(&self) -> u64 {
        self.loaded_copy().unwrap_or(0)
    }

    /// [`copied_lsn`](Self::copied_lsn), or `None` while no full sync has been loaded.
    pub(crate) fn loaded_copy(&self) -> Option<u64> {
        self.copied_next.load(Ordering::Acquire).checked_sub(1)
    }

    /// The newest LSN the S3 sink has made durable: everything up to it is in the store
    /// (0 if nothing yet, or no sink) and a restore finds it: after this partition got slots, the
    /// number stands still until the store has the new slot table too.
    pub fn last_uploaded_lsn(&self) -> u64 {
        let saved = self.table_is_saved();
        self.sink.restorable(saved)
    }

    /// How many uploads to S3 have failed.
    pub fn upload_errors(&self) -> u64 {
        self.sink.errors.load(Ordering::Relaxed)
    }

    /// The latest upload error, empty if none.
    pub fn last_upload_error(&self) -> String {
        self.sink.last_error.lock().clone()
    }

    /// The id of the history this node's data belongs to (T039): the same on a master and on
    /// the replicas that follow it, and kept by a replica that is promoted; 0 on a replica
    /// that holds nothing yet.
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    /// How many full syncs (snapshot transfers) this replica has done.
    pub fn full_syncs(&self) -> u64 {
        self.full_syncs.load(Ordering::Relaxed)
    }

    /// Ends the restore of the master of `term`: it serves from now on, and says what the
    /// restore found in `ClusterStatus`. `false` if the node no longer leads in `term` or is
    /// not restoring.
    pub(crate) fn finish_restore(&self, term: u64, note: String) -> bool {
        {
            let mut cluster = self.cluster.write();
            if !(cluster.master && cluster.term == term && cluster.restoring) {
                return false;
            }
            *self.restore_note.lock() = note;
            // The database changed under the tracker: replicas report to it afresh.
            self.tracker.reset(self.db.latest_lsn());
            cluster.restoring = false;
        }
        self.log_notify.notify_waiters();
        true
    }

    /// Refuses a write on a replica.
    pub(crate) fn check_writable(&self) -> Result<WriteGuard<'_>, Status> {
        let cluster = self.cluster.read();
        if !cluster.master {
            return Err(Status::failed_precondition(
                "this node is a replica and takes no writes; send them to the master",
            ));
        }
        if cluster.restoring {
            return Err(restoring_status());
        }
        if cluster.draining {
            return Err(Status::unavailable(
                "this master is shutting down and takes no writes; retry, another pod takes over",
            ));
        }
        // A master that cannot renew its lease must not write: another pod may lead already.
        if cluster
            .valid_until
            .is_some_and(|until| Instant::now() >= until)
        {
            return Err(Status::unavailable(
                "this master cannot renew its lease and takes no writes; retry, the partition is failing over",
            ));
        }
        // Counted while the cluster lock is still held, so a shutdown that sets `draining`
        // afterwards sees every write that was admitted before it.
        self.writing.fetch_add(1, Ordering::AcqRel);
        Ok(WriteGuard(&self.writing))
    }

    /// `locked`, or else what `lock` gives after waiting: a lock for a write that
    /// [`check_writable`](Self::check_writable) has let in. A wait, for an alter say, can be long
    /// enough for this node to lose its lease or its role, so then it is asked again.
    pub(crate) fn locked_for_write<G>(
        &self,
        locked: Option<G>,
        lock: impl FnOnce() -> G,
    ) -> Result<G, Status> {
        if let Some(locked) = locked {
            return Ok(locked);
        }
        let locked = lock();
        drop(self.check_writable()?);
        Ok(locked)
    }

    /// Refuses a call that adds data while this node is nearly full. Apart from
    /// [`check_writable`](Self::check_writable), which also decides whether a pod answers or
    /// forwards: a full master is still the one that answers. The caller has checked that this
    /// node is the master.
    ///
    /// Every refusal is counted, so ask once per call.
    pub(crate) fn check_room(&self) -> Result<(), Status> {
        let Some(guard) = &self.memory_guard else {
            return Ok(());
        };
        guard
            .check(self.partition, self.fill())
            .inspect_err(|_| _ = self.refusals.fetch_add(1, Ordering::Relaxed))
    }

    /// Checks that this node can serve a read; `replica_ok` is the read preference.
    /// A master serves both preferences; a replica only `REPLICA_OK`, and only if it is in sync or
    /// was when it lost its master. A read for the master that it answers because there is none
    /// ([`stand_in`](Self::stand_in)) counts as `REPLICA_OK`.
    pub(crate) fn check_read(&self, replica_ok: bool) -> Result<(), Status> {
        {
            let cluster = self.cluster.read();
            if cluster.master {
                return if cluster.restoring {
                    Err(restoring_status())
                } else {
                    Ok(())
                };
            }
        }
        if !replica_ok {
            return Err(Status::failed_precondition(
                "this node is a replica; read with read preference REPLICA_OK or ask the master",
            ));
        }
        if !self.is_current() {
            return Err(Status::unavailable("this replica has not caught up yet"));
        }
        Ok(())
    }
}

/// The error of a master that is still loading its data from S3.
pub(crate) fn restoring_status() -> Status {
    Status::unavailable(
        "this master is restoring the partition from S3 and takes no requests yet; retry",
    )
}

/// Whether the node is ready: a master that is not restoring, or a replica that is in sync or was
/// when it lost its master.
fn is_ready(node: &Node) -> bool {
    // In this order: a replica that is promoted is a master before it stops being the other.
    !node.is_restoring() && (node.is_current() || node.is_master())
}

/// The names in the health service that serve only while the node is ready; the first is the
/// overall status.
fn ready_services() -> [&'static str; 4] {
    use tonic::server::NamedService;
    [
        "",
        pb::data_server::DataServer::<routed::RoutedData>::NAME,
        pb::admin_server::AdminServer::<routed::RoutedAdmin>::NAME,
        pb::rations_server::RationsServer::<rations_service::RationsService>::NAME,
    ]
}

/// Keeps the health status of the overall server and of the `Data` and `Admin` services in
/// line with whether the node is ready, until `stop` turns `true`: a master that
/// is not restoring, or a replica with complete data ([`Node::is_current`]). `Replication` stays
/// serving.
async fn follow_readiness(
    node: Arc<Node>,
    reporter: tonic_health::server::HealthReporter,
    mut stop: tokio::sync::watch::Receiver<bool>,
) {
    let mut ready = is_ready(&node);
    loop {
        let now = is_ready(&node);
        if now != ready {
            ready = now;
            let status = if ready {
                tonic_health::ServingStatus::Serving
            } else {
                tonic_health::ServingStatus::NotServing
            };
            for name in ready_services() {
                reporter.set_service_status(name, status).await;
            }
        }
        tokio::select! {
            _ = stop.wait_for(|stopped| *stopped) => return,
            () = tokio::time::sleep(std::time::Duration::from_millis(20)) => {}
        }
    }
}

/// Serves the `Data`, `Admin`, `Replication` and health services of `node` on `listener` until
/// `shutdown` completes, then lets running calls finish.
///
/// It closes a connection whose client does not answer a ping: one is sent after 30 s, and has 20 s.
pub async fn serve(
    node: Arc<Node>,
    listener: TcpListener,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), tonic::transport::Error> {
    let (reporter, health) = tonic_health::server::health_reporter();
    reporter
        .set_serving::<pb::data_server::DataServer<routed::RoutedData>>()
        .await;
    reporter
        .set_serving::<pb::admin_server::AdminServer<routed::RoutedAdmin>>()
        .await;
    reporter
        .set_serving::<pb::rations_server::RationsServer<rations_service::RationsService>>()
        .await;
    reporter
        .set_serving::<pb::replication_server::ReplicationServer<replication::ReplicationService>>()
        .await;
    // A node that is not ready at the start (a fresh replica) must not answer SERVING before
    // `follow_readiness` has run once.
    if !is_ready(&node) {
        for name in ready_services() {
            reporter
                .set_service_status(name, tonic_health::ServingStatus::NotServing)
                .await;
        }
    }
    // Replication streams never end by themselves: tell them when to stop.
    let (stop_streams, stop) = tokio::sync::watch::channel(false);
    // A master that is still loading its data from S3, and a replica without complete data, are
    // not ready: the overall status and the client services follow
    // `Node::is_restoring` and `Node::is_current`. Replication stays up (it refuses by
    // itself), so peers can tell "restoring" from "gone".
    tokio::spawn(follow_readiness(
        Arc::clone(&node),
        reporter.clone(),
        stop.clone(),
    ));
    tokio::spawn(hand_over::tend(Arc::clone(&node), stop.clone()));
    tokio::spawn(free_memory::tend(Arc::clone(&node), stop.clone()));
    tokio::spawn(memory::tend(Arc::clone(&node), stop.clone()));
    let shutdown = async move {
        shutdown.await;
        let _ = stop_streams.send(true);
    };
    // tonic only sets TCP_NODELAY on listeners it builds itself. Without it, small
    // replies wait for the peer's delayed ACK (about 40 ms), which would show up as
    // latency in every `ALL` write.
    let incoming = TcpListenerStream::new(listener).map(|connection| {
        connection.inspect(|stream| {
            let _ = stream.set_nodelay(true);
        })
    });
    let times = node.call_times.lock().as_slice().into();
    let max_calls = node.max_calls;
    let (ping_after, ping_timeout) = node.keep_alive;
    let closing = Arc::clone(&node);
    let mut routes = tonic::service::Routes::new(health);
    if node.isolation.is_some() {
        routes = routes.add_service(
            pb::playground_isolation_server::PlaygroundIsolationServer::new(isolation::Control(
                Arc::clone(&node),
            )),
        );
    }
    let routes = routes
        .add_service(pb::data_server::DataServer::new(routed::RoutedData::new(
            Arc::clone(&node),
        )))
        .add_service(pb::admin_server::AdminServer::new(
            routed::RoutedAdmin::new(Arc::clone(&node)),
        ))
        .add_service(pb::rations_server::RationsServer::new(
            rations_service::RationsService::new(Arc::clone(&node)),
        ))
        .add_service(
            pb::internal_server::InternalServer::new(routed::InternalService::new(Arc::clone(
                &node,
            )))
            .max_decoding_message_size(router::MAX_FORWARDED_BYTES),
        )
        .add_service(pb::replication_server::ReplicationServer::new(
            replication::ReplicationService::new(node, stop),
        ));
    let service = error_text::ShortErrors::new(routes.prepare());
    // Inside the times, so that refusals are measured too.
    let service = call_limit::CallLimit::new(service, max_calls);
    let service = call_times::CallTimes::new(service, times);
    let service = closing::UntilClosed::new(service, closing);
    tonic::transport::Server::builder()
        .http2_keepalive_interval(Some(ping_after))
        .http2_keepalive_timeout(Some(ping_timeout))
        .serve_with_incoming_shutdown(service, incoming, shutdown)
        .await
}

#[cfg(test)]
mod history_tests {
    use super::*;

    #[test]
    fn a_snapshot_tag_says_when_the_data_has_no_history_or_is_incomplete() {
        let history = History::default();
        let node = Node::elected(Database::new(rations::db::Config::default()), "n")
            .with_history(history.clone());
        node.epoch.store(7, Ordering::Release);
        node.data_term.store(3, Ordering::Release);
        let tag = history.tag();
        let (epoch, term) = History::decode(&rations_tag(&tag)).unwrap();
        assert_eq!((epoch, term), (7, 3));
        node.forget_history();
        assert_eq!(History::decode(&rations_tag(&tag)), Some((0, 0)));
        node.loading.store(true, Ordering::Release);
        assert_eq!(rations_tag(&tag), INCOMPLETE_TAG);
        assert_eq!(History::decode(INCOMPLETE_TAG), None);
        assert_eq!(History::decode(b"other"), None);
        assert_eq!(History::decode(b"RH1short"), None);
    }

    /// The bytes a snapshot would carry: the tag is only readable through a database.
    fn rations_tag(tag: &rations::db::SnapshotTag) -> Vec<u8> {
        let db = Database::new(rations::db::Config {
            snapshot_tag: Some(tag.clone()),
            ..rations::db::Config::default()
        });
        let mut stream = Vec::new();
        db.snapshot_to(&mut stream).unwrap();
        // header: magic 8, version 4, base LSN 8, then the tag's length and bytes.
        let len = u32::from_le_bytes(stream[20..24].try_into().unwrap()) as usize;
        stream[24..24 + len].to_vec()
    }
}
