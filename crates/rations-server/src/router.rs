//! Partitions and routing: which partition owns a key, and how a pod
//! reaches the pods of the other partitions.
//!
//! A key belongs to a slot, and the [`SlotTable`] of the [`Router`] says which partition holds
//! it. The router knows the addresses of every partition's pods (in a cluster: headless Service DNS names) and
//! sends a call to the pod that can answer it:
//!
//! * a **write** or a read for the master goes to the partition's master. The router does not
//!   need to be told who it is: it tries the pod that answered last, then the others, and a
//!   replica answers `FAILED_PRECONDITION` ("not the master"), so the first pod that accepts
//!   is the master. After a failover the old master is unreachable (`UNAVAILABLE`) and the
//!   next pod to try is the new master as soon as its election is won;
//! * a **read for the master** that no pod answers as one (`Router::read`) goes to the replicas
//!   once more, marked with `NO_MASTER`: one that had caught up when it
//!   lost its master answers it (`crate::orphan`);
//! * a `REPLICA_OK` read goes to any pod of the partition (they take turns); a replica that
//!   has not caught up answers `UNAVAILABLE` and the next pod is tried.
//!
//! A pod that is gone may close no connection. Every connection with a call is checked with pings
//! (`PING_AFTER`), so the calls to such a pod end after a few seconds. The reads after that wait for it
//! only if it gives a sign of life at once (`PATIENCE`).
//!
//! A call for the master, such as a write, that has no answer after that time makes the router ask the
//! pod for a sign of life. Without one the pod counts as silent. The call on its way is left alone: it
//! fails with its connection, and no other pod gets it. Later ones go to the other pods of the
//! partition first (one that is not the master refuses them), and to the silent one only once it has
//! given a sign of life.
//!
//! A connection that breaks mid-call (`UNKNOWN` or `CANCELLED`) counts as an unreachable pod
//! for reads and idempotent calls, but not for writes: the master may have applied the write,
//! so the client gets the error and decides.
//!
//! A call that finds no pod willing is tried once more after a short wait
//! ([`RouterConfig::retry_delay`]), which is how a write sent just after a master died still
//! lands when a replica takes over within that time; a longer failover (about one lease
//! period) ends in `UNAVAILABLE` and the client retries.
//!
//! The table can be replaced while calls run ([`Router::set_table`]): a call that has started uses
//! the pods it started with, the next one the new table.
//!
//! Forwarded calls carry the metadata key [`FORWARDED`]; a pod that receives one never
//! forwards it again, so a wrongly configured cluster cannot loop. They also carry the version of
//! the sender's table, so that pods that briefly hold different ones never answer wrongly; with
//! [`Router::with_store`] a pod that lacks a table reads it at once.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::stream::{FuturesUnordered, StreamExt};
use parking_lot::{Mutex, RwLock};
use rations_proto::NOT_STARTED;
use tokio::sync::{watch, Notify};
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status};
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

use crate::gate::Gate;
use crate::route::Route;
use crate::slot_store::SlotStore;
use crate::slots::{slot_of, SlotSet, SlotTable, Split};

/// The metadata key that marks a call a pod forwarded to another pod. The receiver handles
/// it itself.
pub const FORWARDED: &str = "x-rations-forwarded";

/// The largest reply one pod accepts from another (T106): a partition's share of a query
/// (its documents, groups or parts) or a forwarded request's reply travels in one message,
/// which tonic would otherwise cap at 4 MiB. Clients' own messages keep the 4 MiB limit.
pub const MAX_INTERNAL_MESSAGE_BYTES: usize = 1 << 30;

/// The largest request one pod accepts from another. A client's write of up to 4 MiB is a little
/// larger when it is forwarded, up to twice its size if it is all empty fields.
pub(crate) const MAX_FORWARDED_BYTES: usize = 9 << 20;

/// After how much silence a pod asks another one that it has a call to for a sign, and how long it
/// waits for that before it gives up the connection and the calls on it.
pub(crate) const PING_AFTER: Duration = Duration::from_secs(2);
pub(crate) const PING_TIMEOUT: Duration = Duration::from_secs(3);

/// How long a read waits for a sign of life from a pod that could not be reached, before the others
/// are asked too. Also how long a call for the master has no answer before its pod is asked for a sign
/// of life, and how long the pod then has to give one.
const PATIENCE: Duration = Duration::from_millis(500);

/// How long after a health check whose connection broke the next one is sent: that connection is gone
/// by then.
const CHECK_AGAIN_AFTER: Duration = Duration::from_millis(10);

/// The partition that owns `key` in the first slot table of `partitions` partitions:
/// `slot_of(key) mod partitions`. `partitions` of 0 counts as 1.
///
/// ```
/// use rations_server::router::partition_of;
///
/// // The same key always lands in the same partition, and every partition is below P.
/// assert_eq!(partition_of("lamp", 3), partition_of("lamp", 3));
/// assert!(partition_of("lamp", 3) < 3);
/// assert_eq!(partition_of("lamp", 1), 0);
/// // CRC-32 of "123456789" is 0xCBF43926.
/// assert_eq!(partition_of("123456789", 16), 0xCBF4_3926 % 16);
/// ```
pub fn partition_of(key: &str, partitions: u32) -> u32 {
    slot_of(key) % partitions.max(1)
}

/// The cluster layout as one pod sees it.
#[derive(Clone, Debug)]
pub struct RouterConfig {
    /// The partition this pod belongs to.
    pub partition: u32,
    /// The addresses (`host:port`, or a full `http://host:port` URI) of the pods of every
    /// partition; the position is the partition number, so the length is `P`.
    pub peers: Vec<Vec<String>>,
    /// The partition of each slot; `None`: as in the first table of a cluster
    /// ([`SlotTable::first`]).
    pub slots: Option<Vec<u32>>,
    /// The version of the table that `peers` and `slots` make (default 1).
    pub version: u64,
    /// Whether slots have changed owner since the first table of the cluster, so that this pod may
    /// find records of slots that its partition no longer holds (default `false`). Slots that are
    /// not where a first table puts them have, whatever this says.
    pub moved: bool,
    /// The split under way, if there is one ([`SlotTable::split`]). Needs `slots`.
    pub split: Option<Split>,
    /// How long to wait before trying the pods of a partition a second time when none
    /// would take a call (default 300 ms).
    pub retry_delay: Duration,
    /// The longest a forwarded call may take (default 35 s, a little above the default ack
    /// timeout).
    pub request_timeout: Duration,
    /// This pod's position among the pods of its partition in `peers`, if known: an
    /// aggregation cursor's id names the pod that keeps it (T111).
    pub member: Option<usize>,
}

impl RouterConfig {
    /// A layout with the default timing.
    pub fn new(partition: u32, peers: Vec<Vec<String>>) -> Self {
        Self {
            partition,
            peers,
            slots: None,
            version: 1,
            moved: false,
            split: None,
            retry_delay: Duration::from_millis(300),
            request_timeout: Duration::from_secs(35),
            member: None,
        }
    }

    /// The layout of `table`, with the default timing.
    pub fn of_table(partition: u32, table: &SlotTable) -> Self {
        Self {
            slots: Some(table.slots().to_vec()),
            version: table.version(),
            moved: table.has_moved(),
            split: table.split().cloned(),
            ..Self::new(partition, table.pods().to_vec())
        }
    }
}

/// The cluster layout is not usable.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RouterError(pub String);

impl fmt::Display for RouterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for RouterError {}

/// Which pod of a partition a call needs.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Target {
    /// The master.
    Master,
    /// Any pod.
    Any,
}

/// Reaches the pods of every partition. See the module docs.
#[derive(Debug)]
pub struct Router {
    partition: u32,
    /// Replaced as a whole when the table changes.
    layout: RwLock<Arc<Layout>>,
    /// Hands out the next pod for `Any` calls.
    rotor: AtomicUsize,
    retry_delay: Duration,
    request_timeout: Duration,
    /// This pod's own address, as the first table lists it, if known.
    own: Option<String>,
    store: Option<Store>,
    /// When the last read of the store for a call began, and whether it succeeded. Locked during
    /// one.
    read_at: tokio::sync::Mutex<Option<(Instant, bool)>>,
    /// Holds writes and questions reads while slots change owner.
    pub(crate) gate: Gate,
    /// Woken when there is something for `hand_over::tend` to do.
    pub(crate) changed: Notify,
    marks: Mutex<Marks>,
}

/// What the database's rule on leaving records ([`Database::set_leaving`]) stands for.
///
/// [`Database::set_leaving`]: rations::db::Database::set_leaving
#[derive(Debug, Default)]
struct Marks {
    /// The slots whose records are marked; `None`: not known, or no rule.
    slots: Option<Arc<SlotSet>>,
    /// Cloned into every read over all keys.
    reads: Arc<()>,
}

/// Where the router reads a newer table.
struct Store(Arc<dyn SlotStore>);

impl fmt::Debug for Store {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Store")
    }
}

/// A slot table and the connections to the pods it lists.
#[derive(Debug)]
pub(crate) struct Layout {
    pub(crate) table: Arc<SlotTable>,
    peers: Vec<Vec<Peer>>,
    /// Per partition: the position of the pod that last accepted a master call.
    hints: Vec<AtomicUsize>,
    /// This pod's position among the pods of its partition, if known.
    member: Option<usize>,
    /// The slots that this pod's partition does not hold.
    foreign: Arc<SlotSet>,
    /// Whether there may be records of such slots, which reads over all keys leave out: the
    /// partition held more slots before.
    hides: AtomicBool,
}

/// A pod that the slot table lists.
#[derive(Clone, Debug)]
struct Peer {
    channel: Channel,
    /// Whether the connection to it failed at the last read that [`Router::read`] sent there.
    broken: Arc<AtomicBool>,
    /// What [`Router::call`] knows of its silence.
    silence: Arc<Mutex<Silence>>,
}

/// Whether a pod is silent, for the calls that are for the master.
#[derive(Debug, Default)]
struct Silence {
    /// It gave no sign of life at the last check, and none since.
    silent: bool,
    /// Whether it has answered a call since the last check began.
    answered: bool,
    /// Tells the result of the check under way. There is only one at a time, so the last result is that
    /// of the newest check.
    check: Option<watch::Receiver<Option<bool>>>,
}

impl Peer {
    fn is_silent(&self) -> bool {
        self.silence.lock().silent
    }

    /// Asks the pod for a sign of life, or joins the check under way, and notes the result. The check
    /// goes on when nobody waits for it. An answer to a call that comes meanwhile is a sign of life too.
    fn check(&self) -> impl Future<Output = bool> {
        let mut silence = self.silence.lock();
        let under_way = silence.check.clone();
        let mut told = under_way.unwrap_or_else(|| {
            let (tell, told) = watch::channel(None);
            silence.answered = false;
            silence.check = Some(told.clone());
            let (channel, silence) = (self.channel.clone(), Arc::clone(&self.silence));
            tokio::spawn(async move {
                let alive = is_alive(channel).await;
                let mut silence = silence.lock();
                let alive = alive || silence.answered;
                silence.silent = !alive;
                silence.check = None;
                tell.send_replace(Some(alive));
            });
            told
        });
        drop(silence);
        async move {
            let alive = told.wait_for(Option::is_some).await;
            alive.is_ok_and(|alive| *alive == Some(true))
        }
    }

    /// Waits for the `answer` of this pod to a call for the master. If it takes long, or the caller
    /// gives up before, the pod is asked for a sign of life meanwhile.
    async fn watched<T>(
        &self,
        answer: impl Future<Output = Result<T, Status>>,
    ) -> Result<T, Status> {
        let mut unanswered = Unanswered(Some(self));
        let mut answer = std::pin::pin!(answer);
        let answer = match tokio::time::timeout(PATIENCE, &mut answer).await {
            Ok(answer) => answer,
            Err(_) => {
                drop(unanswered.0.take().map(Self::check));
                answer.await
            }
        };
        unanswered.0 = None;
        let from_the_pod = |status: &Status| {
            !is_broken(status) && crate::commands::keys::code_of(status) != Code::DeadlineExceeded
        };
        if answer.as_ref().err().is_none_or(from_the_pod) {
            let mut silence = self.silence.lock();
            silence.silent = false;
            silence.answered = true;
        }
        answer
    }
}

/// A call that its caller may give up before the pod has answered: then the pod is asked for a sign of
/// life. Otherwise callers with little time would never find out that it is silent.
struct Unanswered<'a>(Option<&'a Peer>);

impl Drop for Unanswered<'_> {
    fn drop(&mut self) {
        // Without a runtime the process is ending.
        if let (Some(peer), Ok(_)) = (self.0, tokio::runtime::Handle::try_current()) {
            drop(peer.check());
        }
    }
}

impl Layout {
    /// The layout of `table`, with the connections of `before` to the pods it lists too. The
    /// others are made when first used.
    fn new(
        table: SlotTable,
        before: Option<&Self>,
        partition: u32,
        own: Option<&str>,
        request_timeout: Duration,
    ) -> Result<Self, RouterError> {
        let index = usize::try_from(partition).unwrap_or(usize::MAX);
        let Some(siblings) = table.pods().get(index) else {
            return Err(RouterError(format!(
                "this pod's partition {partition} is not among the {} partitions",
                table.partitions()
            )));
        };
        let member = own.and_then(|own| siblings.iter().position(|pod| pod == own));
        let known: HashMap<&String, &Peer> = before
            .map(|b| {
                let addresses = b.table.pods().iter().flatten();
                addresses.zip(b.peers.iter().flatten()).collect()
            })
            .unwrap_or_default();
        let mut peers = Vec::with_capacity(table.pods().len());
        for pods in table.pods() {
            let mut channels = Vec::with_capacity(pods.len());
            for address in pods {
                if let Some(&peer) = known.get(address) {
                    channels.push(peer.clone());
                    continue;
                }
                let uri = if address.contains("://") {
                    address.clone()
                } else {
                    format!("http://{address}")
                };
                let endpoint = Endpoint::from_shared(uri)
                    .map_err(|e| RouterError(format!("bad address {address:?}: {e}")))?
                    .connect_timeout(Duration::from_secs(2))
                    .timeout(request_timeout)
                    .http2_keep_alive_interval(PING_AFTER)
                    .keep_alive_timeout(PING_TIMEOUT)
                    .tcp_nodelay(true);
                channels.push(Peer {
                    channel: endpoint.connect_lazy(),
                    broken: Arc::default(),
                    silence: Arc::default(),
                });
            }
            peers.push(channels);
        }
        // A position past the pods that are left starts over at one of them.
        let hint = |p: usize| {
            let old = before.and_then(|b| b.hints.get(p));
            AtomicUsize::new(old.map_or(0, |h| h.load(Ordering::Relaxed)))
        };
        let hides = match before {
            Some(before) => {
                let mut slots = before.table.slots().iter().zip(table.slots());
                before.hides.load(Ordering::SeqCst)
                    || slots.any(|(&old, &new)| old == partition && new != partition)
            }
            None => table.is_holder(partition) && table.has_moved(),
        };
        Ok(Self {
            hides: AtomicBool::new(hides),
            foreign: Arc::new(table.foreign_to(partition)),
            hints: (0..peers.len()).map(hint).collect(),
            table: Arc::new(table),
            peers,
            member,
        })
    }
}

impl Router {
    /// Builds a router for `config`. The connections are made when first used. Must be
    /// called inside a tokio runtime.
    ///
    /// Fails if the slot table is not valid ([`SlotTable::new`]: a partition without a pod,
    /// more than 5040 partitions), an address is not valid, or `config.partition` is not one
    /// of the partitions.
    pub fn new(config: RouterConfig) -> Result<Self, RouterError> {
        // A position past the partition's pods names none of them.
        let own = config.member.and_then(|member| {
            let partition = usize::try_from(config.partition).ok()?;
            config.peers.get(partition)?.get(member).cloned()
        });
        let table = match config.slots {
            None => SlotTable::first(config.peers)?,
            Some(slots) => SlotTable::new(config.version, slots, config.peers)?,
        };
        let table = match config.moved {
            true => table.since_moved(),
            false => table,
        };
        let table = match config.split {
            Some(split) => table.splitting(split)?,
            None => table,
        };
        let layout = Layout::new(
            table,
            None,
            config.partition,
            own.as_deref(),
            config.request_timeout,
        )?;
        Ok(Self {
            partition: config.partition,
            layout: RwLock::new(Arc::new(layout)),
            rotor: AtomicUsize::new(0),
            retry_delay: config.retry_delay,
            request_timeout: config.request_timeout,
            own,
            store: None,
            read_at: tokio::sync::Mutex::new(None),
            gate: Gate::default(),
            changed: Notify::new(),
            marks: Mutex::default(),
        })
    }

    /// Reads the table from `store` when another pod turns out to have a newer one. Without a store
    /// such a call fails until [`set_table`](Self::set_table) gives the router that table.
    pub fn with_store(mut self, store: Arc<dyn SlotStore>) -> Self {
        self.store = Some(Store(store));
        self
    }

    /// Where the table is kept, if this router was told.
    pub(crate) fn store(&self) -> Option<&Arc<dyn SlotStore>> {
        self.store.as_ref().map(|Store(store)| store)
    }

    /// Reads the store if this router's table is older than `version`. If the read fails, the table
    /// stays.
    pub(crate) async fn refresh(&self, version: u64) {
        self.read_unless(|| self.layout.read().table.version() >= version)
            .await;
    }

    /// As [`refresh`](Self::refresh), before what a master with the table of `version` sent is
    /// applied. Fails if this router has a store and still an older table.
    pub(crate) async fn follow(&self, version: u64) -> Result<(), String> {
        if self.store.is_none() {
            return Ok(());
        }
        self.refresh(version).await;
        let own = self.table().version();
        if own < version {
            return Err(format!(
                "the master uses version {version} of the slot table, and this pod cannot read one \
                 after version {own}"
            ));
        }
        Ok(())
    }

    /// Before the answer of a read of `keys`, or of all if `None`: while it is in doubt whether
    /// this router's table still says who holds them ([`Gate::in_doubt_about`]), reads the store.
    /// The caller then checks the table again.
    pub(crate) async fn settle(&self, keys: Option<&[&str]>) -> Result<(), Status> {
        if self.read_unless(|| !self.gate.in_doubt_about(keys)).await {
            Ok(())
        } else {
            Err(unsettled())
        }
    }

    /// As [`settle`](Self::settle) for a pod that answers in place of its master, which would know of
    /// its own changes of the table: reads the store if a partition waits for slots, as no others
    /// change their owner.
    pub(crate) async fn settle_moving(&self) -> Result<(), Status> {
        let settled = || {
            let table = self.table();
            !table.has_waiting() && table.split().is_none()
        };
        // Without a store nobody changes the table.
        if self.store.is_none() || self.read_unless(settled).await {
            Ok(())
        } else {
            Err(unsettled())
        }
    }

    /// Reads the store unless `known`. Calls that ask meanwhile share one read. `false` if it
    /// failed, if the table it gave cannot be used, or if there is no store.
    async fn read_unless(&self, known: impl Fn() -> bool) -> bool {
        let asked = Instant::now();
        if known() {
            return true;
        }
        let Some(store) = self.store() else {
            return false;
        };
        let mut read_at = self.read_at.lock().await;
        if known() {
            return true;
        }
        // A read that began after this call asked has seen all there is to see.
        if let Some((_, read)) = read_at.filter(|&(at, _)| at >= asked) {
            return read;
        }
        let now = Instant::now();
        let read = match store.read().await {
            // A table that cannot be used is reported by `follow_table`.
            Ok(Some(table)) => self.set_table(table).is_ok(),
            Ok(None) => true,
            Err(_) => false,
        };
        *read_at = Some((now, read));
        read
    }

    /// Whether reads over all keys leave out the marked records.
    pub(crate) fn hides(&self) -> bool {
        self.layout.read().hides.load(Ordering::SeqCst)
    }

    /// Reads over all keys show every record from now on. Gives what the reads before hold.
    pub(crate) fn show_all(&self) -> Arc<()> {
        self.layout.read().hides.store(false, Ordering::SeqCst);
        std::mem::take(&mut self.marks.lock().reads)
    }

    /// The slots whose records have to be marked before a read over all keys, if they are not.
    pub(crate) fn unmarked(&self) -> Option<Arc<SlotSet>> {
        let layout = self.layout();
        let hides = layout.hides.load(Ordering::SeqCst);
        (hides && !self.is_marked(&layout.foreign)).then(|| Arc::clone(&layout.foreign))
    }

    /// Runs `delete`, which deletes marked records, if the marks are those of the present table; no
    /// other one is used meanwhile. `None` if they are not. `delete` must not use this router.
    pub(crate) fn with_marks_of_table<T>(&self, delete: impl FnOnce() -> T) -> Option<T> {
        let layout = self.layout.read();
        let marked = layout.hides.load(Ordering::SeqCst) && self.is_marked(&layout.foreign);
        marked.then(delete)
    }

    pub(crate) fn is_marked(&self, slots: &SlotSet) -> bool {
        self.marks.lock().slots.as_deref() == Some(slots)
    }

    pub(crate) fn set_marked(&self, slots: Option<Arc<SlotSet>>) {
        self.marks.lock().slots = slots;
    }

    /// To be held during a read over all keys; `None` if records have to be marked first.
    pub(crate) fn reading(&self) -> Option<Arc<()>> {
        // Before the look at the marks, which only a hand-over ahead of its table changes else.
        let reads = Arc::clone(&self.marks.lock().reads);
        self.unmarked().is_none().then_some(reads)
    }

    pub(crate) fn layout(&self) -> Arc<Layout> {
        Arc::clone(&self.layout.read())
    }

    /// Routes by `table` from now on, if its version is above the present one's; `false` if it
    /// is not. Must be called inside a tokio runtime.
    ///
    /// Fails, and keeps the present table, if an address is not valid or this pod's partition is
    /// not in `table`.
    pub fn set_table(&self, table: SlotTable) -> Result<bool, RouterError> {
        let mut layout = self.layout.write();
        if table.version() <= layout.table.version() {
            return Ok(false);
        }
        let next = Layout::new(
            table,
            Some(&layout),
            self.partition,
            self.own.as_deref(),
            self.request_timeout,
        )?;
        *layout = Arc::new(next);
        drop(layout);
        self.changed.notify_waiters();
        Ok(true)
    }

    /// The number of partitions, `P`.
    pub fn partitions(&self) -> u32 {
        self.layout.read().table.partitions()
    }

    /// The table that says which partition holds a key, as it is now.
    pub fn table(&self) -> Arc<SlotTable> {
        Arc::clone(&self.layout.read().table)
    }

    /// The partition of the pod this router belongs to.
    pub fn partition(&self) -> u32 {
        self.partition
    }

    /// The partition that owns `key`.
    pub fn partition_of(&self, key: &str) -> u32 {
        self.layout.read().table.partition_of(key)
    }

    /// This pod's position among the pods of its partition, if known
    /// ([`RouterConfig::member`]).
    pub fn member(&self) -> Option<usize> {
        self.layout.read().member
    }

    /// How many pods `partition` has (0 for a partition that does not exist).
    pub(crate) fn pods(&self, partition: u32) -> usize {
        usize::try_from(partition)
            .ok()
            .and_then(|p| self.layout.read().peers.get(p).map(Vec::len))
            .unwrap_or(0)
    }

    /// Runs `call` once against pod `member` of `partition`, whatever its role: for state
    /// only that pod keeps (an aggregation cursor, T111). Fails with `NOT_FOUND` if there
    /// is no such pod. An error does not say that the call was not started, whatever the pod
    /// says: that is between it and this one.
    pub(crate) async fn call_pod<T, F, Fut>(
        &self,
        partition: u32,
        member: usize,
        call: F,
    ) -> Result<T, Status>
    where
        F: FnOnce(Channel) -> Fut,
        Fut: Future<Output = Result<T, Status>>,
    {
        let peer = usize::try_from(partition)
            .ok()
            .and_then(|p| self.layout.read().peers.get(p)?.get(member).cloned())
            .ok_or_else(|| {
                Status::not_found(format!("partition {partition} has no pod {member}"))
            })?;
        call(peer.channel).await.map_err(|mut status| {
            status.metadata_mut().remove(NOT_STARTED);
            status
        })
    }

    /// Runs `call` against the pods of `partition` until one takes it: the pod that answered
    /// last first for a master call, the next in turn for an `Any` call. A pod that is
    /// unreachable, not the master (`FAILED_PRECONDITION`) or not ready (`UNAVAILABLE`) is
    /// skipped; any other error is the answer (`UNKNOWN` and `CANCELLED` too, unless
    /// `retry_unknown`: for calls that can safely be repeated). A call that ran out of time is
    /// `DEADLINE_EXCEEDED`. If no pod takes the call, it is tried once
    /// more after the retry delay, and the last error is returned.
    ///
    /// A pod that is silent gets a master call only after the others, and after a sign of life
    /// ([`Peer::check`]).
    ///
    /// The pods are those of `route`, by which `call` must mark its request ([`Route::mark`]). If
    /// one refuses that table as too old, no other is asked, and `route` is stale from then on.
    pub(crate) async fn call<T, F, Fut>(
        &self,
        route: &Route,
        partition: u32,
        target: Target,
        retry_unknown: bool,
        call: F,
    ) -> Result<T, Status>
    where
        F: Fn(Channel) -> Fut,
        Fut: Future<Output = Result<T, Status>>,
    {
        let (pods, hint) = pods_of(route, partition)?;
        let mut last = Status::unavailable("none answered");
        for round in 0..2 {
            if round > 0 {
                tokio::time::sleep(self.retry_delay).await;
            }
            let start = match target {
                Target::Master => hint.load(Ordering::Relaxed),
                Target::Any => self.rotor.fetch_add(1, Ordering::Relaxed),
            };
            let in_turn = (0..pods.len()).map(|step| (start + step) % pods.len());
            let (silent, others): (Vec<usize>, Vec<usize>) =
                in_turn.partition(|&at| target == Target::Master && pods[at].is_silent());
            let silent = silent.into_iter().map(|at| (at, true));
            for (at, silent) in others.into_iter().map(|at| (at, false)).chain(silent) {
                if silent && !pods[at].check().await {
                    last = Status::unavailable("a pod gives no sign of life");
                    continue;
                }
                let answer = call(pods[at].channel.clone());
                let answer = match target {
                    Target::Master => pods[at].watched(answer).await,
                    Target::Any => answer.await,
                };
                if let Some(stale) = answer.as_ref().err().and_then(|s| route.refused(s)) {
                    return Err(stale);
                }
                match answer {
                    Ok(answer) => {
                        if target == Target::Master {
                            hint.store(at, Ordering::Relaxed);
                        }
                        return Ok(answer);
                    }
                    Err(status) => last = skipped(status, retry_unknown)?,
                }
            }
        }
        Err(none_took_it(partition, &last))
    }

    /// Runs the read `call` on the master of `partition`, which is looked for as
    /// [`call`](Self::call) does. If no pod answers as the master, the replicas are asked once more,
    /// with `true` for `call`: it then marks its request ([`Route::mark_read`]), and one that has lost
    /// its master itself answers.
    ///
    /// A pod that gave no answer may still be the master: the connection broke, or it has not
    /// answered yet and could not be reached the last time. So it is asked for a sign of life
    /// ([`is_alive`]) first. With one, its answer to the read is waited for, and no replica is asked to
    /// stand in. Only the newest check of a pod counts.
    pub(crate) async fn read<T, F, Fut>(
        &self,
        route: &Route,
        partition: u32,
        call: F,
    ) -> Result<T, Status>
    where
        F: Fn(Channel, bool) -> Fut,
        Fut: Future<Output = Result<T, Status>>,
    {
        let (pods, hint) = pods_of(route, partition)?;
        let mut last = Status::unavailable("none answered");
        let ask = |at: usize, no_master: bool| {
            let answer = call(pods[at].channel.clone(), no_master);
            async move { (at, no_master, answer.await) }
        };
        // `checks` counts those of the pod in this round.
        let look = |at: usize, checks: &mut usize, after: Duration| {
            *checks += 1;
            let (number, channel) = (*checks, pods[at].channel.clone());
            async move {
                tokio::time::sleep(after).await;
                // On a task of its own, which ends the check also when the read needs it no more. A pod
                // that gets many calls that are cancelled closes the connection.
                let alive = tokio::spawn(is_alive(channel)).await;
                (at, number, alive.unwrap_or(false))
            }
        };
        for round in 0..2 {
            if round > 0 {
                tokio::time::sleep(self.retry_delay).await;
            }
            let start = hint.load(Ordering::Relaxed);
            let mut to_ask: VecDeque<usize> = (0..pods.len())
                .map(|step| (start + step) % pods.len())
                .collect();
            let mut found = vec![Found::Nothing; pods.len()];
            // Each lost pod is asked only once more, so that the round ends.
            let mut asked_again = vec![false; pods.len()];
            let mut checks = vec![0; pods.len()];
            let (mut asked, mut looks) = (FuturesUnordered::new(), FuturesUnordered::new());
            loop {
                if !found.contains(&Found::Awaited) && !found.contains(&Found::Checked) {
                    if let Some(at) = to_ask.pop_front() {
                        found[at] = Found::Awaited;
                        asked.push(ask(at, false));
                        if pods[at].broken.load(Ordering::Relaxed) {
                            looks.push(look(at, &mut checks[at], Duration::ZERO));
                        }
                    } else if let Some(at) = found.iter().position(|&f| f == Found::Replica) {
                        // Every pod was asked for a master, and those without an answer give no sign.
                        found[at] = Found::Awaited;
                        asked.push(ask(at, true));
                    } else if found.contains(&Found::Refused) {
                        // A silent pod may be back by then, or a replica have noticed that its master
                        // is gone.
                        if !found.contains(&Found::Silent) {
                            break;
                        }
                        for (at, found) in found.iter_mut().enumerate() {
                            match found {
                                Found::Silent => {
                                    *found = Found::Awaited;
                                    looks.push(look(at, &mut checks[at], PATIENCE));
                                }
                                Found::Refused => *found = Found::Replica,
                                _ => {}
                            }
                        }
                    }
                }
                let (at, no_master, answer) = tokio::select! {
                    // Before the signs of life: an answer says more.
                    biased;
                    Some(answered) = asked.next() => answered,
                    Some((at, number, alive)) = looks.next() => {
                        // An older check says nothing about the connection that came after it.
                        if number != checks[at] {
                            continue;
                        }
                        match (found[at], alive) {
                            (Found::Awaited, true) => pods[at].broken.store(false, Ordering::Relaxed),
                            (Found::Awaited, false) => found[at] = Found::Silent,
                            (Found::Checked, true) => {
                                found[at] = Found::Nothing;
                                to_ask.push_back(at);
                            }
                            (Found::Checked, false) => found[at] = Found::Nothing,
                            // It has answered meanwhile.
                            _ => {}
                        }
                        continue;
                    }
                    else => break,
                };
                if let Some(stale) = answer.as_ref().err().and_then(|s| route.refused(s)) {
                    return Err(stale);
                }
                let broken = answer.as_ref().err().is_some_and(is_broken);
                pods[at].broken.store(broken, Ordering::Relaxed);
                match answer {
                    Ok(answer) => {
                        if !no_master {
                            hint.store(at, Ordering::Relaxed);
                        }
                        return Ok(answer);
                    }
                    Err(status) => last = skipped(status, true)?,
                }
                found[at] = if no_master {
                    Found::Refused
                } else if last.code() == Code::FailedPrecondition {
                    Found::Replica
                } else if broken && !asked_again[at] {
                    asked_again[at] = true;
                    looks.push(look(at, &mut checks[at], Duration::ZERO));
                    Found::Checked
                } else {
                    Found::Nothing
                };
            }
        }
        Err(none_took_it(partition, &last))
    }
}

/// What [`Router::read`] knows of a pod in one round.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Found {
    /// Not asked yet, or of no use in this round.
    Nothing,
    /// It has the read, and its answer is waited for.
    Awaited,
    /// It has the read, and gave no sign of life.
    Silent,
    /// The connection with the read broke, and it is asked for a sign of life.
    Checked,
    /// It said that it is not the master.
    Replica,
    /// It would not stand in for the master.
    Refused,
}

/// Whether the pod answers a health check within [`PATIENCE`], whatever it says. A check whose
/// connection breaks is sent again in that time: it may have gone out on one that was ending already.
/// A pod that cannot be connected to is not alive.
async fn is_alive(channel: Channel) -> bool {
    let mut health = HealthClient::new(channel);
    let check = async {
        loop {
            match health.check(HealthCheckRequest::default()).await {
                Err(status) if has_lost_connection(&status) => {
                    tokio::time::sleep(CHECK_AGAIN_AFTER).await;
                }
                Err(status) => return !is_broken(&status),
                Ok(_) => return true,
            }
        }
    };
    tokio::time::timeout(PATIENCE, check).await.unwrap_or(false)
}

fn unsettled() -> Status {
    Status::unavailable("the slot table is being replaced and cannot be read; try again")
}

/// The pods of `partition` by `route`, and the position of the one that is probably the master.
fn pods_of(route: &Route, partition: u32) -> Result<(&[Peer], &AtomicUsize), Status> {
    let index = usize::try_from(partition).unwrap_or(usize::MAX);
    let pods = route.layout().and_then(|l| l.peers.get(index));
    let hint = route.layout().and_then(|l| l.hints.get(index));
    pods.map(Vec::as_slice)
        .zip(hint)
        .ok_or_else(|| Status::invalid_argument(format!("there is no partition {partition}")))
}

/// The failure of a call at one pod, if the next one is to be asked; `Err` if it is the answer. With
/// `idempotent` a call that may have been carried out is repeated too.
fn skipped(status: Status, idempotent: bool) -> Result<Status, Status> {
    // The call's time is up, at this pod or at that one: no other is asked.
    if crate::commands::keys::code_of(&status) == Code::DeadlineExceeded {
        return Err(Status::deadline_exceeded(status.message()));
    }
    // The pod had the call, as with any connection that breaks, which tonic calls UNKNOWN.
    if !idempotent && timed_out(&status) {
        return Err(Status::unknown(
            "connection lost: the pod has gone silent, and may have carried out the call",
        ));
    }
    match status.code() {
        Code::Unavailable | Code::FailedPrecondition => Ok(status),
        Code::Unknown | Code::Cancelled if idempotent => Ok(status),
        _ => Err(status),
    }
}

/// Whether `status` is from the connection to a pod and not from that pod. A call whose time is up
/// says nothing about the connection.
fn is_broken(status: &Status) -> bool {
    crate::commands::keys::code_of(status) != Code::DeadlineExceeded
        && (std::error::Error::source(status).is_some()
            || matches!(status.code(), Code::Unknown | Code::Cancelled))
}

/// Whether `status` is from a connection that was there and ended, and not from a failure to connect.
fn has_lost_connection(status: &Status) -> bool {
    let broke = matches!(status.code(), Code::Unknown | Code::Cancelled);
    std::error::Error::source(status).is_some() && is_broken(status) && (broke || timed_out(status))
}

/// Whether the pings of a connection were not answered ([`PING_TIMEOUT`]). Tonic gives such a call the
/// code of one that never began.
fn timed_out(status: &Status) -> bool {
    let mut cause = std::error::Error::source(status);
    while let Some(error) = cause {
        // The type is private to hyper.
        if error.to_string() == "keep-alive timed out" {
            return true;
        }
        cause = error.source();
    }
    false
}

/// Whatever the last pod said, to the caller the partition is not available now.
fn none_took_it(partition: u32, last: &Status) -> Status {
    Status::unavailable(format!(
        "no pod of partition {partition} took the call: {}",
        last.message()
    ))
}

#[cfg(test)]
mod tests {
    use tonic_health::pb::health_server::{Health, HealthServer};
    use tonic_health::pb::HealthCheckResponse;

    use super::*;

    #[test]
    fn keys_are_spread_over_the_partitions_by_crc32() {
        let mut seen = [0usize; 3];
        for i in 0..300 {
            seen[partition_of(&format!("key{i}"), 3) as usize] += 1;
        }
        assert!(seen.iter().all(|&n| n > 60), "{seen:?}");
        assert_eq!(partition_of("anything", 0), 0);
    }

    #[tokio::test]
    async fn a_bad_layout_is_refused() {
        let ok = vec![vec!["a:1".to_owned()], vec!["b:1".to_owned()]];
        assert!(Router::new(RouterConfig::new(1, ok.clone())).is_ok());
        assert!(Router::new(RouterConfig::new(2, ok)).is_err());
        assert!(Router::new(RouterConfig::new(0, vec![])).is_err());
        assert!(Router::new(RouterConfig::new(0, vec![vec![]])).is_err());
    }

    /// A pod that starts may have records of slots that its partition gave away.
    #[tokio::test]
    async fn a_router_that_starts_after_a_hand_over_hides_what_may_be_left() {
        let pods = vec![vec!["a:1".to_owned()], vec!["b:1".to_owned()]];
        let first = SlotTable::first(pods.clone()).unwrap();
        let one = SlotTable::first(pods[..1].to_vec()).unwrap();
        let waiting = one.with_pods(pods).unwrap();
        let odd: Vec<u32> = (0..crate::SLOTS).filter(|slot| slot % 2 == 1).collect();
        let start: Vec<u32> = (0..crate::SLOTS / 2).collect();
        let hides = |table: &SlotTable| {
            let router = Router::new(RouterConfig::of_table(0, table)).unwrap();
            router.hides()
        };
        assert!(!hides(&first) && !hides(&waiting));
        for slots in [odd, start] {
            assert!(hides(&waiting.with_moved(&slots, 1).unwrap()));
        }
    }

    #[tokio::test]
    async fn a_table_that_cannot_be_used_settles_nothing() {
        use crate::slot_store::MemorySlotStore;
        let first = SlotTable::first(vec![vec!["a:1".to_owned()]]).unwrap();
        let bad = first.with_pods(vec![vec!["not an address".to_owned()]]);
        let store = Arc::new(MemorySlotStore::default());
        store.replace(None, &bad.unwrap()).await.unwrap();
        let router = Router::new(RouterConfig::of_table(0, &first)).unwrap();
        let router = router.with_store(store);
        router.gate.question();
        let refused = router.settle(None).await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable);
        assert!(refused.message().contains("cannot be read"), "{refused}");
    }

    /// A pod that starts during a split takes part in it.
    #[tokio::test]
    async fn a_router_starts_with_the_split_of_its_table() {
        let pods = vec![vec!["a:1".to_owned()], vec!["b:1".to_owned()]];
        let one = SlotTable::first(pods[..1].to_vec()).unwrap();
        let split = Split {
            from: 0,
            to: 1,
            slots: vec![1, 3],
        };
        let table = one.with_pods(pods).unwrap().with_split(split).unwrap();
        let router = Router::new(RouterConfig::of_table(1, &table)).unwrap();
        assert_eq!(*router.table(), table);
    }

    #[tokio::test]
    async fn a_newer_table_replaces_the_routes_and_keeps_this_pods_place() {
        let pods = |list: &[&[&str]]| -> Vec<Vec<String>> {
            let strings = |pods: &&[&str]| pods.iter().map(|p| (*p).to_owned()).collect();
            list.iter().map(strings).collect()
        };
        let slots = vec![0; crate::SLOTS as usize];
        let table = |version, list| SlotTable::new(version, slots.clone(), pods(list)).unwrap();
        let first = table(3, &[&["a:1", "b:1"]]);
        let mut config = RouterConfig::of_table(0, &first);
        config.member = Some(1);
        let router = Router::new(config).unwrap();
        assert_eq!(*router.table(), first);
        router.layout().hints[0].store(1, Ordering::Relaxed);

        // Not newer: nothing changes.
        for version in [2, 3] {
            assert!(!router.set_table(table(version, &[&["c:1"]])).unwrap());
        }
        // This pod moved in the list, and there is a partition more.
        let next = table(4, &[&["b:1", "a:1", "c:1"], &["d:1"]]);
        assert!(router.set_table(next.clone()).unwrap());
        assert_eq!(*router.table(), next);
        assert_eq!((router.partitions(), router.member()), (2, Some(0)));
        assert_eq!((router.pods(0), router.pods(1), router.pods(2)), (3, 1, 0));
        assert_eq!(router.layout().hints[0].load(Ordering::Relaxed), 1);
        // A table that cannot be used leaves the present one.
        assert!(router.set_table(table(5, &[&["not an address"]])).is_err());
        assert_eq!(router.table().version(), 4);
        // Not listed, then listed again.
        assert!(router.set_table(table(6, &[&["a:1"]])).unwrap());
        assert_eq!(router.member(), None);
        assert!(router.set_table(table(7, &[&["a:1", "b:1"]])).unwrap());
        assert_eq!(router.member(), Some(1));
    }

    #[tokio::test]
    async fn a_call_skips_pods_that_are_not_the_master_and_remembers_the_one_that_is() {
        let router = Router::new(RouterConfig {
            retry_delay: Duration::from_millis(1),
            ..RouterConfig::new(
                0,
                vec![
                    vec!["a:1".into(), "b:1".into(), "c:1".into()],
                    vec!["d:1".into()],
                ],
            )
        })
        .unwrap();
        let tried = std::sync::atomic::AtomicUsize::new(0);
        // The call "succeeds" only on the third pod: `Channel` has no identity, so count.
        let answer = router
            .call(&router.route(), 0, Target::Master, true, |_| async {
                let n = tried.fetch_add(1, Ordering::SeqCst);
                if n % 3 == 2 {
                    Ok(n)
                } else {
                    Err(Status::failed_precondition("a replica"))
                }
            })
            .await
            .unwrap();
        assert_eq!(answer, 2);
        // The next master call starts at the pod that worked.
        assert_eq!(router.layout().hints[0].load(Ordering::Relaxed), 2);
        // Other errors are the answer at once; unavailable everywhere is tried twice.
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let err = router
            .call(&router.route(), 0, Target::Any, true, |_| async {
                calls.fetch_add(1, Ordering::SeqCst);
                Err::<(), _>(Status::unavailable("down"))
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(calls.load(Ordering::SeqCst), 6);
        let err = router
            .call(&router.route(), 0, Target::Any, true, |_| async {
                Err::<(), _>(Status::not_found("no such collection"))
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        assert_eq!(
            router
                .call(&router.route(), 7, Target::Any, true, |_| async { Ok(()) })
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }

    /// The address of a pod that takes connections and says nothing.
    async fn silent_pod() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((connection, _)) = listener.accept().await {
                held.push(connection);
            }
        });
        address
    }

    async fn forward(channel: Channel) -> Result<(), Status> {
        let request = crate::pb::ForwardRequest::default();
        let mut client = crate::pb::internal_client::InternalClient::new(channel);
        client.forward(request).await.map(drop)
    }

    /// The pod that went silent may have carried it out.
    #[tokio::test]
    async fn a_write_to_a_pod_that_goes_silent_is_not_sent_to_another() {
        let pods = vec![silent_pod().await, silent_pod().await];
        let router = Router::new(RouterConfig::new(0, vec![pods])).unwrap();
        let sent = AtomicUsize::new(0);
        let start = Instant::now();
        let lost = router
            .call(&router.route(), 0, Target::Master, false, |channel| {
                sent.fetch_add(1, Ordering::SeqCst);
                forward(channel)
            })
            .await
            .unwrap_err();
        assert!(start.elapsed() < PING_AFTER + PING_TIMEOUT * 2);
        assert_eq!(lost.code(), Code::Unknown, "{lost}");
        assert_eq!(sent.load(Ordering::SeqCst), 1);
    }

    /// A pod whose health service takes writes too: checks of the service [`WRITE`]. While it is not
    /// `well` it answers nothing, and keeps its connections.
    #[derive(Clone)]
    struct Scripted {
        master: bool,
        /// How long a write takes.
        takes: Duration,
        well: watch::Sender<bool>,
        writes: Arc<AtomicUsize>,
    }

    const WRITE: &str = "write";

    #[tonic::async_trait]
    impl Health for Scripted {
        type WatchStream = tonic::codegen::BoxStream<HealthCheckResponse>;

        async fn check(
            &self,
            request: tonic::Request<HealthCheckRequest>,
        ) -> Result<tonic::Response<HealthCheckResponse>, Status> {
            let is_write = request.into_inner().service == WRITE;
            if is_write {
                self.writes.fetch_add(1, Ordering::SeqCst);
            }
            let _ = self.well.subscribe().wait_for(|&well| well).await;
            if is_write && !self.master {
                return Err(Status::failed_precondition("a replica"));
            }
            if is_write {
                tokio::time::sleep(self.takes).await;
            }
            Ok(tonic::Response::new(HealthCheckResponse::default()))
        }

        async fn watch(
            &self,
            _: tonic::Request<HealthCheckRequest>,
        ) -> Result<tonic::Response<Self::WatchStream>, Status> {
            Err(Status::unimplemented("not used"))
        }
    }

    impl Scripted {
        /// A router to a master whose writes take that long, and to a replica.
        async fn pair(takes: Duration) -> (Router, [Self; 2]) {
            let pods = [true, false].map(|master| Self {
                master,
                takes,
                well: watch::Sender::new(true),
                writes: Arc::default(),
            });
            let mut addresses = Vec::new();
            for pod in &pods {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                addresses.push(listener.local_addr().unwrap().to_string());
                let incoming = tonic::transport::server::TcpIncoming::from(listener);
                let server =
                    tonic::transport::Server::builder().add_service(HealthServer::new(pod.clone()));
                tokio::spawn(server.serve_with_incoming(incoming));
            }
            let router = Router::new(RouterConfig::new(0, vec![addresses])).unwrap();
            (router, pods)
        }

        fn writes(pods: &[Self; 2]) -> [usize; 2] {
            pods.each_ref().map(|pod| pod.writes.load(Ordering::SeqCst))
        }
    }

    async fn write(router: &Router) -> Result<(), Status> {
        let write = |channel| async move {
            let request = HealthCheckRequest {
                service: WRITE.to_owned(),
            };
            HealthClient::new(channel).check(request).await.map(drop)
        };
        router
            .call(&router.route(), 0, Target::Master, false, write)
            .await
    }

    /// It waits for a replica, for example.
    #[tokio::test]
    async fn a_slow_master_keeps_its_writes() {
        let (router, pods) = Scripted::pair(PATIENCE * 4).await;
        let later = async {
            // The check of the first one has ended.
            tokio::time::sleep(PATIENCE * 3).await;
            assert!(!router.layout().peers[0][0].is_silent());
            write(&router).await
        };
        let (first, later) = tokio::join!(write(&router), later);
        first.unwrap();
        later.unwrap();
        assert_eq!(Scripted::writes(&pods), [2, 0]);
    }

    /// The check begins, then the pod answers a write, and the check ends without an answer.
    #[tokio::test]
    async fn an_answer_during_a_health_check_is_a_sign_of_life() {
        let pods = vec![silent_pod().await];
        let router = Router::new(RouterConfig::new(0, vec![pods])).unwrap();
        let pod = router.layout().peers[0][0].clone();
        let check = pod.check();
        router
            .call(&router.route(), 0, Target::Master, false, |_| async {
                Ok(())
            })
            .await
            .unwrap();
        assert!(check.await);
        assert!(!pod.is_silent(), "the check won over the newer answer");
        // That answer says nothing about the time of a later check.
        assert!(!pod.check().await);
        assert!(pod.is_silent());
    }

    #[tokio::test]
    async fn a_master_that_is_back_gets_writes_again() {
        let (router, pods) = Scripted::pair(Duration::ZERO).await;
        write(&router).await.unwrap();
        assert_eq!(Scripted::writes(&pods), [1, 0]);

        pods[0].well.send_replace(false);
        // Its caller gives up before the router would look.
        let hangs = tokio::time::timeout(PATIENCE / 2, write(&router)).await;
        assert!(hangs.is_err());
        let start = Instant::now();
        while !router.layout().peers[0][0].is_silent() {
            assert!(start.elapsed() < PATIENCE * 4, "nobody noticed");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let refused = write(&router).await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable);
        // The replica was asked in both rounds, and the silent pod not at all.
        assert_eq!(Scripted::writes(&pods), [2, 2]);

        pods[0].well.send_replace(true);
        write(&router).await.unwrap();
        assert_eq!(Scripted::writes(&pods), [3, 3]);
        // Now it is the first again.
        write(&router).await.unwrap();
        assert_eq!(Scripted::writes(&pods), [4, 3]);
    }

    /// The pod `0` is silent, `1` is a replica that stands in once its turn has come.
    #[tokio::test]
    async fn a_read_waits_only_once_for_a_pod_that_is_silent() {
        let pods = vec![silent_pod().await, "a:1".to_owned()];
        let router = Router::new(RouterConfig::new(0, vec![pods])).unwrap();
        let took = async || {
            let (start, asked) = (Instant::now(), AtomicUsize::new(0));
            let route = router.route();
            let read = router.read(&route, 0, |channel, no_master| {
                let first = asked.fetch_add(1, Ordering::SeqCst) == 0;
                async move {
                    match (first, no_master) {
                        (true, _) => forward(channel).await,
                        (_, true) => Ok(()),
                        (_, false) => Err(Status::failed_precondition("a replica")),
                    }
                }
            });
            read.await.unwrap();
            start.elapsed()
        };
        // It may be a master that is slow, until the connection is given up.
        assert!(took().await >= PING_AFTER);
        assert!(took().await < PING_AFTER);
    }

    /// The others refuse at once, but the master only takes its time.
    #[tokio::test]
    async fn a_slow_master_answers_a_read_and_no_replica_stands_in() {
        let pods = vec!["a:1".to_owned(), "b:1".to_owned()];
        let router = Router::new(RouterConfig::new(0, vec![pods])).unwrap();
        let (route, asked) = (router.route(), AtomicUsize::new(0));
        let read = router.read(&route, 0, |_, no_master| {
            let first = asked.fetch_add(1, Ordering::SeqCst) == 0;
            async move {
                assert!(!no_master, "a replica was asked to stand in");
                if first {
                    return Err(Status::failed_precondition("a replica"));
                }
                tokio::time::sleep(PATIENCE * 2).await;
                Ok("the master")
            }
        });
        assert_eq!(read.await.unwrap(), "the master");
        assert_eq!(router.layout().hints[0].load(Ordering::Relaxed), 1);
    }

    /// The address of a pod that gives signs of life and has no other service.
    async fn living_pod() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let (_, health) = tonic_health::server::health_reporter();
        let incoming = tonic::transport::server::TcpIncoming::from(listener);
        let server = tonic::transport::Server::builder().add_service(health);
        tokio::spawn(server.serve_with_incoming(incoming));
        address
    }

    /// The replica `1` would stand in at once. The master could not be reached by the last read.
    #[tokio::test]
    async fn a_master_that_is_back_answers_a_read_however_long_it_takes() {
        let pods = vec![living_pod().await, "a:1".to_owned()];
        let router = Router::new(RouterConfig::new(0, vec![pods])).unwrap();
        router.layout().peers[0][0]
            .broken
            .store(true, Ordering::Relaxed);
        let (route, asked) = (router.route(), AtomicUsize::new(0));
        let read = router.read(&route, 0, |_, no_master| {
            let first = asked.fetch_add(1, Ordering::SeqCst) == 0;
            async move {
                assert!(!no_master, "a replica was asked to stand in");
                if !first {
                    return Err(Status::failed_precondition("a replica"));
                }
                tokio::time::sleep(PATIENCE * 2).await;
                Ok("the master")
            }
        });
        assert_eq!(read.await.unwrap(), "the master");
        assert!(!router.layout().peers[0][0].broken.load(Ordering::Relaxed));
    }

    /// Only the connection was lost, so the master `0` gets the read again.
    #[tokio::test]
    async fn a_master_whose_connection_broke_is_asked_again_before_a_replica_stands_in() {
        let pods = vec![living_pod().await, "a:1".to_owned()];
        let router = Router::new(RouterConfig::new(0, vec![pods])).unwrap();
        let (route, asked) = (router.route(), AtomicUsize::new(0));
        let read = router.read(&route, 0, |_, no_master| {
            let turn = asked.fetch_add(1, Ordering::SeqCst);
            async move {
                assert!(!no_master, "a replica was asked to stand in");
                match turn {
                    0 => Err(Status::unknown("transport error")),
                    1 => Err(Status::failed_precondition("a replica")),
                    _ => Ok("the master"),
                }
            }
        });
        assert_eq!(read.await.unwrap(), "the master");
        assert_eq!(router.layout().hints[0].load(Ordering::Relaxed), 0);
    }

    /// A pod that fails its first health check after `first_fails`, as if the connection had broken,
    /// and is well from then on.
    struct Recovering {
        first_fails: Duration,
        checks: Arc<AtomicUsize>,
    }

    /// How long a [`Recovering`] pod takes to answer a later health check.
    const CHECK_TAKES: Duration = Duration::from_millis(100);

    #[tonic::async_trait]
    impl Health for Recovering {
        type WatchStream = tonic::codegen::BoxStream<HealthCheckResponse>;

        async fn check(
            &self,
            _: tonic::Request<HealthCheckRequest>,
        ) -> Result<tonic::Response<HealthCheckResponse>, Status> {
            if self.checks.fetch_add(1, Ordering::SeqCst) == 0 {
                tokio::time::sleep(self.first_fails).await;
                return Err(Status::unknown("transport error"));
            }
            tokio::time::sleep(CHECK_TAKES).await;
            Ok(tonic::Response::new(HealthCheckResponse::default()))
        }

        async fn watch(
            &self,
            _: tonic::Request<HealthCheckRequest>,
        ) -> Result<tonic::Response<Self::WatchStream>, Status> {
            Err(Status::unimplemented("not used"))
        }
    }

    /// The master `0` was marked as out of reach, so its first health check goes with the read, and both
    /// fail. That failure may come at once, during the second check, or when the master has the read
    /// again.
    #[tokio::test]
    async fn a_sign_of_life_from_before_the_connection_broke_does_not_count() {
        for first_fails in [Duration::ZERO, CHECK_TAKES / 2, CHECK_TAKES * 2] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let master = listener.local_addr().unwrap().to_string();
            let checks = Arc::new(AtomicUsize::new(0));
            let health = HealthServer::new(Recovering {
                first_fails,
                checks: Arc::clone(&checks),
            });
            let incoming = tonic::transport::server::TcpIncoming::from(listener);
            let server = tonic::transport::Server::builder().add_service(health);
            tokio::spawn(server.serve_with_incoming(incoming));

            let pods = vec![master, "a:1".to_owned()];
            let router = Router::new(RouterConfig::new(0, vec![pods])).unwrap();
            router.layout().peers[0][0]
                .broken
                .store(true, Ordering::Relaxed);
            let (route, asked) = (router.route(), AtomicUsize::new(0));
            let read = router.read(&route, 0, |_, no_master| {
                let turn = asked.fetch_add(1, Ordering::SeqCst);
                let checks = Arc::clone(&checks);
                async move {
                    assert!(!no_master, "a replica was asked to stand in");
                    match turn {
                        0 => {
                            while checks.load(Ordering::SeqCst) == 0 {
                                tokio::time::sleep(Duration::from_millis(1)).await;
                            }
                            Err(Status::unknown("transport error"))
                        }
                        // Its answer takes a way over the network: what broke at the master is known first.
                        1 => {
                            tokio::time::sleep(CHECK_TAKES / 5).await;
                            Err(Status::failed_precondition("a replica"))
                        }
                        _ => {
                            tokio::time::sleep(CHECK_TAKES * 3).await;
                            Ok("the master")
                        }
                    }
                }
            });
            assert_eq!(read.await.unwrap(), "the master");
            assert_eq!(asked.load(Ordering::SeqCst), 3, "{first_fails:?}");
        }
    }

    /// The time for a sign of life is the same, however often the connection breaks meanwhile.
    #[tokio::test]
    async fn a_pod_that_closes_every_connection_or_takes_none_is_not_alive() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let taken = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&taken);
        let pod = tokio::spawn(async move {
            while let Ok((connection, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::SeqCst);
                drop(connection);
            }
        });
        let channel = || {
            let endpoint = Endpoint::from_shared(format!("http://{address}"));
            endpoint.unwrap().connect_lazy()
        };
        let start = Instant::now();
        assert!(!is_alive(channel()).await);
        assert!(start.elapsed() < PATIENCE * 2);
        assert!(taken.load(Ordering::SeqCst) > 1, "it was asked only once");

        pod.abort();
        assert!(pod.await.unwrap_err().is_cancelled());
        let start = Instant::now();
        assert!(!is_alive(channel()).await);
        assert!(start.elapsed() < PATIENCE, "waited for a pod that is gone");
    }

    #[test]
    fn a_call_whose_time_is_up_does_not_make_a_pod_unreachable() {
        assert!(!is_broken(&Status::cancelled("Timeout expired")));
        assert!(!is_broken(&Status::unavailable("a replica")));
        assert!(is_broken(&Status::unknown("transport error")));
    }
}
