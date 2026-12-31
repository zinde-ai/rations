//! Partitions and routing: which partition owns a key, and how a pod
//! reaches the pods of the other partitions.
//!
//! A key belongs to a slot, and the [`SlotTable`] of the [`Router`] says which partition holds
//! it. The router knows the addresses of every partition's pods (in a cluster: headless Service DNS names) and
//! sends a call to the pod that can answer it:
//!
//! * a **write** or a `MASTER` read goes to the partition's master. The router does not
//!   need to be told who it is: it tries the pod that answered last, then the others, and a
//!   replica answers `FAILED_PRECONDITION` ("not the master"), so the first pod that accepts
//!   is the master. After a failover the old master is unreachable (`UNAVAILABLE`) and the
//!   next pod to try is the new master as soon as its election is won;
//! * a `REPLICA_OK` read goes to any pod of the partition (they take turns); a replica that
//!   has not caught up answers `UNAVAILABLE` and the next pod is tried.
//!
//! A connection that breaks mid-call (`UNKNOWN` or `CANCELLED`) counts as an unreachable pod
//! for reads and idempotent calls, but not for writes: the master may have applied the write,
//! so the client gets the error and decides.
//!
//! A call that finds no pod willing is tried once more after a short wait
//! ([`RouterConfig::retry_delay`]), which is how a write sent just after a master died still
//! lands when a replica takes over within that time; a longer failover (up to one lease
//! period) ends in `UNAVAILABLE` and the client retries.
//!
//! The table can be replaced while calls run ([`Router::set_table`]): a call that has started uses
//! the pods it started with, the next one the new table.
//!
//! Forwarded calls carry the metadata key [`FORWARDED`]; a pod that receives one never
//! forwards it again, so a wrongly configured cluster cannot loop. They also carry the version of
//! the sender's table, so that pods that briefly hold different ones never answer wrongly; with
//! [`Router::with_store`] a pod that lacks a table reads it at once.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use rations_proto::NOT_STARTED;
use tokio::sync::Notify;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status};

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
    peers: Vec<Vec<Channel>>,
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
        let known: HashMap<&String, &Channel> = before
            .map(|b| {
                let addresses = b.table.pods().iter().flatten();
                addresses.zip(b.peers.iter().flatten()).collect()
            })
            .unwrap_or_default();
        let mut peers = Vec::with_capacity(table.pods().len());
        for pods in table.pods() {
            let mut channels = Vec::with_capacity(pods.len());
            for address in pods {
                if let Some(&channel) = known.get(address) {
                    channels.push(channel.clone());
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
                    .tcp_nodelay(true);
                channels.push(endpoint.connect_lazy());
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
            Err(Status::unavailable(
                "the slot table is being replaced and cannot be read; try again",
            ))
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
        let channel = usize::try_from(partition)
            .ok()
            .and_then(|p| self.layout.read().peers.get(p)?.get(member).cloned())
            .ok_or_else(|| {
                Status::not_found(format!("partition {partition} has no pod {member}"))
            })?;
        call(channel).await.map_err(|mut status| {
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
        let index = usize::try_from(partition).unwrap_or(usize::MAX);
        let pods = route.layout().and_then(|l| l.peers.get(index));
        let hint = route.layout().and_then(|l| l.hints.get(index));
        let (Some(pods), Some(hint)) = (pods, hint) else {
            return Err(Status::invalid_argument(format!(
                "there is no partition {partition}"
            )));
        };
        let mut last = Status::unavailable(format!("no pod of partition {partition} answered"));
        for round in 0..2 {
            if round > 0 {
                tokio::time::sleep(self.retry_delay).await;
            }
            let start = match target {
                Target::Master => hint.load(Ordering::Relaxed),
                Target::Any => self.rotor.fetch_add(1, Ordering::Relaxed),
            };
            for step in 0..pods.len() {
                let at = (start + step) % pods.len();
                let answer = call(pods[at].clone()).await;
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
                    // The call's time is up, at this pod or at that one: no other is asked.
                    Err(status)
                        if crate::commands::keys::code_of(&status) == Code::DeadlineExceeded =>
                    {
                        return Err(Status::deadline_exceeded(status.message()));
                    }
                    Err(status)
                        if matches!(
                            status.code(),
                            Code::Unavailable | Code::FailedPrecondition
                        ) || (retry_unknown
                            && matches!(status.code(), Code::Unknown | Code::Cancelled)) =>
                    {
                        last = status;
                    }
                    Err(status) => return Err(status),
                }
            }
        }
        // Whatever the last pod said, to the caller the partition is not available now.
        Err(Status::unavailable(format!(
            "no pod of partition {partition} took the call: {}",
            last.message()
        )))
    }
}

#[cfg(test)]
mod tests {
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
}
