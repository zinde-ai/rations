//! Partitions are added and split while writers, readers and expiry run and pods are killed. A
//! model of every key knows what a read may answer at each moment, so a lost, duplicated or stale
//! record shows in the first answer that has it.
//!
//! `cargo test` runs a few seeds; `make soak` runs many, and measures what a split costs.
//! A seed fixes the shape of the cluster, the writes, the kills and the faults of the table's store.
//! It does not fix how the threads interleave, so a failure may take a few runs of its seed.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Display;
use std::net::{SocketAddr, TcpListener as StdListener};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::stream::{FuturesUnordered, StreamExt};
use parking_lot::Mutex;
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations_server::pb::{self, rations_client::RationsClient};
use rations_server::{
    follow_master, follow_table, join_cluster, run_election, run_splits, serve, AckConfig,
    AckLevel, ElectionConfig, History as LogHistory, Holder, MemoryElector, MemorySlotStore, Node,
    Replaced, Router, SlotStore, SlotStoreError, SlotTable,
};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tonic::transport::Channel;
use tonic::Status;

mod support;

use support::typed_seed::{numeric_sortable, tag, IndexSpec};

const RENEW: Duration = Duration::from_millis(100);
/// How long a master that is about to be killed goes on without renewing: its replicas report a
/// few times meanwhile, so their verdicts name its last renewal. A master that dies before that is
/// not replaced (docs/SPEC.md, section 8.3).
const KILL_SETTLE: Duration = Duration::from_millis(300);
/// How long anything the test waits for may take.
const LIMIT: Duration = Duration::from_secs(120);
/// The longest that a call may stay without any answer.
const CALL: Duration = Duration::from_secs(30);
/// The clock that the pods take expiry times from counts whole milliseconds and is another one than
/// the test's.
const CLOCKS: Duration = Duration::from_millis(50);
/// After a write of unknown outcome its key is left alone for so long that it has either happened by
/// then or never will: longer than a write is held and than its acks are waited for.
const SETTLE: Duration = Duration::from_secs(8);
/// After this long a replica has the word of a new master whether it is in sync.
const VERDICT: Duration = Duration::from_millis(300);
const WRITERS: usize = 4;
const KEYS_PER_WRITER: usize = 120;
const CATS: u64 = 5;
const GROUPS: usize = 7;

/// Random numbers from a seed (splitmix64).
struct Rng(u64);

impl Rng {
    fn new(seed: u64, stream: u64) -> Self {
        let mut rng = Self(seed ^ stream.wrapping_mul(0xA24B_AED4_963E_E407));
        rng.next();
        rng
    }

    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, end: u64) -> u64 {
        self.next() % end
    }

    fn index(&mut self, len: usize) -> usize {
        self.below(len as u64) as usize
    }

    fn millis(&mut self, end: u64) -> Duration {
        Duration::from_millis(self.below(end))
    }
}

// ------------------------------------------------------------------ the model

/// When a record goes: at a moment that the pod chose, between these two.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Expiry {
    from: Instant,
    to: Instant,
}

/// A record that a key may have.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct Record {
    /// The number of the write that set it, which `cat` follows from.
    n: Option<u64>,
    /// What was counted up.
    c: Option<i64>,
    expiry: Option<Expiry>,
}

impl Record {
    fn may_be_gone_by(&self, at: Instant) -> bool {
        self.expiry.is_some_and(|e| e.from <= at + CLOCKS)
    }

    fn may_be_there_at(&self, at: Instant) -> bool {
        self.expiry.is_none_or(|e| at < e.to + CLOCKS)
    }
}

/// Which records a read asks for.
#[derive(Clone, Copy, Debug)]
enum Part {
    All,
    Cat(u64),
    /// Those with an `n`: one that was only counted up has none.
    Numbered,
}

impl Part {
    fn has(self, n: Option<u64>) -> bool {
        match self {
            Part::All => true,
            Part::Cat(cat) => n.is_some_and(|n| n % CATS == cat),
            Part::Numbered => n.is_some(),
        }
    }
}

/// What a key may hold; `None`: nothing.
type State = Option<Record>;

#[derive(Clone, Copy, Debug)]
enum Op {
    Set(u64),
    Increment,
    Delete,
    Expire(u64),
    Persist,
}

/// What a pod said of a write that it acknowledged.
#[derive(Clone, Copy, Debug)]
enum Reply {
    Done,
    Counted(i64),
    Applied(bool),
    Deleted(u64),
}

impl Op {
    /// What this write finds in place of `state` and what it makes of that, applied at a moment
    /// between `from` and `to`.
    fn apply(self, state: State, from: Instant, to: Instant) -> Vec<(State, State)> {
        let mut before = Vec::new();
        match state {
            None => before.push(None),
            Some(record) => {
                if record.may_be_there_at(from) {
                    before.push(Some(record));
                }
                if record.may_be_gone_by(to) {
                    before.push(None);
                }
            }
        }
        let after = |state: State| match self {
            Op::Set(n) => Some(Record {
                n: Some(n),
                ..state.unwrap_or_default()
            }),
            Op::Increment => {
                let record = state.unwrap_or_default();
                Some(Record {
                    c: Some(record.c.unwrap_or(0) + 1),
                    ..record
                })
            }
            Op::Delete => None,
            Op::Expire(seconds) => state.map(|record| {
                let lasts = Duration::from_secs(seconds);
                let expiry = Some(Expiry {
                    from: from + lasts,
                    to: to + lasts,
                });
                Record { expiry, ..record }
            }),
            Op::Persist => state.map(|record| Record {
                expiry: None,
                ..record
            }),
        };
        let both = |found: State| (found, after(found));
        before.into_iter().map(both).collect()
    }

    /// Whether a pod answers so when the write finds `found` and leaves `after`.
    fn fits(self, reply: Reply, found: State, after: State) -> bool {
        match (self, reply) {
            (Op::Increment, Reply::Counted(value)) => after.is_some_and(|r| r.c == Some(value)),
            (Op::Expire(_), Reply::Applied(applied)) => found.is_some() == applied,
            // Only a record that was to expire is changed by it.
            (Op::Persist, Reply::Applied(applied)) => {
                found.is_some_and(|r| r.expiry.is_some()) == applied
            }
            (Op::Delete, Reply::Deleted(count)) => u64::from(found.is_some()) == count,
            (Op::Set(_), Reply::Done) => true,
            _ => false,
        }
    }
}

/// What a key may hold, from each moment on.
#[derive(Debug)]
struct KeyHistory(Vec<(Instant, Vec<State>)>);

impl KeyHistory {
    fn now(&self) -> &[State] {
        &self.0.last().unwrap().1
    }

    /// What it may have held at any moment between the two.
    fn between(&self, from: Instant, to: Instant) -> impl Iterator<Item = &State> {
        let start = self.0.partition_point(|(at, _)| *at <= from);
        let end = self.0.partition_point(|(at, _)| *at <= to);
        let entries = &self.0[start.saturating_sub(1)..end.max(1)];
        entries.iter().flat_map(|(_, states)| states)
    }
}

/// A write that was sent.
struct Sent {
    key: String,
    op: Op,
    at: Instant,
    before: Vec<State>,
}

/// What a pod showed of a record.
#[derive(Debug, Eq, PartialEq)]
struct Seen {
    n: Option<u64>,
    c: Option<i64>,
}

impl Seen {
    fn of(key: &str, fields: &[pb::Field]) -> Result<Self, String> {
        let mut seen = Self { n: None, c: None };
        let mut cat = None;
        for field in fields {
            let value = String::from_utf8_lossy(&field.value).into_owned();
            match field.name.as_str() {
                "n" => seen.n = value.parse().ok(),
                "c" => seen.c = value.parse().ok(),
                "cat" => cat = Some(value),
                name => return Err(format!("{key} has a field {name}")),
            }
        }
        if cat != seen.n.map(cat_of) {
            return Err(format!("{key} is torn: {fields:?}"));
        }
        Ok(seen)
    }
}

fn cat_of(n: u64) -> String {
    format!("c{}", n % CATS)
}

/// Everything the writers have done, by key.
struct Model(Mutex<BTreeMap<String, KeyHistory>>);

impl Model {
    fn new() -> Self {
        let start = Instant::now();
        let keys = (0..WRITERS).flat_map(|w| (0..KEYS_PER_WRITER).map(move |i| key(w, i)));
        let histories = keys.map(|key| (key, KeyHistory(vec![(start, vec![None])])));
        Self(Mutex::new(histories.collect()))
    }

    /// Before the write is sent: from now on its outcome may show.
    fn send(&self, key: &str, op: Op) -> Sent {
        let mut keys = self.0.lock();
        let history = keys.get_mut(key).unwrap();
        let at = Instant::now();
        let before = history.now().to_vec();
        history.0.push((at, with(&before, op, at, at + LIMIT)));
        Sent {
            key: key.to_owned(),
            op,
            at,
            before,
        }
    }

    /// It was acknowledged: nothing else can be there any more.
    fn acknowledged(&self, sent: &Sent, reply: Reply) -> Result<(), String> {
        let mut keys = self.0.lock();
        let history = keys.get_mut(&sent.key).unwrap();
        let now = Instant::now();
        let mut states = Vec::new();
        for &state in &sent.before {
            for (found, after) in sent.op.apply(state, sent.at, now) {
                if sent.op.fits(reply, found, after) && !states.contains(&after) {
                    states.push(after);
                }
            }
        }
        if states.is_empty() {
            return Err(format!(
                "{} to {}: {reply:?} is wrong, it was one of {:?}",
                op_name(sent.op),
                sent.key,
                sent.before
            ));
        }
        history.0.push((now, states));
        Ok(())
    }

    /// It failed: it may have happened, or do so until [`SETTLE`] is over.
    fn unknown(&self, sent: &Sent) {
        let mut keys = self.0.lock();
        let history = keys.get_mut(&sent.key).unwrap();
        let now = Instant::now();
        let states = with(&sent.before, sent.op, sent.at, now + SETTLE);
        history.0.push((now, states));
    }

    /// Whether `key` may have shown this, to a read that lasted from `from` to `to`.
    fn check(&self, key: &str, seen: Option<&Seen>, from: Instant, to: Instant) -> Check {
        let keys = self.0.lock();
        let Some(history) = keys.get(key) else {
            return Err(format!("{key} was never written"));
        };
        check(key, history, seen, Part::All, from, to)
    }

    /// Checks an answer over all keys of `part`: no key twice, none missing, none that should
    /// not be there. `None` for a key that is listed without its fields.
    fn check_all(
        &self,
        answer: Vec<(String, Option<Seen>)>,
        part: Part,
        from: Instant,
        to: Instant,
    ) -> Check {
        let mut found = BTreeMap::new();
        for (key, seen) in answer {
            if seen.as_ref().is_some_and(|seen| !part.has(seen.n)) {
                return Err(format!("{key} is no answer to {part:?}: {seen:?}"));
            }
            if found.contains_key(&key) {
                return Err(format!("{key} is there twice"));
            }
            found.insert(key, seen);
        }
        for (key, history) in self.0.lock().iter() {
            match found.remove(key) {
                Some(Some(seen)) => check(key, history, Some(&seen), part, from, to)?,
                Some(None) => {
                    let there = |s: &State| s.is_some_and(|r| r.may_be_there_at(from));
                    if !history.between(from, to).any(there) {
                        return Err(format!("{key} is listed, {}", expected(history, from, to)));
                    }
                }
                None => check(key, history, None, part, from, to)?,
            }
        }
        match found.first_key_value() {
            Some((key, _)) => Err(format!("{key} was never written")),
            None => Ok(()),
        }
    }

    /// Whether `key` may have had this long to live.
    fn check_ttl(&self, key: &str, ttl: pb::KeyTtlResponse, from: Instant, to: Instant) -> Check {
        let keys = self.0.lock();
        let history = &keys[key];
        let left = Duration::from_millis(ttl.remaining_ms);
        let fits = |state: &State| match (state, ttl.found, ttl.has_expiry) {
            (None, found, _) => !found,
            (Some(record), false, _) => record.may_be_gone_by(to),
            (Some(record), true, false) => record.expiry.is_none(),
            (Some(record), true, true) => record
                .expiry
                .is_some_and(|e| from + left <= e.to + CLOCKS && e.from <= to + left + CLOCKS),
        };
        if history.between(from, to).any(fits) {
            return Ok(());
        }
        let expected = expected(history, from, to);
        Err(format!("the expiry of {key} is {ttl:?}, {expected}"))
    }
}

type Check = Result<(), String>;

/// `before`, and what `op` makes of it.
fn with(before: &[State], op: Op, from: Instant, to: Instant) -> Vec<State> {
    let mut states = before.to_vec();
    for &state in before {
        for (_, after) in op.apply(state, from, to) {
            if !states.contains(&after) {
                states.push(after);
            }
        }
    }
    states
}

fn check(
    key: &str,
    history: &KeyHistory,
    seen: Option<&Seen>,
    part: Part,
    from: Instant,
    to: Instant,
) -> Check {
    let fits = |state: &State| match (state, seen) {
        (None, seen) => seen.is_none(),
        (Some(record), None) => record.may_be_gone_by(to) || !part.has(record.n),
        (Some(record), Some(seen)) => {
            record.may_be_there_at(from) && (record.n, record.c) == (seen.n, seen.c)
        }
    };
    if history.between(from, to).any(fits) {
        return Ok(());
    }
    let expected = expected(history, from, to);
    Err(format!("{key} is {seen:?}, {expected}"))
}

/// For a message: what a key may have held, with times relative to the end of the read.
fn expected(history: &KeyHistory, from: Instant, to: Instant) -> String {
    let relative = |at: Instant| match at.checked_duration_since(to) {
        Some(after) => format!("+{after:?}"),
        None => format!("-{:?}", to - at),
    };
    let show = |state: &State| match state {
        None => "nothing".to_owned(),
        Some(r) => {
            let expiry = r.expiry.map(|e| (relative(e.from), relative(e.to)));
            format!("n {:?} c {:?} until {expiry:?}", r.n, r.c)
        }
    };
    let list = |states: &mut dyn Iterator<Item = &State>| -> Vec<String> {
        let mut shown: Vec<String> = states.map(show).collect();
        shown.dedup();
        shown
    };
    let last = history.0.iter().rev().take(8).rev();
    let last: Vec<String> = last
        .map(|(at, states)| format!("{}: {:?}", relative(*at), list(&mut states.iter())))
        .collect();
    format!(
        "not one of {:?}, in a read of {:?}; its last changes: {last:#?}",
        list(&mut history.between(from, to)),
        to - from
    )
}

fn op_name(op: Op) -> String {
    format!("{op:?}")
}

fn key(writer: usize, i: usize) -> String {
    format!("w:{writer}:{i}")
}

// ------------------------------------------------------------------ the store of the table

/// The store of the slot table, as slow and unreliable as an API can be when slots change owner.
struct Store {
    held: Arc<MemorySlotStore>,
    /// When it answers again.
    away: Mutex<Option<Instant>>,
    rng: Mutex<Rng>,
    /// Without faults it answers at once.
    faults: bool,
    /// How many of the next changes that move slots it refuses, whatever the seed says.
    refusals: AtomicU64,
    /// How often it refused a change, went away or lost its answer.
    hiccups: AtomicU64,
    /// A change that gives slots another owner has clones of it from the moment it is sent until it is
    /// written and the pod that sent it has the answer, or is dead.
    moving: Arc<()>,
    /// Told when a pod is about to move slots, and to which partition.
    switches: mpsc::UnboundedSender<u32>,
    /// Where the change arrives, whatever becomes of the pod that sent it.
    api: Handle,
    log: Arc<Log>,
}

impl Store {
    fn check(&self) -> Result<(), SlotStoreError> {
        let away = self.away.lock().is_some_and(|until| Instant::now() < until);
        match away {
            true => Err(SlotStoreError("away".into())),
            false => Ok(()),
        }
    }

    /// Whether slots change their owner right now.
    fn moves(&self) -> bool {
        Arc::strong_count(&self.moving) > 1
    }

    async fn table(&self) -> SlotTable {
        self.held.read().await.unwrap().unwrap()
    }
}

#[tonic::async_trait]
impl SlotStore for Store {
    async fn read(&self) -> Result<Option<SlotTable>, SlotStoreError> {
        self.check()?;
        self.held.read().await
    }

    async fn newer(&self, version: u64) -> Result<SlotTable, SlotStoreError> {
        let table = self.held.newer(version).await?;
        self.check()?;
        Ok(table)
    }

    async fn replace(
        &self,
        read: Option<u64>,
        table: &SlotTable,
    ) -> Result<Replaced, SlotStoreError> {
        self.check()?;
        let before = self.held.read().await?;
        let moves = before.is_some_and(|before| before.slots() != table.slots());
        if !moves {
            return self.held.replace(read, table).await;
        }
        let moving = Arc::clone(&self.moving);
        let to = table.holders().last().copied().unwrap_or_default();
        let _ = self.switches.send(to);
        if !self.faults {
            return self.held.replace(read, table).await;
        }
        let (fault, before, after, away) = {
            let mut rng = self.rng.lock();
            let away = rng.millis(3500);
            (rng.below(8), rng.millis(120), rng.millis(120), away)
        };
        let mut left = self.refusals.load(Ordering::SeqCst);
        let refused = loop {
            let Some(less) = left.checked_sub(1) else {
                break false;
            };
            match self.refusals.compare_exchange_weak(
                left,
                less,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break true,
                Err(actual) => left = actual,
            }
        };
        let fault = if refused { 0 } else { fault };
        self.log.say(format!("slots move to {to}, fault {fault}"));
        self.hiccups
            .fetch_add(u64::from(fault < 3), Ordering::Relaxed);
        if fault == 0 {
            return Err(SlotStoreError("not written".into()));
        }
        let (held, next) = (Arc::clone(&self.held), table.clone());
        let on_its_way = Arc::clone(&moving);
        // The change is on its way, also if the pod dies now.
        let written = self.api.spawn(async move {
            let _on_its_way = on_its_way;
            tokio::time::sleep(before).await;
            held.replace(read, &next).await
        });
        if fault == 1 {
            *self.away.lock() = Some(Instant::now() + away);
        }
        let written = written.await.map_err(|e| SlotStoreError(e.to_string()))?;
        tokio::time::sleep(after).await;
        self.check()?;
        match fault {
            2 => Err(SlotStoreError("the answer is lost".into())),
            _ => written,
        }
    }
}

// ------------------------------------------------------------------ the cluster

/// What happened, for the report of a failure.
struct Log {
    start: Instant,
    lines: Mutex<Vec<String>>,
    /// The first wrong answer.
    wrong: Mutex<Option<String>>,
}

impl Log {
    fn say(&self, what: impl Display) {
        let at = self.start.elapsed().as_millis();
        self.lines.lock().push(format!("{at:>6} ms  {what}"));
    }

    fn wrong(&self, what: impl Display) {
        let at = self.start.elapsed().as_millis();
        self.wrong
            .lock()
            .get_or_insert_with(|| format!("at {at} ms: {what}"));
    }

    fn is_wrong(&self) -> bool {
        self.wrong.lock().is_some()
    }
}

/// What a seed decides about a cluster.
#[derive(Clone, Debug)]
struct Shape {
    /// How many partitions have the slots at first, and how many are added.
    partitions: [usize; 2],
    replicas: usize,
    /// Records that never change.
    fixed: usize,
    log_buffer_bytes: usize,
    acks: AckLevel,
    lease: Duration,
    /// Pods keep snapshots and start again with them.
    snapshots: bool,
    /// The most pods that die in one split.
    kills: u64,
}

impl Shape {
    fn of(seed: u64) -> Self {
        let mut rng = Rng::new(seed, 1);
        Self {
            partitions: [1 + rng.index(2), 1 + rng.index(2)],
            replicas: 2 + rng.index(2),
            fixed: 1000 + rng.index(5000),
            log_buffer_bytes: [1 << 20, 4 << 20][rng.index(2)],
            // The only level at which no acknowledged write may go with a master.
            acks: AckLevel::All,
            lease: Duration::from_millis(800),
            snapshots: rng.below(2) == 0,
            kills: 1 + rng.below(4),
        }
    }
}

/// A pod with a runtime of its own, so that it can be killed.
struct Pod {
    partition: u32,
    name: String,
    addr: SocketAddr,
    /// How often it was started.
    life: u32,
    node: Arc<Node>,
    runtime: Option<Runtime>,
    /// What carries its connections, for a pod that may be killed.
    wire: Option<JoinHandle<()>>,
    /// Since when it is whole under the master of this term.
    whole: Option<(u64, Instant)>,
    election: Option<tokio::task::AbortHandle>,
}

impl Pod {
    fn alive(&self) -> bool {
        self.runtime.is_some()
    }

    fn leads(&self) -> bool {
        self.alive() && self.node.is_master() && !self.node.is_restoring()
    }

    /// Has every acknowledged write.
    fn is_whole(&self) -> bool {
        self.leads() || (self.alive() && self.node.is_synced() && self.node.is_eligible())
    }

    /// Ends it as a killed process ends: nothing it does goes on. Its connections are cut first, as a
    /// runtime that ends still answers the calls whose work it gave up.
    async fn kill(&mut self) {
        if let Some(election) = self.election.take() {
            if self.leads() {
                election.abort();
                tokio::time::sleep(KILL_SETTLE).await;
            }
        }
        if let Some(wire) = self.wire.take() {
            wire.abort();
            let _ = wire.await;
        }
        self.end();
    }

    fn end(&mut self) {
        if let Some(wire) = self.wire.take() {
            wire.abort();
        }
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// Carries every connection to `public` on to `inner`. All of them break when this is dropped.
async fn carry(public: TcpListener, inner: SocketAddr) {
    let mut open = FuturesUnordered::new();
    loop {
        tokio::select! {
            accepted = public.accept() => match accepted {
                Ok((mut from, _)) => open.push(async move {
                    if let Ok(mut to) = TcpStream::connect(inner).await {
                        let _ = (from.set_nodelay(true), to.set_nodelay(true));
                        let _ = copy_bidirectional(&mut from, &mut to).await;
                    }
                }),
                // Such as too many open files; the open connections go on.
                Err(_) => tokio::time::sleep(Duration::from_millis(1)).await,
            },
            Some(()) = open.next() => {}
        }
    }
}

struct Cluster {
    shape: Shape,
    pods: Vec<Pod>,
    addrs: Vec<Vec<String>>,
    store: Arc<Store>,
    leases: Vec<Arc<MemoryElector>>,
    /// The addresses the clients use.
    known: Arc<Mutex<Vec<SocketAddr>>>,
    dir: PathBuf,
    log: Arc<Log>,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for pod in &mut self.pods {
            pod.end();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// Listens on a port that no outgoing connection gets, so that a killed pod finds it free again.
fn listen() -> StdListener {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let from = u64::from(std::process::id()) * 97;
    loop {
        let port = 20_000 + (from + NEXT.fetch_add(1, Ordering::Relaxed)) % 12_000;
        if let Ok(listener) = StdListener::bind(("127.0.0.1", port as u16)) {
            return listener;
        }
    }
}

impl Cluster {
    /// The first partitions, each with a master and its replicas in sync.
    async fn start(shape: Shape, store: Arc<Store>, name: &str) -> Self {
        let dir = format!("rations-split-soak-{}-{name}", std::process::id());
        let dir = std::env::temp_dir().join(dir);
        let _ = std::fs::remove_dir_all(&dir);
        let count = shape.partitions.iter().sum();
        let mut cluster = Self {
            pods: Vec::new(),
            addrs: Vec::new(),
            leases: (0..count)
                .map(|_| MemoryElector::new(shape.lease))
                .collect(),
            known: Arc::default(),
            log: Arc::clone(&store.log),
            shape,
            store,
            dir,
        };
        cluster.add(cluster.shape.partitions[0]).await;
        cluster
            .wait_until("the first pods in sync", Cluster::is_whole)
            .await;
        cluster
    }

    /// Adds partitions, as a new value of `partitions` in the chart does.
    async fn add(&mut self, partitions: usize) {
        let mut listeners = Vec::new();
        for _ in 0..partitions * self.shape.replicas {
            listeners.push(listen());
        }
        let first = self.addrs.len();
        for pods in listeners.chunks(self.shape.replicas) {
            let addrs = pods.iter().map(|l| l.local_addr().unwrap().to_string());
            self.addrs.push(addrs.collect());
        }
        for (i, listener) in listeners.into_iter().enumerate() {
            let partition = (first + i / self.shape.replicas) as u32;
            let name = format!("p{partition}-{}", i % self.shape.replicas);
            let addr = listener.local_addr().unwrap();
            let pod = self.start_pod(partition, name, 0, listener).await;
            self.pods.push(pod);
            self.known.lock().push(addr);
        }
    }

    /// Starts a pod as the server's `main` does.
    async fn start_pod(
        &self,
        partition: u32,
        name: String,
        life: u32,
        listener: StdListener,
    ) -> Pod {
        let store: Arc<dyn SlotStore> = self.store.clone();
        let deadline = Instant::now() + LIMIT;
        let table = loop {
            match join_cluster(store.as_ref(), partition, &self.addrs).await {
                Ok(table) => break table,
                Err(e) => assert!(Instant::now() < deadline, "{e}"),
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let guard = runtime.enter();
        let config = rations_server::RouterConfig::of_table(partition, &table);
        let router = Router::new(config).unwrap().with_store(Arc::clone(&store));
        let router = Arc::new(router);
        let history = LogHistory::default();
        let snapshots = self.shape.snapshots.then(|| self.snapshots_of(&name, life));
        let db = Database::open(Config {
            log_enabled: true,
            log_buffer_bytes: self.shape.log_buffer_bytes,
            snapshot_interval: snapshots.is_some().then_some(Duration::from_millis(300)),
            snapshot_dir: snapshots,
            snapshot_tag: Some(history.tag()),
            keep_due: true,
            ..Config::default()
        });
        let node = Node::elected(db.unwrap(), &name).with_history(history);
        let checked = router.table().check_keys(node.database(), partition);
        if let Err(why) = checked {
            self.log.wrong(format!("{name} refuses to start: {why}"));
        }
        let node = node
            .with_router(Arc::clone(&router))
            .with_ack_config(AckConfig {
                default_acks: self.shape.acks,
                min_insync_replicas: 1,
                // So long writes wait for a replica that died.
                replica_lag_max: Duration::from_millis(1200),
                ack_timeout: Duration::from_secs(5),
            });
        let node = Arc::new(node);
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        // Without kills the pod takes its connections itself, so that nothing adds to what is measured.
        let (listener, public) = match self.shape.kills {
            0 => (listener, None),
            _ => {
                let own = StdListener::bind(("127.0.0.1", 0)).unwrap();
                own.set_nonblocking(true).unwrap();
                (own, Some(listener))
            }
        };
        let inner = listener.local_addr().unwrap();
        let listener = TcpListener::from_std(listener).unwrap();
        drop(guard);
        let wire = public.map(|public| {
            let public = TcpListener::from_std(public).unwrap();
            tokio::spawn(carry(public, inner))
        });
        let serving = Arc::clone(&node);
        runtime.spawn(async move {
            let _ = serve(serving, listener, std::future::pending()).await;
        });
        runtime.spawn(follow_master(Arc::clone(&node)));
        runtime.spawn(run_splits(Arc::clone(&node)));
        let election = runtime.spawn(run_election(
            Arc::clone(&node),
            self.leases[partition as usize].clone(),
            Holder::new(&name, addr.to_string()),
            ElectionConfig {
                lease_duration: self.shape.lease,
                renew_interval: RENEW,
                orphan_restore_after: Duration::from_secs(3600),
            },
        ));
        runtime.spawn(follow_table(router, store));
        let election = Some(election.abort_handle());
        Pod {
            partition,
            name,
            addr,
            life,
            node,
            runtime: Some(runtime),
            wire,
            whole: None,
            election,
        }
    }

    /// The folder of a pod's snapshots, with those of its life before. The dead pod's threads may
    /// still write one, which a killed process cannot, so every life has a folder of its own.
    fn snapshots_of(&self, name: &str, life: u32) -> PathBuf {
        let folder = |life: u32| self.dir.join(format!("{name}-{life}"));
        let new = folder(life);
        std::fs::create_dir_all(&new).unwrap();
        if life > 0 {
            copy_snapshots(&folder(life - 1), &new);
        }
        new
    }

    async fn restart(&mut self, at: usize) {
        let (partition, name, life) = {
            let pod = &self.pods[at];
            assert!(!pod.alive());
            (pod.partition, pod.name.clone(), pod.life + 1)
        };
        let deadline = Instant::now() + LIMIT;
        // What the dead one's runtime had goes a little later.
        let listener = loop {
            match StdListener::bind(self.pods[at].addr) {
                Ok(listener) => break listener,
                Err(e) => assert!(Instant::now() < deadline, "{e}"),
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        self.log.say(format!("{name} starts again"));
        self.pods[at] = self.start_pod(partition, name, life, listener).await;
    }

    /// Notes which pods are whole, for [`may_die`](Self::may_die).
    fn look(&mut self) {
        let terms: Vec<_> = (0..self.addrs.len())
            .map(|p| self.master(p as u32).map(|at| self.pods[at].node.term()))
            .collect();
        for pod in &mut self.pods {
            let term = terms[pod.partition as usize].filter(|_| pod.is_whole());
            pod.whole = match (term, pod.whole) {
                (Some(term), Some(since)) if since.0 == term => Some(since),
                (term, _) => term.map(|term| (term, Instant::now())),
            };
        }
    }

    /// Whether a pod may die: not if its partition may then have none that is allowed to lead. That
    /// takes a replica that the present master has called in sync: a replica still goes by the word of
    /// the master before for a moment, so it has to be whole for some time.
    fn may_die(&self, at: usize) -> bool {
        let long = |(_, since): (u64, Instant)| since.elapsed() > VERDICT;
        let stays = |p: &Pod| p.is_whole() && p.whole.is_some_and(long);
        let partition = self.pods[at].partition;
        let mut others = self.pods.iter().enumerate();
        self.pods[at].alive()
            && others.any(|(i, p)| i != at && p.partition == partition && stays(p))
    }

    async fn kill(&mut self, at: usize) {
        let pod = &mut self.pods[at];
        let role = if pod.leads() { "master" } else { "replica" };
        self.log.say(format!("{} dies, a {role}", pod.name));
        pod.kill().await;
    }

    fn master(&self, partition: u32) -> Option<usize> {
        let leads = |p: &Pod| p.partition == partition && p.leads();
        self.pods.iter().position(leads)
    }

    fn is_whole(&self) -> bool {
        self.pods.iter().all(Pod::is_whole)
            && (0..self.addrs.len()).all(|p| self.master(p as u32).is_some())
    }

    /// Why the cluster is not at rest yet: it is when no slot moves and the pods of each partition
    /// store the same records, its own, with the same fields and expiry. A difference that no entry
    /// of the log can mend any more is a wrong answer at once: a record that expires would hide it.
    fn unrest(&self, table: &SlotTable) -> Option<String> {
        if table.split().is_some() || table.holders().len() < self.addrs.len() {
            return Some("a split goes on".into());
        }
        for pod in &self.pods {
            let name = &pod.name;
            let Some(master) = self.master(pod.partition).filter(|_| pod.is_whole()) else {
                return Some(format!("{name} is not in sync, or has no master"));
            };
            let (master, database) = (self.pods[master].node.database(), pod.node.database());
            let lsn = master.latest_lsn();
            let behind = database.latest_lsn() != lsn;
            let own = stored(database);
            let masters = stored(master);
            let behind = behind || master.latest_lsn() != lsn;
            let foreign = |(_, key): &&(String, String)| table.partition_of(key) != pod.partition;
            if let Some(key) = own.keys().chain(masters.keys()).find(foreign) {
                return Some(format!("{name} or its master still stores {key:?}"));
            }
            let now = unix_ms();
            let differ = |key: &&(String, String)| match (own.get(*key), masters.get(*key)) {
                (Some(own), Some(masters)) => !own.agrees(masters),
                // Each pod removes what is due by itself.
                (Some(one), None) | (None, Some(one)) => !one.is_due(now),
                (None, None) => false,
            };
            if let Some(key) = own.keys().chain(masters.keys()).find(differ) {
                let (own, masters) = (own.get(key), masters.get(key));
                let why = format!("{name} has {key:?} as {own:?}, its master as {masters:?}");
                if !behind {
                    self.log.wrong(&why);
                }
                return Some(why);
            }
        }
        None
    }

    async fn wait_until(&self, what: &str, done: impl Fn(&Self) -> bool) {
        let deadline = Instant::now() + LIMIT;
        while !done(self) {
            if Instant::now() > deadline {
                self.log.wrong(format!("timed out waiting for {what}"));
            }
            if self.log.is_wrong() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn client(&self, at: usize) -> RationsClient<Channel> {
        client(self.pods[at].addr)
    }
}

fn copy_snapshots(from: &Path, to: &Path) {
    let Ok(files) = std::fs::read_dir(from) else {
        return;
    };
    for file in files.flatten() {
        // A snapshot that is replaced meanwhile may go.
        if file.path().is_file() {
            let _ = std::fs::copy(file.path(), to.join(file.file_name()));
        }
    }
}

/// A record as a pod stores it.
#[derive(Debug)]
struct Held {
    fields: BTreeMap<String, String>,
    /// When it goes, in milliseconds since the Unix epoch: between these two, which are the same
    /// unless the clock went on while it was read.
    expiry: Option<(u64, u64)>,
}

impl Held {
    fn agrees(&self, other: &Self) -> bool {
        let expiry = match (self.expiry, other.expiry) {
            (Some(a), Some(b)) => a.0 <= b.1 && b.0 <= a.1,
            (a, b) => a == b,
        };
        expiry && self.fields == other.fields
    }

    fn is_due(&self, now: u64) -> bool {
        self.expiry
            .is_some_and(|(from, _)| from <= now + CLOCKS.as_millis() as u64)
    }
}

/// The clock that pods take expiry times from.
fn unix_ms() -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    now.as_millis() as u64
}

/// The collections with hashes of `db`, also with those hashes that reads do not show.
fn collections(db: &Database) -> Vec<(String, Collection)> {
    let mut names = db.list_collections();
    names.retain(|n| !n.starts_with("__rations_index") && !n.starts_with("__rations_alias"));
    let with_leaving =
        |name: String| Some((name.clone(), db.collection(&name).ok()?.with_leaving()));
    names.into_iter().filter_map(with_leaving).collect()
}

/// The collection and the key of every hash that `db` stores.
fn stored_keys(db: &Database) -> BTreeSet<(String, String)> {
    let mut found = BTreeSet::new();
    for (name, collection) in collections(db) {
        for shard in 0..collection.shard_count() {
            let (keys, _) = collection
                .scan_keys(shard, Default::default(), usize::MAX)
                .unwrap();
            found.extend(keys.into_iter().map(|key| (name.clone(), key)));
        }
    }
    found
}

/// Every hash that `db` stores and that is not due.
fn stored(db: &Database) -> BTreeMap<(String, String), Held> {
    let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
    let mut found = BTreeMap::new();
    let collections: HashMap<_, _> = collections(db).into_iter().collect();
    for (name, key) in stored_keys(db) {
        let Some(collection) = collections.get(&name) else {
            continue;
        };
        let before = unix_ms();
        let left = collection.ttl(&key);
        let after = unix_ms();
        let (Some(left), Some(fields)) = (left, collection.get(&key)) else {
            continue;
        };
        let fields = fields.iter().map(|(f, value)| (f.to_string(), text(value)));
        let expiry = left.map(|left| left.as_millis() as u64);
        let held = Held {
            fields: fields.collect(),
            expiry: expiry.map(|left| (before + left, after + left)),
        };
        found.insert((name, key), held);
    }
    found
}

fn client(addr: SocketAddr) -> RationsClient<Channel> {
    let channel = Channel::from_shared(format!("http://{addr}")).unwrap();
    RationsClient::new(channel.connect_lazy()).max_decoding_message_size(64 << 20)
}

// ------------------------------------------------------------------ the load

/// What the clients share.
struct Load {
    model: Model,
    /// The number of records that never change.
    fixed: usize,
    known: Arc<Mutex<Vec<SocketAddr>>>,
    stop: AtomicBool,
    log: Arc<Log>,
    acknowledged: AtomicU64,
    answered: AtomicU64,
    /// How many calls failed, by code.
    failed: Mutex<BTreeMap<String, u64>>,
}

impl Load {
    fn goes_on(&self) -> bool {
        !self.stop.load(Ordering::SeqCst) && !self.log.is_wrong()
    }

    /// A call failed. The cluster is being hurt, but it has to say so in the right way.
    fn failed(&self, what: &str, status: &Status) {
        let code = format!("{:?}", status.code());
        *self.failed.lock().entry(code).or_default() += 1;
        use tonic::Code::{DeadlineExceeded, Unavailable};
        // The connection broke because the pod that was asked died, or the one it passed the call on
        // to. The code of the caller's own connection says little then: tonic calls it `Internal`,
        // `Unknown` or `Cancelled`. So the text decides, also for a pod that passes a call on and
        // finds no one to take it. A pod that passes a call on never calls it a wrong argument.
        let broken = [
            "no pod of partition",
            "transport error",
            "canceled",
            "h2 protocol",
        ]
        .iter()
        .any(|text| status.message().contains(text));
        let broken = broken && status.code() != tonic::Code::InvalidArgument;
        if ![Unavailable, DeadlineExceeded].contains(&status.code()) && !broken {
            self.log.wrong(format!("{what} failed: {status:?}"));
        }
    }
}

/// The clients of one task, one per pod.
#[derive(Default)]
struct Clients(Vec<RationsClient<Channel>>);

impl Clients {
    fn any(&mut self, load: &Load, rng: &mut Rng) -> &mut RationsClient<Channel> {
        let known = load.known.lock();
        let have = self.0.len();
        self.0
            .extend(known[have..].iter().map(|&addr| client(addr)));
        let at = rng.index(self.0.len());
        &mut self.0[at]
    }
}

fn field(name: &str, value: impl ToString) -> pb::Field {
    pb::Field {
        name: name.into(),
        value: value.to_string().into_bytes(),
    }
}

/// Runs a call that must end.
async fn answer<T>(
    call: impl std::future::Future<Output = Result<tonic::Response<T>, Status>>,
) -> Option<Result<T, Status>> {
    let done = tokio::time::timeout(CALL, call).await.ok()?;
    Some(done.map(tonic::Response::into_inner))
}

async fn send(
    client: &mut RationsClient<Channel>,
    key: &str,
    op: Op,
) -> Option<Result<Reply, Status>> {
    let key = key.to_owned();
    let done = match op {
        Op::Set(n) => {
            let fields = vec![field("n", n), field("cat", cat_of(n))];
            let call = client.hash_set(pb::HashSetRequest { key, fields });
            answer(call).await?.map(|_| Reply::Done)
        }
        Op::Increment => {
            let request = pb::HashIncrementRequest {
                key,
                field: "c".into(),
                by: 1,
            };
            let done = answer(client.hash_increment(request)).await?;
            done.map(|reply| Reply::Counted(reply.value))
        }
        Op::Delete => {
            let call = client.delete_keys(pb::KeysRequest { keys: vec![key] });
            let done = answer(call).await?;
            done.map(|reply| Reply::Deleted(reply.count))
        }
        Op::Expire(seconds) => {
            let seconds = seconds as i64;
            let call = client.expire_key(pb::ExpireKeyRequest { key, seconds });
            let done = answer(call).await?;
            done.map(|reply| Reply::Applied(reply.applied))
        }
        Op::Persist => {
            let call = client.persist_key(pb::HashKeyRequest { key });
            let done = answer(call).await?;
            done.map(|reply| Reply::Applied(reply.applied))
        }
    };
    Some(done)
}

/// Writes to its own keys, one write after the other.
async fn write(load: Arc<Load>, id: usize, seed: u64) {
    let mut rng = Rng::new(seed, 100 + id as u64);
    let mut clients = Clients::default();
    let mut rests: HashMap<usize, Instant> = HashMap::new();
    let mut n = 0;
    while load.goes_on() {
        rests.retain(|_, until| Instant::now() < *until);
        let i = rng.index(KEYS_PER_WRITER);
        let batch = rng.below(12) == 0;
        let chosen: Vec<usize> = match batch {
            true => (i..KEYS_PER_WRITER).step_by(9).collect(),
            false => vec![i],
        };
        if chosen.iter().any(|i| rests.contains_key(i)) {
            tokio::time::sleep(Duration::from_millis(1)).await;
            continue;
        }
        n += 1;
        let op = match rng.below(20) {
            _ if batch => Op::Set(n),
            0..=8 => Op::Set(n),
            9..=12 => Op::Increment,
            13..=14 => Op::Delete,
            15..=18 => Op::Expire(1 + rng.below(4)),
            _ => Op::Persist,
        };
        let sent = chosen.iter().map(|&i| load.model.send(&key(id, i), op));
        let sent: Vec<Sent> = sent.collect();
        let client = clients.any(&load, &mut rng);
        let done = if batch {
            let entries = sent.iter().map(|sent| pb::HashEntry {
                key: sent.key.clone(),
                fields: vec![field("n", n), field("cat", cat_of(n))],
            });
            let entries = entries.collect();
            let call = client.hash_set_many(pb::HashSetManyRequest { entries });
            answer(call).await.map(|done| done.map(|_| Reply::Done))
        } else {
            send(client, &sent[0].key, op).await
        };
        match done {
            Some(Ok(reply)) => {
                load.acknowledged.fetch_add(1, Ordering::Relaxed);
                for sent in &sent {
                    if let Err(why) = load.model.acknowledged(sent, reply) {
                        load.log.wrong(why);
                    }
                }
            }
            failed => {
                for sent in &sent {
                    load.model.unknown(sent);
                }
                let until = Instant::now() + SETTLE;
                rests.extend(chosen.iter().map(|&i| (i, until)));
                match failed {
                    Some(Err(status)) => load.failed("a write", &status),
                    _ => load
                        .log
                        .wrong(format!("no answer to {op:?} of {}", sent[0].key)),
                }
                tokio::time::sleep(Duration::from_millis(40)).await;
            }
        }
    }
}

const READS: u64 = 7;

fn search(index: &str, query: String) -> pb::SearchRequest {
    pb::SearchRequest {
        index: index.into(),
        query,
        limit: Some(pb::SearchLimit {
            offset: 0,
            count: 100_000,
        }),
        ..Default::default()
    }
}

/// One read of a kind, and whether its answer is right. The outer error: the call failed.
async fn read(
    load: &Load,
    client: &mut RationsClient<Channel>,
    kind: u64,
    rng: &mut Rng,
) -> Result<Check, Status> {
    let model = &load.model;
    let from = Instant::now();
    let none = || Status::unknown("no answer");
    Ok(match kind {
        0 => {
            let key = key(rng.index(WRITERS), rng.index(KEYS_PER_WRITER));
            let call = client.hash_get_all(pb::HashKeyRequest { key: key.clone() });
            let reply = answer(call).await.ok_or_else(none)??;
            let to = Instant::now();
            match reply.fields.is_empty() {
                true => model.check(&key, None, from, to),
                false => Seen::of(&key, &reply.fields)
                    .and_then(|seen| model.check(&key, Some(&seen), from, to)),
            }
        }
        1 => {
            let key = key(rng.index(WRITERS), rng.index(KEYS_PER_WRITER));
            let call = client.key_ttl(pb::HashKeyRequest { key: key.clone() });
            let reply = answer(call).await.ok_or_else(none)??;
            model.check_ttl(&key, reply, from, Instant::now())
        }
        2 | 3 | 5 => {
            let (part, query) = match kind {
                2 => (Part::All, "*".to_owned()),
                3 => {
                    let cat = rng.below(CATS);
                    (Part::Cat(cat), format!("@cat:{{c{cat}}}"))
                }
                _ => (Part::Numbered, "@n:[-inf +inf]".to_owned()),
            };
            let call = client.search(search("changing", query));
            let reply = answer(call).await.ok_or_else(none)??;
            let to = Instant::now();
            if reply.total != reply.documents.len() as u64 {
                let count = reply.documents.len();
                return Ok(Err(format!("a total of {} for {count}", reply.total)));
            }
            let documents = reply.documents.iter();
            let seen = documents.map(|d| Ok((d.key.clone(), Some(Seen::of(&d.key, &d.fields)?))));
            let seen: Result<Vec<_>, String> = seen.collect();
            seen.and_then(|seen| model.check_all(seen, part, from, to))
        }
        4 => {
            let pattern = "*".to_owned();
            let call = client.list_keys(pb::ListKeysRequest { pattern });
            let reply = answer(call).await.ok_or_else(none)??;
            let to = Instant::now();
            let keys = reply.keys.into_iter();
            let (fixed, changing): (Vec<_>, Vec<_>) = keys.partition(|k| k.starts_with("f:"));
            let changing = changing.into_iter().map(|key| (key, None)).collect();
            check_fixed_keys(load.fixed, fixed)
                .and_then(|()| model.check_all(changing, Part::All, from, to))
        }
        _ => {
            let reply = answer(client.aggregate(groups())).await;
            check_groups(load.fixed, reply.ok_or_else(none)??)
        }
    })
}

fn check_fixed_keys(fixed: usize, mut keys: Vec<String>) -> Check {
    let count = keys.len();
    keys.sort();
    keys.dedup();
    match (count, keys.len()) == (fixed, fixed) {
        true => Ok(()),
        false => Err(format!(
            "{count} records that never change are listed, {} different ones, not {fixed}",
            keys.len()
        )),
    }
}

/// Counts and sums the records that never change.
fn groups() -> pb::AggregateRequest {
    let reducer = |function: &str, args: &[&str]| pb::AggregateReducer {
        function: function.into(),
        args: args.iter().map(|&a| a.to_owned()).collect(),
        alias: function.to_lowercase(),
    };
    let group = pb::AggregateGroupBy {
        fields: vec!["g".into()],
        reducers: vec![reducer("COUNT", &[]), reducer("SUM", &["@v"])],
    };
    pb::AggregateRequest {
        index: "fixed".into(),
        query: "*".into(),
        steps: vec![pb::AggregateStep {
            kind: Some(pb::aggregate_step::Kind::GroupBy(group)),
        }],
        ..Default::default()
    }
}

/// The group, the count and the sum of a row.
fn row_values(row: &pb::AggregateRow) -> Vec<String> {
    let value = |name: &str| {
        let field = row.fields.iter().find(|f| f.name == name);
        match field.and_then(|f| f.value.as_ref()?.kind.as_ref()) {
            Some(pb::aggregate_value::Kind::Text(text)) => {
                String::from_utf8_lossy(text).into_owned()
            }
            other => format!("{other:?}"),
        }
    };
    ["g", "count", "sum"].map(value).to_vec()
}

fn check_groups(fixed: usize, reply: pb::AggregateResponse) -> Check {
    let mut want = BTreeSet::new();
    for group in 0..GROUPS.min(fixed) {
        let members = (group..fixed).step_by(GROUPS);
        let (count, sum) = (members.clone().count(), members.sum::<usize>());
        want.insert(vec![group.to_string(), count.to_string(), sum.to_string()]);
    }
    let rows = reply.rows.len();
    let got: BTreeSet<Vec<String>> = reply.rows.iter().map(row_values).collect();
    match got == want && rows == want.len() {
        true => Ok(()),
        false => Err(format!("the groups are {got:?}, not {want:?}")),
    }
}

/// Reads through any pod and checks every answer.
async fn reads(load: Arc<Load>, id: u64, seed: u64) {
    let mut rng = Rng::new(seed, 200 + id);
    let mut clients = Clients::default();
    while load.goes_on() {
        // Mostly single keys, which cost less.
        let kind = rng.below(READS * 2).saturating_sub(READS);
        let client = clients.any(&load, &mut rng);
        match read(&load, client, kind, &mut rng).await {
            Ok(checked) => {
                load.answered.fetch_add(1, Ordering::Relaxed);
                if let Err(why) = checked {
                    load.log.wrong(format!("read {kind}: {why}"));
                }
            }
            Err(status) if status.message() == "no answer" => {
                load.log.wrong(format!("no answer to read {kind}"));
            }
            Err(status) => {
                load.failed("a read", &status);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Creates the indexes and the records that never change.
async fn fill(client: &mut RationsClient<Channel>, fixed: usize) {
    let changing = IndexSpec {
        name: "changing",
        prefixes: &["w:"],
        fields: vec![tag("cat"), numeric_sortable("n")],
    };
    let never = IndexSpec {
        name: "fixed",
        prefixes: &["f:"],
        fields: vec![tag("g"), numeric_sortable("v")],
    };
    for spec in [changing, never] {
        client.create_index(spec.request()).await.unwrap();
    }
    let numbers: Vec<usize> = (0..fixed).collect();
    for numbers in numbers.chunks(1000) {
        let entries = numbers.iter().map(|i| pb::HashEntry {
            key: format!("f:{i}"),
            fields: vec![
                field("v", i),
                field("g", i % GROUPS),
                field("text", format!("{i:0200}")),
            ],
        });
        let entries = entries.collect();
        let request = pb::HashSetManyRequest { entries };
        client.hash_set_many(request).await.unwrap();
    }
}

// ------------------------------------------------------------------ a run

/// Kills pods while partitions split, and starts them again. How many it killed, and how many of them
/// while slots changed their owner.
async fn hurt(
    cluster: &mut Cluster,
    switches: &mut mpsc::UnboundedReceiver<u32>,
    seed: u64,
) -> (u64, u64) {
    let mut rng = Rng::new(seed, 2);
    let deadline = Instant::now() + LIMIT;
    let mut restarts: Vec<(Instant, usize)> = Vec::new();
    let (mut kills, mut left, mut target) = ((0, 0), 0, None);
    let mut next = Instant::now();
    loop {
        if Instant::now() > deadline {
            cluster.log.wrong("the splits do not end");
        }
        if cluster.log.is_wrong() {
            return kills;
        }
        cluster.look();
        let table = cluster.store.table().await;
        let split = table.split().map(|split| split.to);
        if split.is_some() && split != target {
            cluster.log.say(format!("the split to {split:?} begins"));
            target = split;
            left = cluster.shape.kills;
            next = Instant::now() + rng.millis(400);
        }
        // Slots are on their way: whoever leads one of the two may die right now.
        let mut victim = None;
        if let Ok(to) = switches.try_recv() {
            let from = table.split().map_or(0, |split| split.from);
            victim = match rng.below(4) {
                0 => cluster.master(from),
                1 => cluster.master(to),
                _ => None,
            };
            if victim.is_some() {
                tokio::time::sleep(rng.millis(150)).await;
            }
        } else if left > 0 && Instant::now() >= next {
            let mut may_die: Vec<usize> = (0..cluster.pods.len()).collect();
            may_die.retain(|&at| cluster.may_die(at));
            if !may_die.is_empty() {
                victim = Some(may_die[rng.index(may_die.len())]);
                next = Instant::now() + rng.millis(900);
            }
        }
        if let Some(at) = victim {
            if left > 0 && cluster.may_die(at) {
                kills.1 += u64::from(cluster.store.moves());
                cluster.kill(at).await;
                (kills.0, left) = (kills.0 + 1, left - 1);
                restarts.push((Instant::now() + rng.millis(1500), at));
            }
        }
        let now = Instant::now();
        if let Some(due) = restarts.iter().position(|(at, _)| *at <= now) {
            let (_, at) = restarts.swap_remove(due);
            cluster.restart(at).await;
        }
        let over = table.split().is_none() && table.holders().len() == cluster.addrs.len();
        if over && restarts.is_empty() && cluster.is_whole() {
            return kills;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Asks one pod for everything when nothing changes any more.
async fn check_pod(load: &Load, cluster: &Cluster, at: usize) -> Check {
    let mut client = cluster.client(at);
    let mut rng = Rng::new(0, at as u64);
    for kind in 2..READS {
        let checked = read(load, &mut client, kind, &mut rng).await;
        checked.map_err(|e| format!("read {kind} failed: {e:?}"))??;
    }
    let call = client.search(search("fixed", "*".into()));
    let reply = call.await.map_err(|e| e.to_string())?.into_inner();
    let (total, count) = (reply.total, reply.documents.len());
    if (total, count) != (load.fixed as u64, load.fixed) {
        return Err(format!(
            "a total of {total} and {count} records that never change, not {}",
            load.fixed
        ));
    }
    let mut documents = reply.documents;
    documents.sort_by(|a, b| a.key.cmp(&b.key));
    documents.dedup_by(|a, b| a.key == b.key);
    let right = |d: &pb::SearchDocument| {
        let v = d.fields.iter().find(|f| f.name == "v");
        v.is_some_and(|v| d.key == format!("f:{}", String::from_utf8_lossy(&v.value)))
    };
    if documents.len() != load.fixed || !documents.iter().all(right) {
        return Err("the records that never change have changed".into());
    }
    for writer in 0..WRITERS {
        // The searches above have checked every key; these reads take another way.
        for i in (at % 5..KEYS_PER_WRITER).step_by(5) {
            let key = key(writer, i);
            let from = Instant::now();
            let call = client.hash_get_all(pb::HashKeyRequest { key: key.clone() });
            let reply = call.await.map_err(|e| e.to_string())?.into_inner();
            let seen = match reply.fields.is_empty() {
                true => None,
                false => Some(Seen::of(&key, &reply.fields)?),
            };
            let to = Instant::now();
            load.model.check(&key, seen.as_ref(), from, to)?;
        }
    }
    Ok(())
}

fn new_store(seed: u64, faults: bool) -> (Arc<Store>, mpsc::UnboundedReceiver<u32>) {
    let (sender, switches) = mpsc::unbounded_channel();
    let store = Store {
        held: Arc::default(),
        away: Mutex::default(),
        rng: Mutex::new(Rng::new(seed, 3)),
        faults,
        refusals: AtomicU64::new(setting("RATIONS_SOAK_REFUSALS", 0)),
        hiccups: AtomicU64::new(0),
        moving: Arc::default(),
        switches: sender,
        api: Handle::current(),
        log: Arc::new(Log {
            start: Instant::now(),
            lines: Mutex::default(),
            wrong: Mutex::default(),
        }),
    };
    (Arc::new(store), switches)
}

async fn soak(seed: u64) {
    let shape = Shape::of(seed);
    println!("seed {seed}: {shape:?}");
    let (store, mut switches) = new_store(seed, true);
    let log = Arc::clone(&store.log);
    let mut cluster = Cluster::start(shape.clone(), store, &seed.to_string()).await;
    fill(&mut cluster.client(0), shape.fixed).await;
    let load = Arc::new(Load {
        model: Model::new(),
        fixed: shape.fixed,
        known: Arc::clone(&cluster.known),
        stop: AtomicBool::new(false),
        log: Arc::clone(&log),
        acknowledged: AtomicU64::new(0),
        answered: AtomicU64::new(0),
        failed: Mutex::default(),
    });
    let mut tasks = Vec::new();
    for id in 0..WRITERS {
        tasks.push(tokio::spawn(write(Arc::clone(&load), id, seed)));
    }
    for id in 0..3 {
        tasks.push(tokio::spawn(reads(Arc::clone(&load), id, seed)));
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    cluster.add(shape.partitions[1]).await;
    let (kills, at_moves) = hurt(&mut cluster, &mut switches, seed).await;
    // The records that expire meanwhile must not come back.
    tokio::time::sleep(Duration::from_millis(500)).await;
    load.stop.store(true, Ordering::SeqCst);
    for task in tasks {
        task.await.unwrap();
    }
    let table = cluster.store.table().await;
    let deadline = Instant::now() + LIMIT;
    while !log.is_wrong() {
        let Some(why) = cluster.unrest(&table) else {
            log.say("the pods hold the same records");
            break;
        };
        if Instant::now() > deadline {
            log.wrong(format!("no rest: {why}"));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if !log.is_wrong() {
        let checks = (0..cluster.pods.len()).map(|at| check_pod(&load, &cluster, at));
        let checks = futures::future::join_all(checks).await;
        for (pod, checked) in cluster.pods.iter().zip(checks) {
            if let Err(why) = checked {
                log.wrong(format!("at the end, {}: {why}", pod.name));
            }
        }
    }
    let wrong = log.wrong.lock().take();
    if let Some(why) = wrong {
        let events = log.lines.lock().join("\n");
        panic!("seed {seed}, {shape:?}\n{events}\n{why}");
    }
    let acknowledged = load.acknowledged.load(Ordering::Relaxed);
    let answered = load.answered.load(Ordering::Relaxed);
    println!(
        "seed {seed}: passed in {:.1} s; {kills} pods killed, {at_moves} of them while slots \
         changed owner, {} faults of the table's store, {acknowledged} writes and {answered} reads \
         right, failed calls {:?}",
        log.start.elapsed().as_secs_f64(),
        cluster.store.hiccups.load(Ordering::Relaxed),
        load.failed.lock()
    );
    assert!(acknowledged > 100 && answered > 100, "there was no load");
    assert!(kills > 0, "no pod was killed");
}

// ------------------------------------------------------------------ what a split costs

/// When a call began and how long it took.
type Sample = (Instant, Duration);

/// Repeats a call and keeps how long each took. None may fail, except that a call over all keys during
/// which the slot table changed twice says so; it is then sent again at once, as the clients do, and
/// has to succeed. Its time counts from the first try.
async fn time<F>(load: Arc<Load>, what: &str, mut call: impl FnMut(u64) -> F) -> Vec<Sample>
where
    F: std::future::Future<Output = Result<(), Status>>,
{
    let mut samples = Vec::new();
    let mut i = 0;
    while load.goes_on() {
        let start = Instant::now();
        let mut done = call(i).await;
        let changed = |s: &Status| {
            s.message()
                .contains("the slot table changed during the call")
        };
        if done.as_ref().is_err_and(changed) {
            done = call(i).await;
        }
        if let Err(status) = done {
            load.log.wrong(format!("{what} failed: {status:?}"));
        }
        samples.push((start, start.elapsed()));
        i += 1;
    }
    samples
}

/// The median, the 99th percentile and the longest of the calls that began in a period.
fn times(samples: &[Sample], period: (Instant, Instant)) -> [Duration; 3] {
    let within = samples
        .iter()
        .filter(|(at, _)| (period.0..period.1).contains(at));
    let mut took: Vec<Duration> = within.map(|(_, took)| *took).collect();
    assert!(!took.is_empty(), "no call began in {period:?}");
    took.sort();
    let at = |percent: usize| took[(took.len() - 1) * percent / 100];
    [at(50), at(99), at(100)]
}

fn setting(name: &str, default: u64) -> u64 {
    let value = std::env::var(name).ok();
    value.map_or(default, |v| v.parse().expect("a number"))
}

/// Without kills no call fails for good, and writes wait no longer than the limit. Prints how long calls
/// take before, during and after a split (`docs/BENCHMARKS.md`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_call_fails_in_a_split_without_kills() {
    let shape = Shape {
        partitions: [1, 1],
        replicas: 3,
        fixed: setting("RATIONS_SOAK_RECORDS", 2000) as usize,
        log_buffer_bytes: 64 << 20,
        acks: AckLevel::Leader,
        // The server's default: a busy machine must not change the master.
        lease: Duration::from_secs(10),
        snapshots: false,
        kills: 0,
    };
    let calm = Duration::from_secs(setting("RATIONS_SOAK_CALM_SECS", 1));
    let (store, _switches) = new_store(0, false);
    let log = Arc::clone(&store.log);
    let mut cluster = Cluster::start(shape.clone(), store, "cost").await;
    fill(&mut cluster.client(0), shape.fixed).await;
    let load = Arc::new(Load {
        model: Model::new(),
        fixed: shape.fixed,
        known: Arc::clone(&cluster.known),
        stop: AtomicBool::new(false),
        log: Arc::clone(&log),
        acknowledged: AtomicU64::new(0),
        answered: AtomicU64::new(0),
        failed: Mutex::default(),
    });
    let addr = cluster.pods[0].addr;
    let mut writers = Vec::new();
    for writer in 0..WRITERS {
        let client = client(addr);
        writers.push(tokio::spawn(time(Arc::clone(&load), "a write", move |i| {
            let mut client = client.clone();
            let request = pb::HashSetRequest {
                key: key(writer, i as usize % KEYS_PER_WRITER),
                fields: vec![field("n", i), field("cat", cat_of(i))],
            };
            async move { client.hash_set(request).await.map(|_| ()) }
        })));
    }
    let searches = tokio::spawn(time(Arc::clone(&load), "a search", {
        let (client, fixed) = (client(addr), shape.fixed as u64);
        move |i| {
            let mut client = client.clone();
            let from = i * 997 % fixed;
            let mut request = search("fixed", format!("@v:[{from} {}]", from + fixed / 10));
            request.limit = None;
            request.sort_by = Some(pb::SortField {
                field: "v".into(),
                ..Default::default()
            });
            async move { client.search(request).await.map(|_| ()) }
        }
    }));

    let start = Instant::now();
    tokio::time::sleep(calm).await;
    let before = (start, Instant::now());
    cluster.add(1).await;
    let splits = |table: &SlotTable| table.split().is_some() || table.holders().len() == 2;
    let deadline = Instant::now() + LIMIT;
    let goes_on = |what: &str| {
        assert_eq!(*log.wrong.lock(), None);
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
    };
    while !splits(&cluster.store.table().await) {
        goes_on("the split to begin");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let begun = Instant::now();
    while cluster.store.table().await.holders().len() < 2 {
        goes_on("the slots to move");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let moved = Instant::now();
    let source = Arc::clone(&cluster.pods[cluster.master(0).unwrap()].node);
    let router = cluster.store.table().await;
    cluster
        .wait_until("the old owner to delete what moved", |_| {
            let own = |(_, key): &(String, String)| router.partition_of(key) == 0;
            source.database().leaving_key().is_none()
                && stored_keys(source.database()).iter().all(own)
        })
        .await;
    let during = (begun, Instant::now());
    tokio::time::sleep(calm).await;
    let after = (during.1, Instant::now());
    load.stop.store(true, Ordering::SeqCst);
    let mut writes = Vec::new();
    for writer in writers {
        writes.extend(writer.await.unwrap());
    }
    let searches = searches.await.unwrap();
    let wrong = log.wrong.lock().take();
    assert_eq!(wrong, None);

    println!(
        "{} records: the slots moved after {:?}, the old owner was done after {:?}",
        shape.fixed,
        moved - begun,
        during.1 - begun
    );
    for (what, samples) in [("write", &writes), ("search", &searches)] {
        for (when, period) in [("before", before), ("during", during), ("after", after)] {
            let [median, p99, longest] = times(samples, period);
            println!("{what:>6} {when}: median {median:?}, p99 {p99:?}, longest {longest:?}");
        }
    }
    let slowest = writes
        .iter()
        .filter(|(at, _)| (during.0..during.1).contains(at));
    if let Some((at, took)) = slowest.max_by_key(|(_, took)| *took) {
        let (began, moved) = (*at - begun, moved - begun);
        println!(
            "the longest write waited from {began:?} to {:?}, the slots moved at {moved:?}",
            began + *took
        );
    }
    // Two seconds is the default of `--handover-pause-max-ms`; the rest is for a busy machine.
    let [.., longest] = times(&writes, during);
    assert!(longest < Duration::from_secs(3), "a write took {longest:?}");
}

/// The seeds to run: `RATIONS_SOAK_SEEDS=7` or `=1-100`. In the normal tests two that differ in all: a
/// partition is split twice, with two pods each and without snapshots, then with three and with them.
fn seeds() -> Vec<u64> {
    let Ok(seeds) = std::env::var("RATIONS_SOAK_SEEDS") else {
        return vec![1, 4];
    };
    let (first, last) = seeds.split_once('-').unwrap_or((&seeds, &seeds));
    let number = |text: &str| text.parse().expect("RATIONS_SOAK_SEEDS is N or N-M");
    (number(first)..=number(last)).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_under_load_and_kills_loses_nothing() {
    for seed in seeds() {
        soak(seed).await;
    }
}
