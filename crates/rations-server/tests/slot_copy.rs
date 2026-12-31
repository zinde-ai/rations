//! A new partition copies slots from the partition that holds them ([`copy_slots`]): the copy
//! has exactly the records of those slots, starts again when a master dies, and is no replica of
//! its source.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, UNIX_EPOCH};

use proptest::prelude::*;
use rations::analyzer::Features;
use rations::db::{Config, Database};
use rations::expiry::ManualClock;
use rations::log::LogEntry;
use rations::query::{filter::Filter, Query};
use rations::schema::Schema;
use rations_server::pb::replication_client::ReplicationClient;
use rations_server::pb::replication_message::Message;
use rations_server::pb::replication_server::{Replication, ReplicationServer};
use rations_server::pb::{self, admin_client::AdminClient, data_client::DataClient, Acks};
use rations_server::reserved::copy_mark;
use rations_server::{
    copy_slots, follow_master, run_election, serve, slot_of, AckConfig, AckLevel, ElectionConfig,
    Holder, MemoryElector, MemorySlotStore, Node, Router, RouterConfig, SlotStore, SlotTable,
    SLOTS,
};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

#[path = "support/dictionaries.rs"]
mod dictionaries;
mod support;

use dictionaries::dictionaries;
use support::typed;
use support::typed_seed::{numeric_sortable, tag, IndexSpec};

const LEASE: Duration = Duration::from_millis(800);
const RENEW: Duration = Duration::from_millis(100);
/// How long a master that is about to be killed goes on without renewing: its replicas report a
/// few times meanwhile, so their verdicts name its last renewal. A master that dies before that is
/// not replaced (docs/SPEC.md, section 8.3).
const SETTLE: Duration = Duration::from_millis(300);
const LIMIT: Duration = Duration::from_secs(30);
/// How long an elected pod waits for the confirmations of a write.
const ACK_TIMEOUT: Duration = Duration::from_secs(2);

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + LIMIT;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The table of a source partition that holds every slot and a new one that holds none, and the
/// listeners of the pods of both.
async fn layout(source: usize, new: usize) -> (SlotTable, Vec<TcpListener>) {
    let mut listeners = Vec::new();
    for _ in 0..source + new {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let mut pods: Vec<String> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().to_string())
        .collect();
    let new = pods.split_off(source);
    let table = SlotTable::first(vec![pods.clone()]).unwrap();
    (table.with_pods(vec![pods, new]).unwrap(), listeners)
}

fn router(partition: u32, table: &SlotTable) -> Arc<Router> {
    Arc::new(Router::new(RouterConfig::of_table(partition, table)).unwrap())
}

/// A pod and what runs for it.
struct Pod {
    node: Arc<Node>,
    addr: std::net::SocketAddr,
    /// The election, which is also one of the `tasks`.
    election: Option<tokio::task::AbortHandle>,
    tasks: Vec<JoinHandle<()>>,
    stop: Option<oneshot::Sender<()>>,
}

impl Pod {
    fn start(node: Node, listener: TcpListener) -> Self {
        let node = Arc::new(node);
        let addr = listener.local_addr().unwrap();
        let (stop, stopped) = oneshot::channel::<()>();
        let serving = Arc::clone(&node);
        let server = tokio::spawn(async move {
            let stopped = async {
                let _ = stopped.await;
            };
            let _ = serve(serving, listener, stopped).await;
        });
        let follower = tokio::spawn(follow_master(Arc::clone(&node)));
        Self {
            node,
            addr,
            tasks: vec![server, follower],
            election: None,
            stop: Some(stop),
        }
    }

    /// A pod whose role `lease` decides.
    fn elected(
        name: &str,
        partition: u32,
        table: &SlotTable,
        lease: &Arc<MemoryElector>,
        listener: TcpListener,
    ) -> Self {
        Self::elected_over(
            database(1 << 20, None),
            name,
            partition,
            table,
            lease,
            listener,
        )
    }

    /// [`elected`](Self::elected) with a database of its own.
    fn elected_over(
        db: Database,
        name: &str,
        partition: u32,
        table: &SlotTable,
        lease: &Arc<MemoryElector>,
        listener: TcpListener,
    ) -> Self {
        Self::elected_waiting(db, name, partition, table, lease, listener, ACK_TIMEOUT)
    }

    /// [`elected_over`](Self::elected_over) with an `ack_timeout` of its own.
    fn elected_waiting(
        db: Database,
        name: &str,
        partition: u32,
        table: &SlotTable,
        lease: &Arc<MemoryElector>,
        listener: TcpListener,
        ack_timeout: Duration,
    ) -> Self {
        let node = Node::elected(db, name)
            .with_router(router(partition, table))
            .with_ack_config(AckConfig {
                default_acks: AckLevel::Leader,
                min_insync_replicas: 1,
                replica_lag_max: Duration::from_secs(5),
                ack_timeout,
            });
        let mut pod = Self::start(node, listener);
        let election = tokio::spawn(run_election(
            Arc::clone(&pod.node),
            Arc::clone(lease) as _,
            Holder::new(name, pod.addr.to_string()),
            ElectionConfig {
                lease_duration: LEASE,
                renew_interval: RENEW,
                orphan_restore_after: Duration::from_secs(3600),
            },
        ));
        pod.election = Some(election.abort_handle());
        pod.tasks.push(election);
        pod
    }

    fn copy(&mut self, slots: &[u32]) {
        let copy = copy_slots(Arc::clone(&self.node), 0, slots.to_vec());
        self.tasks.push(tokio::spawn(copy));
    }

    fn db(&self) -> &Database {
        self.node.database()
    }

    async fn typed(&self) -> pb::rations_client::RationsClient<tonic::transport::Channel> {
        typed(&support::Pod {
            node: Arc::clone(&self.node),
            grpc: self.addr,
        })
        .await
    }

    /// Ends it as a killed process would: no renewals, no more answers.
    fn kill(&mut self) {
        if let Some(election) = self.election.take() {
            election.abort();
            if self.node.is_master() {
                std::thread::sleep(SETTLE);
            }
        }
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl Drop for Pod {
    fn drop(&mut self) {
        if let Some(election) = self.election.take() {
            election.abort();
        }
        self.kill();
    }
}

fn database(log_buffer_bytes: usize, clock: Option<Arc<ManualClock>>) -> Database {
    let mut config = Config {
        log_enabled: true,
        log_buffer_bytes,
        ..Config::default()
    };
    if let Some(clock) = clock {
        config.clock = clock;
    }
    Database::new(config)
}

type Record = (Vec<(String, Vec<u8>)>, Option<Duration>);

/// The schema and the records of every collection, each with its time to live. With `slots` only
/// the records that a copy of them has to hold. The mark of a copy is left out.
fn state(
    db: &Database,
    slots: Option<&[u32]>,
) -> BTreeMap<String, (String, BTreeMap<String, Record>)> {
    let mut state = BTreeMap::new();
    for name in db.list_collections() {
        if name == copy_mark(1) {
            continue;
        }
        let collection = db.collection(&name).unwrap();
        let mut records = BTreeMap::new();
        for shard in 0..collection.shard_count() {
            let (keys, _) = collection
                .scan_keys(shard, Default::default(), usize::MAX)
                .unwrap();
            for key in keys {
                let Some(fields) = collection.get(&key) else {
                    continue;
                };
                let mut fields: Vec<(String, Vec<u8>)> = fields
                    .into_iter()
                    .map(|(field, value)| (field.to_string(), value))
                    .collect();
                fields.sort();
                // A suggestion is where the dictionary it names is.
                let dictionary = fields.iter().find(|(field, _)| field == "__sug_dict");
                let placed = dictionary.map_or(key.clone(), |(_, name)| {
                    String::from_utf8(name.clone()).unwrap()
                });
                let everywhere =
                    ["__rations_indexes", "__rations_aliases"].contains(&name.as_str());
                if everywhere || slots.is_none_or(|slots| slots.contains(&slot_of(&placed))) {
                    let left = collection.ttl(&key).flatten();
                    records.insert(key, (fields, left));
                }
            }
        }
        state.insert(name, (format!("{:?}", collection.schema()), records));
    }
    state
}

/// Waits until `copy` has all that `source` has logged.
async fn copied(source: &Pod, copy: &Pod) {
    wait_until("the copy", || {
        copy.node.copied_lsn() >= source.db().latest_lsn().max(1)
    })
    .await;
}

// ------------------------------------------------------------------ the property test

#[derive(Clone, Debug)]
enum Op {
    Set(u8, u8, u8),
    Remove(u8, u8),
    Delete(u8),
    Expire(u8, u8),
    Persist(u8),
    Advance(u8),
    CreateIndex(u8),
    AlterIndex(u8),
    DropIndex(u8, bool),
    Alias(u8, u8),
    DropAlias(u8),
    Suggest(u8, u8, u8),
    Unsuggest(u8, u8),
    Item(u8, u8),
    DropItems,
}

fn op() -> impl Strategy<Value = Op> {
    let n = any::<u8>;
    prop_oneof![
        8 => (n(), n(), n()).prop_map(|(k, f, v)| Op::Set(k, f, v)),
        2 => (n(), n()).prop_map(|(k, f)| Op::Remove(k, f)),
        2 => n().prop_map(Op::Delete),
        3 => (n(), n()).prop_map(|(k, s)| Op::Expire(k, s)),
        1 => n().prop_map(Op::Persist),
        1 => n().prop_map(Op::Advance),
        2 => n().prop_map(Op::CreateIndex),
        1 => n().prop_map(Op::AlterIndex),
        1 => (n(), any::<bool>()).prop_map(|(i, d)| Op::DropIndex(i, d)),
        1 => (n(), n()).prop_map(|(a, i)| Op::Alias(a, i)),
        1 => n().prop_map(Op::DropAlias),
        5 => (n(), n(), n()).prop_map(|(d, t, s)| Op::Suggest(d, t, s)),
        1 => (n(), n()).prop_map(|(d, t)| Op::Unsuggest(d, t)),
        3 => (n(), n()).prop_map(|(k, v)| Op::Item(k, v)),
        1 => Just(Op::DropItems),
    ]
}

/// A key of a hash, or for the last ones the name of a suggestion dictionary.
fn key(n: u8) -> String {
    match n % 40 {
        d @ 36.. => dictionary(d),
        n => format!("{}:{n}", ["a", "b", "c"][usize::from(n % 3)]),
    }
}

fn dictionary(n: u8) -> String {
    format!("dict{}", n % 4)
}

fn index(n: u8) -> String {
    format!("ix{}", n % 3)
}

/// Does `op` on the source; one that does not fit what is there is refused, and changes nothing.
async fn apply(
    source: &Pod,
    client: &mut pb::rations_client::RationsClient<tonic::transport::Channel>,
    op: Op,
) {
    let field = |n: u8| ["cat", "qty", "note"][usize::from(n % 3)].to_owned();
    match op {
        Op::Set(k, f, v) => {
            let fields = vec![pb::Field {
                name: field(f),
                value: v.to_string().into_bytes(),
            }];
            let _ = client
                .hash_set(pb::HashSetRequest {
                    key: key(k),
                    fields,
                })
                .await;
        }
        Op::Remove(k, f) => {
            let fields = vec![field(f)];
            let _ = client
                .hash_remove(pb::HashRemoveRequest {
                    key: key(k),
                    fields,
                })
                .await;
        }
        Op::Delete(k) => {
            let keys = vec![key(k)];
            let _ = client.delete_keys(pb::KeysRequest { keys }).await;
        }
        Op::Expire(k, s) => {
            let seconds = i64::from(s % 5) + 1;
            let _ = client
                .expire_key(pb::ExpireKeyRequest {
                    key: key(k),
                    seconds,
                })
                .await;
        }
        Op::Persist(k) => {
            let _ = client.persist_key(pb::HashKeyRequest { key: key(k) }).await;
        }
        Op::CreateIndex(i) => {
            let spec = IndexSpec {
                name: &index(i),
                prefixes: &[["a:", "b:", "c:"][usize::from(i % 3)]],
                fields: vec![tag("cat")],
            };
            let _ = client.create_index(spec.request()).await;
        }
        Op::AlterIndex(i) => {
            let add_fields = vec![numeric_sortable("qty")];
            let _ = client
                .alter_index(pb::AlterIndexRequest {
                    name: index(i),
                    add_fields,
                })
                .await;
        }
        Op::DropIndex(i, delete_documents) => {
            let _ = client
                .drop_index(pb::DropIndexRequest {
                    name: index(i),
                    delete_documents,
                })
                .await;
        }
        Op::Alias(a, i) => {
            let alias = format!("alias{}", a % 3);
            let _ = client
                .update_alias(pb::AliasRequest {
                    alias,
                    index: index(i),
                })
                .await;
        }
        Op::DropAlias(a) => {
            let alias = format!("alias{}", a % 3);
            let _ = client
                .delete_alias(pb::AliasRequest {
                    alias,
                    index: String::new(),
                })
                .await;
        }
        Op::Suggest(d, t, s) => {
            let request = pb::SuggestAddRequest {
                dict: dictionary(d),
                text: format!("text {}", t % 20),
                score: f64::from(s),
                incr: s % 2 == 0,
                payload: None,
            };
            let _ = client.suggest_add(request).await;
        }
        Op::Unsuggest(d, t) => {
            let text = format!("text {}", t % 20);
            let _ = client
                .suggest_delete(pb::SuggestDeleteRequest {
                    dict: dictionary(d),
                    text,
                })
                .await;
        }
        Op::Item(k, v) => {
            let db = source.db();
            let items = match db.collection("items") {
                Ok(items) => items,
                Err(_) => db
                    .create_collection("items", Schema::new().numeric("n"))
                    .unwrap(),
            };
            items
                .insert(&key(k), &[("n", v.to_string().as_bytes())])
                .unwrap();
        }
        Op::DropItems => {
            let _ = source.db().drop_collection("items");
        }
        // The caller moves the clock.
        Op::Advance(_) => {}
    }
}

/// Has the record `key` expire soon, renews it, and lets the first time pass before the copy can
/// have read of the second.
fn renew_late(db: &Database, clocks: &[Arc<ManualClock>], key: &str, s: u8) {
    let second = Duration::from_secs(1);
    for name in db.list_collections() {
        let collection = db.collection(&name).unwrap();
        if collection.expire(key, second) {
            collection.expire(key, second * (u32::from(s % 5) + 2));
        }
    }
    for clock in clocks {
        clock.advance(second);
    }
}

/// Runs `ops` on a source; a new partition of a master and a replica copies `slots` from the
/// operation `begin` on.
/// The clocks of the new partition are `ahead` by so many seconds, its replica's by twice as many.
/// With `late` every record that is to expire is renewed late.
async fn copy_equals_source(
    ops: Vec<Op>,
    begin: usize,
    slots: Vec<u32>,
    log_buffer: usize,
    ahead: u64,
    late: bool,
) {
    let (table, listeners) = layout(1, 2).await;
    let start = UNIX_EPOCH + Duration::from_secs(1_000_000);
    let clocks = [0, ahead, 2 * ahead]
        .map(|ahead| Arc::new(ManualClock::new(start + Duration::from_secs(ahead))));
    let db = |at: usize| database(log_buffer, Some(Arc::clone(&clocks[at])));
    let mut listeners = listeners.into_iter();
    let mut listener = || listeners.next().unwrap();
    let node = Node::new(db(0), "source").with_router(router(0, &table));
    let source = Pod::start(node, listener());
    let node = Node::new(db(1), "new").with_router(router(1, &table));
    let mut new = Pod::start(node, listener());
    let node = Node::replica(db(2), "replica", new.addr.to_string());
    let replica = Pod::start(node.with_router(router(1, &table)), listener());
    let mut client = source.typed().await;
    // What is left of an earlier copy goes.
    new.db()
        .create_collection(&copy_mark(1), Schema::new())
        .unwrap();
    let stray = new.db().create_collection("stray", Schema::new()).unwrap();
    stray.insert("k", &[("f", b"1".as_slice())]).unwrap();

    let begin = begin.min(ops.len());
    for (i, op) in ops.into_iter().enumerate() {
        if i == begin {
            new.copy(&slots);
        }
        if let Op::Advance(s) = op {
            // The copy and its replica may get the entries before this only after a record has expired.
            for clock in &clocks {
                clock.advance(Duration::from_secs(u64::from(s % 4) + 1));
            }
        } else if let (true, &Op::Expire(k, s)) = (late, &op) {
            renew_late(source.db(), &clocks, &key(k), s);
        } else {
            apply(&source, &mut client, op).await;
        }
    }
    if new.tasks.len() == 2 {
        new.copy(&slots);
    }
    // One change that is of no slot in particular, so that there is something to copy.
    source
        .db()
        .create_collection("last", Schema::new())
        .unwrap();
    copied(&source, &new).await;
    followed(&new, &replica).await;
    let now = rations::expiry::Clock::now(&*clocks[0]);
    clocks[1].set(now);
    clocks[2].set(now);
    let want = state(source.db(), Some(&slots));
    assert_eq!(state(new.db(), None), want);
    assert_eq!(state(replica.db(), None), want);
}

/// Waits until `replica` has all that `master` has logged.
async fn followed(master: &Pod, replica: &Pod) {
    wait_until("the replica of the copy", || {
        replica.node.is_synced() && replica.node.applied_lsn() == master.db().latest_lsn()
    })
    .await;
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 24, max_shrink_iters: 200, ..ProptestConfig::default() })]

    #[test]
    fn a_copy_equals_the_records_of_its_slots(
        ops in prop::collection::vec(op(), 1..150),
        begin in 0usize..150,
        parts in 2u32..5,
        // The small one rolls over while the copy is made.
        log_buffer in prop_oneof![Just(1usize << 20), Just(8 << 10)],
    ) {
        let slots: Vec<u32> = (0..SLOTS).filter(|slot| slot / 7 % parts == 0).collect();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(copy_equals_source(ops, begin, slots, log_buffer, 0, false));
    }

    /// Expiries pass at the new partition before the changes of them arrive.
    #[test]
    fn a_copy_whose_clock_is_ahead_equals_the_records_of_its_slots(
        ops in prop::collection::vec(op(), 1..150),
        begin in 0usize..150,
        ahead in 1u64..20,
    ) {
        let slots: Vec<u32> = (0..SLOTS).filter(|slot| slot / 7 % 2 == 0).collect();
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(copy_equals_source(ops, begin, slots, 1 << 20, ahead, false));
    }

    /// The same when records expire before the copy hears that they were renewed.
    #[test]
    fn a_copy_that_is_late_equals_the_records_of_its_slots(
        ops in prop::collection::vec(
            prop_oneof![
                3 => (0u8..8, any::<u8>()).prop_map(|(k, s)| Op::Expire(k, s)),
                1 => (0u8..8).prop_map(Op::Persist),
                2 => (0u8..8, any::<u8>(), any::<u8>()).prop_map(|(k, f, v)| Op::Set(k, f, v)),
                1 => (0u8..8, any::<u8>()).prop_map(|(k, f)| Op::Remove(k, f)),
                1 => any::<u8>().prop_map(Op::Advance),
                2 => op(),
            ],
            1..150,
        ),
        begin in 0usize..100,
        log_buffer in prop_oneof![Just(1usize << 20), Just(8 << 10)],
    ) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(copy_equals_source(ops, begin, half(), log_buffer, 0, true));
    }
}

/// The copy begins before the source has logged anything, and the clock moves first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_of_an_empty_source_waits_for_nothing() {
    let ops = vec![Op::Advance(1), Op::Set(1, 0, 1)];
    copy_equals_source(ops, 0, half(), 1 << 20, 0, false).await;
}

/// The clocks of the new partition are ahead: the old expiry passes there before the change of it
/// arrives, for the copy, for its replica and for a replica that starts only then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_and_its_replicas_keep_what_is_due() {
    let (table, listeners) = layout(1, 3).await;
    let start = UNIX_EPOCH + Duration::from_secs(1_000_000);
    let clock = Arc::new(ManualClock::new(start));
    let ahead = Arc::new(ManualClock::new(start));
    let db = |clock: &Arc<ManualClock>| database(1 << 20, Some(Arc::clone(clock)));
    let mut listeners = listeners.into_iter();
    let mut listener = || listeners.next().unwrap();
    let node = Node::new(db(&clock), "source").with_router(router(0, &table));
    let source = Pod::start(node, listener());
    let items = source.db().create_collection("items", Schema::new());
    let items = items.unwrap();
    let old = [("old", b"1".as_slice())];
    for key in ["extended", "persisted", "written again", "left"] {
        let ttl = Duration::from_secs(10);
        items.insert_with_ttl(key, &old, ttl).unwrap();
    }
    let node = Node::new(db(&ahead), "new").with_router(router(1, &table));
    let mut new = Pod::start(node, listener());
    let replica = |name| {
        let node = Node::replica(db(&ahead), name, new.addr.to_string());
        node.with_router(router(1, &table))
    };
    let first = Pod::start(replica("first"), listener());
    let late = replica("late");
    new.copy(&(0..SLOTS).collect::<Vec<_>>());
    copied(&source, &new).await;
    followed(&new, &first).await;

    ahead.advance(Duration::from_secs(11));
    // The threads that remove what is due run every 100 ms.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let late = Pod::start(late, listener());
    followed(&new, &late).await;
    for pod in [&new, &first, &late] {
        assert_eq!(pod.db().collection("items").unwrap().len(), 0);
    }
    assert!(items.expire("extended", Duration::from_secs(100)));
    assert!(items.persist("persisted"));
    // Gone at the source, so this is a new record: it has nothing of the old one.
    clock.advance(Duration::from_secs(11));
    let fresh = [("fresh", b"2".as_slice())];
    items.set_fields("written again", &fresh).unwrap();
    copied(&source, &new).await;
    let want = state(source.db(), None);
    assert_eq!(want["items"].1.len(), 3);
    for pod in [&first, &late] {
        followed(&new, pod).await;
    }
    for pod in [&new, &first, &late] {
        assert_eq!(state(pod.db(), None), want);
    }
}

/// The slots have moved, but the data is still marked as a copy (with an S3 sink the mark waits for the
/// store): a replica that knows the new table loads it, and keeps what is due like every other pod.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_knows_the_new_table_keeps_what_is_due_in_a_copy() {
    let (table, listeners) = layout(1, 3).await;
    let mut listeners = listeners.into_iter().skip(1);
    let start = UNIX_EPOCH + Duration::from_secs(1_000_000);
    let clock = Arc::new(ManualClock::new(start));
    let ahead = Arc::new(ManualClock::new(start + Duration::from_secs(11)));
    // The log is too short to begin with it.
    let db = database(4 << 10, Some(clock));
    db.create_collection(&copy_mark(1), Schema::new()).unwrap();
    let node = Node::new(db, "new").with_router(router(1, &table));
    let new = Pod::start(node, listeners.next().unwrap());
    let items = new.db().create_collection("items", Schema::new()).unwrap();
    let ttl = Duration::from_secs(10);
    items.insert_with_ttl("k", &[("n", b"1")], ttl).unwrap();
    put(new.db(), 0..1000, "1");

    let moved = table.with_moved(&half(), 1).unwrap();
    let replica = |name, known| {
        let db = database(1 << 20, Some(Arc::clone(&ahead)));
        Node::replica(db, name, new.addr.to_string()).with_router(router(1, known))
    };
    let old = Pod::start(
        replica("knows the old table", &table),
        listeners.next().unwrap(),
    );
    let late = Pod::start(
        replica("knows the new table", &moved),
        listeners.next().unwrap(),
    );
    for pod in [&old, &late] {
        followed(&new, pod).await;
        assert_eq!(pod.node.full_syncs(), 1);
    }
    assert!(items.persist("k"));
    for pod in [&old, &late] {
        followed(&new, pod).await;
        assert!(pod.db().collection(&copy_mark(1)).is_ok());
    }
    let has = |pod: &Pod| pod.db().collection("items").unwrap().exists("k");
    assert_eq!((has(&old), has(&late)), (true, true));
}

/// Once the slots have moved, the partition removes what is due like any other, on its master and on its
/// replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_that_got_its_slots_removes_what_is_due() {
    let (table, listeners) = layout(1, 2).await;
    let before = UNIX_EPOCH + Duration::from_secs(1_000_000);
    let after = before + Duration::from_secs(11);
    let clock = Arc::new(ManualClock::new(before));
    let db = |clock: &Arc<ManualClock>| database(1 << 20, Some(Arc::clone(clock)));
    let mut listeners = listeners.into_iter();
    let mut listener = || listeners.next().unwrap();
    let still = Arc::new(ManualClock::new(before));
    let node = Node::new(db(&still), "source").with_router(router(0, &table));
    let source = Pod::start(node, listener());
    let routers = [router(1, &table), router(1, &table)];
    let node = Node::new(db(&clock), "new").with_router(Arc::clone(&routers[0]));
    let mut new = Pod::start(node, listener());
    let node = Node::replica(db(&clock), "replica", new.addr.to_string());
    let replica = Pod::start(node.with_router(Arc::clone(&routers[1])), listener());
    let slots = half();
    let mut keys = (0..).map(|i| format!("k{i}"));
    let key = keys.find(|key| slots.contains(&slot_of(key))).unwrap();
    let items = source.db().create_collection("items", Schema::new());
    let ttl = Duration::from_secs(10);
    let items = items.unwrap();
    items.insert_with_ttl(&key, &[("n", b"1")], ttl).unwrap();
    new.copy(&slots);
    copied(&source, &new).await;
    followed(&new, &replica).await;

    // Reads never show what is due: only a clock that goes back tells whether it is still stored.
    let stored = |pod: &Pod| {
        clock.set(before);
        let stored = pod.db().collection("items").unwrap().exists(&key);
        clock.set(after);
        stored
    };
    clock.set(after);
    // The threads that remove what is due run every 100 ms.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(stored(&new) && stored(&replica));

    let moved = table.with_moved(&slots, 1).unwrap();
    for router in &routers {
        router.set_table(moved.clone()).unwrap();
    }
    for pod in [&new, &replica] {
        let marked = || pod.db().collection(&copy_mark(1)).is_ok();
        wait_until("the mark to go", || !marked()).await;
        wait_until("what is due to go", || !stored(pod)).await;
    }
}

// ------------------------------------------------------------------ masters that die

fn put(db: &Database, keys: std::ops::Range<u32>, value: &str) {
    let items = db
        .collection("items")
        .or_else(|_| db.create_collection("items", Schema::new().numeric("n")))
        .unwrap();
    for i in keys {
        items
            .insert(&format!("k{i}"), &[("n", value.as_bytes())])
            .unwrap();
    }
}

fn half() -> Vec<u32> {
    (0..SLOTS).filter(|slot| slot % 2 == 1).collect()
}

/// Two pods of `partition`; the first leads and the second is in sync.
async fn pair(
    names: [&str; 2],
    partition: u32,
    table: &SlotTable,
    listeners: &mut impl Iterator<Item = TcpListener>,
) -> [Pod; 2] {
    pair_waiting(names, partition, table, listeners, ACK_TIMEOUT).await
}

/// [`pair`] whose pods wait `ack_timeout` for the confirmations of a write.
async fn pair_waiting(
    names: [&str; 2],
    partition: u32,
    table: &SlotTable,
    listeners: &mut impl Iterator<Item = TcpListener>,
    ack_timeout: Duration,
) -> [Pod; 2] {
    let lease = MemoryElector::new(LEASE);
    let mut elected = |name| {
        let db = database(1 << 20, None);
        let listener = listeners.next().unwrap();
        Pod::elected_waiting(db, name, partition, table, &lease, listener, ack_timeout)
    };
    let [first, second] = names;
    let master = elected(first);
    wait_until("a master", || master.node.is_master()).await;
    let replica = elected(second);
    wait_until("a replica in sync", || {
        replica.node.is_synced() && replica.node.is_eligible()
    })
    .await;
    [master, replica]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_survives_a_failover() {
    let (table, listeners) = layout(2, 2).await;
    let mut listeners = listeners.into_iter();
    let [mut a, b] = pair(["a", "b"], 0, &table, &mut listeners).await;
    let [mut c, mut d] = pair(["c", "d"], 1, &table, &mut listeners).await;
    put(a.db(), 0..2000, "1");
    let slots = half();
    c.copy(&slots);
    d.copy(&slots);
    copied(&a, &c).await;
    assert_eq!(state(c.db(), None), state(a.db(), Some(&slots)));
    // A record only the copy has: one that starts from an empty database loses it.
    let stray = |pod: &Pod| {
        let items = pod.db().collection("items").unwrap();
        items.insert("stray", &[("n", b"1".as_slice())]).unwrap();
    };
    stray(&c);

    followed(&a, &b).await;
    a.kill();
    wait_until("b to lead", || b.node.is_master()).await;
    // Changes the copy can only get from the new master.
    let items = b.db().collection("items").unwrap();
    for i in 0..500 {
        items.delete(&format!("k{i}"));
    }
    put(b.db(), 1500..2500, "2");
    // The copy from `a` had an LSN of the same numbers.
    wait_until("the copy from b", || {
        !c.db()
            .collection("items")
            .is_ok_and(|items| items.exists("stray"))
    })
    .await;
    copied(&b, &c).await;
    assert_eq!(state(c.db(), None), state(b.db(), Some(&slots)));

    stray(&c);
    followed(&c, &d).await;
    assert!(d.db().collection("items").unwrap().exists("stray"));
    c.kill();
    wait_until("d to lead", || d.node.is_master()).await;
    put(b.db(), 2400..2600, "3");
    copied(&b, &d).await;
    assert_eq!(state(d.db(), None), state(b.db(), Some(&slots)));
    // It goes on following.
    put(b.db(), 0..100, "4");
    copied(&b, &d).await;
    assert_eq!(state(d.db(), None), state(b.db(), Some(&slots)));
}

/// A new partition whose build lacks the analyzer of an index never says that it has the slots, so a split
/// does not hand them over; one that has it copies them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_without_the_analyzer_is_never_complete() {
    let (table, listeners) = layout(1, 1).await;
    let mut listeners = listeners.into_iter();
    let lease = MemoryElector::new(LEASE);
    let a = Pod::elected("a", 0, &table, &lease, listeners.next().unwrap());
    wait_until("a master", || a.node.is_master()).await;
    put(a.db(), 0..500, "1");

    let db = Database::new(Config {
        log_enabled: true,
        features: Features::none(),
        ..Config::default()
    });
    let lease = MemoryElector::new(LEASE);
    let listener = listeners.next().unwrap();
    let mut without = Pod::elected_over(db, "without", 1, &table, &lease, listener);
    let slots = half();
    without.copy(&slots);
    copied(&a, &without).await;

    // The index arrives in the log that the copy follows, then in the snapshot of each new try.
    let field = pb::IndexField {
        name: "t".to_owned(),
        r#type: pb::IndexFieldType::Text.into(),
        analyzer: Some("chinese".to_owned()),
        ..Default::default()
    };
    let index = pb::CreateIndexRequest {
        name: "shop".to_owned(),
        prefixes: vec!["shop:".to_owned()],
        fields: vec![field],
        ..Default::default()
    };
    a.typed().await.create_index(index).await.unwrap();
    wait_until("the copy to stop", || without.node.copied_lsn() == 0).await;
    // Time for more tries.
    let end = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < end {
        assert_eq!(without.node.copied_lsn(), 0);
        assert!(without.db().collection("shop").is_err());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(without);

    let lease = MemoryElector::new(LEASE);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut with = Pod::elected("with", 1, &table, &lease, listener);
    with.copy(&slots);
    copied(&a, &with).await;
    assert!(with.db().collection("shop").is_ok());
    assert_eq!(state(with.db(), None), state(a.db(), Some(&slots)));
}

/// As [`a_copy_without_the_analyzer_is_never_complete`], for dictionaries that are files, with records in
/// the index: a pod that has them takes every record of the slots.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_without_the_dictionary_is_never_complete() {
    let there = tokio::task::spawn_blocking(dictionaries).await.unwrap();
    let with_words = |dictionary_dir: Option<&std::path::Path>| {
        Database::new(Config {
            log_enabled: true,
            dictionary_dir: dictionary_dir.map(std::path::Path::to_owned),
            ..Config::default()
        })
    };
    let (table, listeners) = layout(1, 1).await;
    let mut listeners = listeners.into_iter();
    let lease = MemoryElector::new(LEASE);
    let db = with_words(Some(&there));
    let a = Pod::elected_over(db, "a", 0, &table, &lease, listeners.next().unwrap());
    wait_until("a master", || a.node.is_master()).await;
    let mut client = a.typed().await;
    for (n, analyzer) in ["japanese", "korean"].into_iter().enumerate() {
        let field = pb::IndexField {
            name: "t".to_owned(),
            r#type: pb::IndexFieldType::Text.into(),
            analyzer: Some(analyzer.to_owned()),
            ..Default::default()
        };
        let index = pb::CreateIndexRequest {
            name: analyzer.to_owned(),
            prefixes: vec![format!("{n}:")],
            fields: vec![field],
            ..Default::default()
        };
        client.create_index(index).await.unwrap();
    }
    let mut write = async |range: std::ops::Range<u32>| {
        for n in range {
            let field = pb::Field {
                name: "t".to_owned(),
                value: "東京に住んだ 학교에서".into(),
            };
            let hash = pb::HashSetRequest {
                key: format!("{}:{n}", n % 2),
                fields: vec![field],
            };
            client.hash_set(hash).await.unwrap();
        }
    };
    write(0..300).await;

    let slots = half();
    let mut listener = listeners.next();
    for dir in [None, Some(std::path::Path::new("/no/dictionaries"))] {
        let on = match listener.take() {
            Some(first) => first,
            None => TcpListener::bind("127.0.0.1:0").await.unwrap(),
        };
        let lease = MemoryElector::new(LEASE);
        let mut without = Pod::elected_over(with_words(dir), "without", 1, &table, &lease, on);
        without.copy(&slots);
        let end = Instant::now() + Duration::from_millis(1500);
        while Instant::now() < end {
            assert_eq!(without.node.copied_lsn(), 0);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    let lease = MemoryElector::new(LEASE);
    let on = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut with = Pod::elected_over(with_words(Some(&there)), "with", 1, &table, &lease, on);
    with.copy(&slots);
    write(300..400).await;
    copied(&a, &with).await;
    let expected = state(a.db(), Some(&slots));
    assert_eq!(state(with.db(), None), expected);
    for (name, term) in [("japanese", "住む"), ("korean", "학교")] {
        let query = Query::new().filter(Filter::eq("t", term));
        let found = with.db().collection(name).unwrap().query(&query).unwrap();
        let records = expected[name].1.len();
        assert!(records > 0);
        assert_eq!(found.total, records as u64, "{name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_is_not_a_replica() {
    let (table, listeners) = layout(2, 1).await;
    let mut listeners = listeners.into_iter();
    // The test is about who counts as a replica, not about how fast one confirms. The limit stays
    // below `LIMIT`: a write that is on its way when the replica dies waits it out.
    let waiting = Duration::from_secs(10);
    let [a, mut b] = pair_waiting(["a", "b"], 0, &table, &mut listeners, waiting).await;
    put(a.db(), 0..1000, "1");
    followed(&a, &b).await;
    let full_syncs = b.node.full_syncs();

    let lease = MemoryElector::new(LEASE);
    let mut c = Pod::elected("c", 1, &table, &lease, listeners.next().unwrap());
    let slots = half();
    c.copy(&slots);
    let uri = format!("http://{}", a.addr);
    let mut data = DataClient::connect(uri.clone()).await.unwrap();
    let mut insert = async |key: String| {
        let request = pb::InsertRequest {
            collection: "items".into(),
            key,
            fields: vec![pb::Field {
                name: "n".into(),
                value: b"2".to_vec(),
            }],
            acks: Acks::All as i32,
            ..Default::default()
        };
        data.insert(request).await
    };
    for i in 0..200 {
        insert(format!("late{i}")).await.unwrap();
    }
    copied(&a, &c).await;
    assert_eq!(state(c.db(), None), state(a.db(), Some(&slots)));

    // The source knows one replica, which has followed all along.
    let mut admin = AdminClient::connect(uri).await.unwrap();
    let status = admin
        .cluster_status(pb::ClusterStatusRequest::default())
        .await;
    let status = status.unwrap().into_inner();
    let source = status.partitions.iter().find(|p| p.partition == 0).unwrap();
    let replicas: Vec<_> = source
        .replicas
        .iter()
        .map(|r| (r.node.as_str(), r.in_sync))
        .collect();
    assert_eq!(replicas, [("b", true)]);
    assert_eq!(b.node.full_syncs(), full_syncs);

    // Nor does the copy stand in for a replica: without one, a write to all has too few.
    b.kill();
    let deadline = Instant::now() + LIMIT;
    let refused = loop {
        if let Err(status) = insert("alone".into()).await {
            if status.message().starts_with("NOT_ENOUGH_REPLICAS") {
                break status;
            }
        }
        assert!(Instant::now() < deadline, "the copy counts as a replica");
    };
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    // It is still there and follows.
    put(a.db(), 0..10, "3");
    copied(&a, &c).await;
    assert_eq!(state(c.db(), None), state(a.db(), Some(&slots)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_that_gets_a_slot_is_not_written_any_more() {
    let (table, listeners) = layout(1, 1).await;
    let mut listeners = listeners.into_iter();
    let node = Node::new(database(1 << 20, None), "source").with_router(router(0, &table));
    let source = Pod::start(node, listeners.next().unwrap());
    let own = router(1, &table);
    let node = Node::new(database(1 << 20, None), "new").with_router(Arc::clone(&own));
    let new = Pod::start(node, listeners.next().unwrap());
    put(source.db(), 0..100, "1");
    let slots = half();
    let copy = tokio::spawn(copy_slots(Arc::clone(&new.node), 0, slots.clone()));
    copied(&source, &new).await;
    let before = state(new.db(), None);

    let mut moved = table.slots().to_vec();
    for &slot in &slots {
        moved[slot as usize] = 1;
    }
    let next = SlotTable::new(table.version() + 1, moved, table.pods().to_vec()).unwrap();
    assert!(own.set_table(next).unwrap());
    put(source.db(), 0..200, "2");
    tokio::time::timeout(LIMIT, copy).await.unwrap().unwrap();
    assert_eq!(new.node.copied_lsn(), 0);
    // A change may have been on its way already, but the data is not dropped.
    assert!(state(new.db(), None)["items"].1.len() >= before["items"].1.len());
}

/// The source deletes what it has handed over, and its stream says so before the pod that copies
/// has heard of the new table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_does_not_follow_the_deletes_after_the_slots_moved() {
    let (table, listeners) = layout(1, 1).await;
    let mut listeners = listeners.into_iter();
    let store = Arc::new(MemorySlotStore::default());
    store.replace(None, &table).await.unwrap();
    let giver = router(0, &table);
    let node = Node::new(database(1 << 20, None), "source").with_router(Arc::clone(&giver));
    let source = Pod::start(node, listeners.next().unwrap());
    let own = Router::new(RouterConfig::of_table(1, &table)).unwrap();
    let own = Arc::new(own.with_store(store.clone()));
    let node = Node::new(database(1 << 20, None), "new").with_router(Arc::clone(&own));
    let new = Pod::start(node, listeners.next().unwrap());
    put(source.db(), 0..100, "1");
    let slots = half();
    let copy = tokio::spawn(copy_slots(Arc::clone(&new.node), 0, slots.clone()));
    copied(&source, &new).await;
    let before = state(new.db(), None);
    assert!(!before["items"].1.is_empty());

    let next = table.with_moved(&slots, 1).unwrap();
    store.replace(Some(table.version()), &next).await.unwrap();
    assert_eq!(own.table().version(), table.version());
    giver.set_table(next.clone()).unwrap();
    wait_until("the source to delete them", || {
        let stored = source.db().collection("items").unwrap().with_leaving();
        stored.len() + before["items"].1.len() == 100
    })
    .await;
    tokio::time::timeout(LIMIT, copy).await.unwrap().unwrap();
    assert_eq!(own.table().version(), next.version());
    assert_eq!(state(new.db(), None), before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_of_no_slot_or_from_a_replica_is_refused() {
    let (table, listeners) = layout(1, 1).await;
    let mut listeners = listeners.into_iter();
    let node = Node::new(database(1 << 20, None), "source").with_router(router(0, &table));
    let source = Pod::start(node, listeners.next().unwrap());
    let node = Node::replica(database(1 << 20, None), "replica", source.addr.to_string());
    let replica = Pod::start(node, listeners.next().unwrap());
    let ask = async |pod: &Pod, slots: Vec<u32>| {
        let uri = format!("http://{}", pod.addr);
        let mut client = ReplicationClient::connect(uri).await.unwrap();
        let answer = client
            .copy_slots(pb::CopySlotsRequest {
                slots,
                ..Default::default()
            })
            .await;
        answer.map(|_| ()).map_err(|status| status.code())
    };
    assert_eq!(
        ask(&source, vec![]).await,
        Err(tonic::Code::InvalidArgument)
    );
    assert_eq!(
        ask(&source, vec![SLOTS]).await,
        Err(tonic::Code::InvalidArgument)
    );
    assert_eq!(ask(&source, vec![0]).await, Ok(()));
    assert_eq!(
        ask(&replica, vec![0]).await,
        Err(tonic::Code::FailedPrecondition)
    );
}

// ------------------------------------------------------------------ writes during the copy

/// The records of [`large_source`].
const RECORDS: usize = 4000;

/// What a [`Relay`] saw of the streams that it passed on.
#[derive(Default)]
struct Seen {
    streams: AtomicUsize,
    /// Batches with entries before the end of the snapshot.
    between: AtomicUsize,
    /// The entries that were announced after the snapshot, and the LSN after them.
    tail: AtomicU64,
    end: AtomicU64,
}

/// Stands between a source and a copy, and passes the snapshot on slowly.
#[derive(Clone)]
struct Relay {
    source: ReplicationClient<Channel>,
    /// The source is one of an older version, which does not know that entries may come between the shards.
    old: bool,
    /// How many streams, from the first on, it breaks off once some entries came between the shards.
    cuts: usize,
    seen: Arc<Seen>,
}

#[tonic::async_trait]
impl Replication for Relay {
    type CopySlotsStream = ReceiverStream<Result<pb::ReplicationMessage, Status>>;

    async fn copy_slots(
        &self,
        request: Request<pb::CopySlotsRequest>,
    ) -> Result<Response<Self::CopySlotsStream>, Status> {
        let mut request = request.into_inner();
        if self.old {
            request.entries_between_shards = false;
        }
        let mut from = self.source.clone().copy_slots(request).await?.into_inner();
        let seen = Arc::clone(&self.seen);
        let cut = seen.streams.fetch_add(1, Ordering::AcqRel) < self.cuts;
        let (to, stream) = mpsc::channel(1);
        tokio::spawn(async move {
            let (mut ended, mut passed) = (false, 0);
            while let Some(message) = from.message().await.transpose() {
                match message.as_ref().map(|message| &message.message) {
                    Ok(Some(Message::SnapshotChunk(_))) => {
                        tokio::time::sleep(Duration::from_millis(60)).await;
                    }
                    Ok(Some(Message::SnapshotEnd(end))) => {
                        ended = true;
                        seen.tail.store(end.tail_entries, Ordering::Release);
                        seen.end.store(end.next_lsn, Ordering::Release);
                    }
                    Ok(Some(Message::Entries(batch))) if !ended && !batch.entries.is_empty() => {
                        seen.between.fetch_add(1, Ordering::AcqRel);
                        passed += 1;
                    }
                    _ => {}
                }
                if to.send(message).await.is_err() || (cut && passed == 3) {
                    return;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(stream)))
    }

    type StreamStream = Self::CopySlotsStream;

    async fn stream(
        &self,
        _: Request<pb::ReplicationRequest>,
    ) -> Result<Response<Self::StreamStream>, Status> {
        Err(Status::unimplemented("not relayed"))
    }

    async fn report_applied(
        &self,
        _: Request<pb::AppliedReport>,
    ) -> Result<Response<pb::AppliedAck>, Status> {
        Err(Status::unimplemented("not relayed"))
    }

    async fn split_check(
        &self,
        _: Request<pb::SplitCheckRequest>,
    ) -> Result<Response<pb::SplitCheckReply>, Status> {
        Err(Status::unimplemented("not relayed"))
    }

    async fn copy_step(
        &self,
        _: Request<pb::CopyStepRequest>,
    ) -> Result<Response<pb::CopyStepReply>, Status> {
        Err(Status::unimplemented("not relayed"))
    }
}

/// A database with [`RECORDS`] records of 5 kB in 128 shards.
fn large_source(log_buffer_bytes: usize) -> Database {
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(128).unwrap(),
        log_enabled: true,
        log_buffer_bytes,
        ..Config::default()
    });
    let items = db
        .create_collection("items", Schema::new().numeric("n"))
        .unwrap();
    for i in 0..RECORDS {
        let fields = [("n", b"1".as_slice()), ("v", &[b'v'; 5000])];
        items.insert(&format!("k{i}"), &fields).unwrap();
    }
    db
}

/// Changes, deletes, expires and creates records at a steady rate until `stop`, and now and then
/// makes and drops a collection.
fn write_steadily(db: &Database, stop: &AtomicBool) {
    let items = db.collection("items").unwrap();
    let mut random = 0x9e37_79b9_7f4a_7c15_u64;
    let mut below = |n: usize| {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        usize::try_from(random % n as u64).unwrap()
    };
    let mut round = 0;
    while !stop.load(Ordering::Acquire) {
        round += 1;
        if round % 100 == 0 {
            // It sorts before `items`, so the snapshot is past it.
            let _ = db.drop_collection("extra");
            let extra = db.create_collection("extra", Schema::new()).unwrap();
            for i in 0..20 {
                let value = round.to_string();
                let fields = [("round", value.as_bytes())];
                extra.insert(&format!("k{i}"), &fields).unwrap();
            }
        }
        for _ in 0..10 {
            // A quarter of the keys is new at first.
            let key = format!("k{}", below(RECORDS + RECORDS / 3));
            let n = below(1_000_000).to_string();
            let fields = [("n", n.as_bytes()), ("w", &[b'w'; 500])];
            match below(10) {
                0 => drop(items.delete(&key)),
                1 => drop(items.expire(&key, Duration::from_millis(300))),
                2 => drop(items.persist(&key)),
                3 => items
                    .insert_with_ttl(&key, &fields, Duration::from_millis(500))
                    .unwrap(),
                4..=6 => items.insert(&key, &fields).unwrap(),
                _ => items.set_fields(&key, &fields).unwrap(),
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Runs a [`Relay`] at `listener` before the pod at `source`.
async fn relay(
    source: std::net::SocketAddr,
    listener: TcpListener,
    old: bool,
    cuts: usize,
) -> (JoinHandle<()>, Arc<Seen>) {
    // By default 2 MB of a stream are on their way and room is given back by the megabyte: the
    // source would read a dozen of these small shards at once, then none for over a second.
    let channel = Channel::from_shared(format!("http://{source}"))
        .unwrap()
        .initial_stream_window_size(65_535)
        .initial_connection_window_size(65_535);
    let relay = Relay {
        source: ReplicationClient::new(channel.connect().await.unwrap()),
        old,
        cuts,
        seen: Arc::default(),
    };
    let seen = Arc::clone(&relay.seen);
    let relaying = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(ReplicationServer::new(relay))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await;
    });
    (relaying, seen)
}

/// Copies half of the slots through a slow [`Relay`] while the source is written to all the time.
/// Gives how often everything that the log of the source held was dropped from it before the copy
/// was complete, and what the relay saw.
async fn copy_under_writes(log_buffer_bytes: usize, old: bool) -> (usize, Arc<Seen>) {
    let (table, listeners) = layout(1, 1).await;
    let mut listeners = listeners.into_iter();
    let node = Node::new(large_source(log_buffer_bytes), "source");
    // The table names the relay as the pod of the source.
    let at_relay = listeners.next().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = Pod::start(node.with_router(router(0, &table)), listener);
    let (relaying, seen) = relay(source.addr, at_relay, old, 0).await;
    let node = Node::new(database(1 << 20, None), "new").with_router(router(1, &table));
    let mut new = Pod::start(node, listeners.next().unwrap());

    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (node, stop) = (Arc::clone(&source.node), Arc::clone(&stop));
        std::thread::spawn(move || write_steadily(node.database(), &stop))
    };
    let slots = half();
    new.copy(&slots);
    let db = source.db();
    let (mut rolled, mut mark) = (0, db.latest_lsn() + 1);
    let deadline = Instant::now() + 2 * LIMIT;
    let reached = loop {
        assert!(Instant::now() < deadline, "no copy, {rolled} rolls");
        let copied = new.node.copied_lsn();
        if copied > 0 {
            break copied;
        }
        if db.log_range(mark, 0).is_none() {
            rolled += 1;
            mark = db.latest_lsn() + 1;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    };
    // It told nothing before it had the tail, which a hand-over relies on.
    let end = seen.end.load(Ordering::Acquire);
    assert!(end > 0 && reached + 1 >= end, "{reached} before {end}");
    // It follows on while the writes do.
    let latest = db.latest_lsn();
    wait_until("the copy follows", || new.node.copied_lsn() > latest).await;
    assert!(!writer.is_finished());
    stop.store(true, Ordering::Release);
    writer.join().unwrap();
    copied(&source, &new).await;
    assert_eq!(seen.streams.load(Ordering::Acquire), 1, "tries");
    // What is to expire has, so both are read in the same state.
    tokio::time::sleep(Duration::from_millis(600)).await;
    let want = state(db, Some(&slots));
    let count = want["items"].1.len();
    assert!(count > RECORDS / 8, "{count} records");
    assert!(state(new.db(), None) == want, "they differ");
    relaying.abort();
    (rolled, seen)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_converges_under_sustained_writes() {
    let (rolled, seen) = copy_under_writes(640 << 10, false).await;
    println!("the log rolled over {rolled} times");
    assert!(rolled >= 3, "the log rolled over {rolled} times");
    assert!(seen.between.load(Ordering::Acquire) > 0);
}

/// Such a source does not know what the copy asks for: every entry comes after the snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_from_an_older_source_completes() {
    let (_, seen) = copy_under_writes(256 << 20, true).await;
    assert_eq!(seen.between.load(Ordering::Acquire), 0);
    assert!(seen.tail.load(Ordering::Acquire) > 100);
}

/// Between the shards come only the entries of the slots, up to an LSN that is told; a copy of an
/// older version, which does not ask for them, gets none there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_gets_entries_between_the_shards_only_if_it_asks() {
    let (table, listeners) = layout(1, 1).await;
    let node = Node::new(large_source(256 << 20), "source").with_router(router(0, &table));
    let source = Pod::start(node, listeners.into_iter().next().unwrap());
    let items = source.db().collection("items").unwrap();
    let mut client = ReplicationClient::connect(format!("http://{}", source.addr))
        .await
        .unwrap();
    let slots = half();
    for asks in [true, false] {
        let request = pb::CopySlotsRequest {
            slots: slots.clone(),
            entries_between_shards: asks,
        };
        let mut stream = client.copy_slots(request).await.unwrap().into_inner();
        let (mut begun, mut between, mut told) = (false, 0, 0);
        loop {
            match stream.message().await.unwrap().unwrap().message {
                Some(Message::SnapshotChunk(_)) if !begun => {
                    begun = true;
                    // More than the stream holds is still to be read.
                    for i in 0..RECORDS {
                        items.set_fields(&format!("k{i}"), &[("n", b"2")]).unwrap();
                    }
                }
                Some(Message::Entries(batch)) => {
                    assert!(asks, "entries in the middle of the snapshot");
                    assert!(batch.next_lsn >= told, "{} after {told}", batch.next_lsn);
                    told = batch.next_lsn;
                    for bytes in &batch.entries {
                        let entry = LogEntry::decode(bytes).unwrap();
                        let (_, key) = entry.op.target().unwrap();
                        assert!(slots.contains(&slot_of(key)), "{key}");
                        assert!(entry.lsn < told);
                        between += 1;
                    }
                }
                Some(Message::SnapshotEnd(end)) => {
                    assert!(end.next_lsn >= told);
                    break;
                }
                _ => {}
            }
        }
        assert_eq!(between > 0, asks, "{between}");
    }
}

// ------------------------------------------------------------------ what else happens meanwhile

/// Waits until `seen` has entries between the shards of the stream that runs.
async fn in_the_middle(seen: &Seen) {
    wait_until("entries between the shards", || {
        seen.between.load(Ordering::Acquire) >= 3
    })
    .await;
    assert_eq!(seen.end.load(Ordering::Acquire), 0, "the snapshot is over");
}

/// Any operation, from random bytes.
fn random_op(next: &mut impl FnMut() -> u8) -> Op {
    let kind = next();
    let (a, b, c) = (next(), next(), next());
    match kind % 32 {
        0..=6 => Op::Set(a, b, c),
        7 => Op::Remove(a, b),
        8 | 9 => Op::Delete(a),
        10..=12 => Op::Expire(a, b),
        13 => Op::Persist(a),
        14 => Op::Advance(a),
        15 | 16 => Op::CreateIndex(a),
        17 | 18 => Op::AlterIndex(a),
        // The records of the last index go with it.
        19 => Op::DropIndex(a, a % 3 == 2),
        20 => Op::Alias(a, b),
        21 => Op::DropAlias(a),
        22..=26 => Op::Suggest(a, b, c),
        27 => Op::Unsuggest(a, b),
        28..=30 => Op::Item(a, b),
        _ => Op::DropItems,
    }
}

/// Indexes, aliases, dictionaries and collections come, change and go while the shards arrive, and
/// records expire at the copy before it hears that they were renewed. A replica of the copy, whose log is
/// too short for the copy, has the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_equals_its_slots_when_indexes_change_between_the_shards() {
    let (table, listeners) = layout(1, 2).await;
    let mut listeners = listeners.into_iter();
    let start = UNIX_EPOCH + Duration::from_secs(1_000_000);
    let clocks = [0, 7, 14].map(|s| Arc::new(ManualClock::new(start + Duration::from_secs(s))));
    let db = |at: usize, log_buffer_bytes| {
        Database::new(Config {
            shards_per_collection: NonZeroUsize::new(64).unwrap(),
            log_enabled: true,
            log_buffer_bytes,
            clock: Arc::clone(&clocks[at]) as _,
            ..Config::default()
        })
    };
    let at_relay = listeners.next().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let node = Node::new(db(0, 256 << 20), "source").with_router(router(0, &table));
    let source = Pod::start(node, listener);
    let (relaying, seen) = relay(source.addr, at_relay, false, 0).await;
    let node = Node::new(db(1, 1 << 20), "new").with_router(router(1, &table));
    let mut new = Pod::start(node, listeners.next().unwrap());
    let node = Node::replica(db(2, 1 << 20), "replica", new.addr.to_string());
    let replica = Pod::start(
        node.with_router(router(1, &table)),
        listeners.next().unwrap(),
    );
    let mut client = source.typed().await;
    for i in 0..3 {
        apply(&source, &mut client, Op::CreateIndex(i)).await;
    }
    for i in 0..3000 {
        let fields = [
            ("cat", format!("c{}", i % 5).into_bytes()),
            ("note", vec![b'v'; 4000]),
        ];
        let fields = fields.map(|(name, value)| pb::Field {
            name: name.into(),
            value,
        });
        let request = pb::HashSetRequest {
            key: format!("{}:bulk \u{e9}\u{1f600}{i}", ["a", "b", "c"][i % 3]),
            fields: fields.to_vec(),
        };
        client.hash_set(request).await.unwrap();
    }

    let slots = half();
    new.copy(&slots);
    let mut random = 0x2545_f491_4f6c_dd1d_u64;
    let mut next = || {
        random ^= random << 13;
        random ^= random >> 7;
        random ^= random << 17;
        (random >> 32).to_le_bytes()[0]
    };
    let deadline = Instant::now() + 2 * LIMIT;
    let mut ops = 0;
    // Some more after the end of the snapshot.
    let mut after = 200;
    while after > 0 {
        assert!(Instant::now() < deadline, "no copy after {ops} operations");
        after -= usize::from(new.node.copied_lsn() > 0);
        let op = random_op(&mut next);
        match op {
            Op::Advance(_) => clocks
                .iter()
                .for_each(|c| c.advance(Duration::from_secs(1))),
            Op::Expire(k, s) if s % 2 == 0 => renew_late(source.db(), &clocks, &key(k), s),
            op => apply(&source, &mut client, op).await,
        }
        ops += 1;
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let between = seen.between.load(Ordering::Acquire);
    println!("{ops} operations, {between} batches between the shards");
    assert!(between > 10, "{between} batches");
    copied(&source, &new).await;
    followed(&new, &replica).await;
    let now = rations::expiry::Clock::now(&*clocks[0]);
    clocks[1].set(now);
    clocks[2].set(now);
    let want = state(source.db(), Some(&slots));
    assert!(state(new.db(), None) == want, "the copy differs");
    assert!(state(replica.db(), None) == want, "its replica differs");
    assert_eq!(seen.streams.load(Ordering::Acquire), 1, "tries");
    relaying.abort();
}

/// What the first try has loaded and applied is gone, though its records are deleted at the source
/// before the next one, and it never counts as loaded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_cut_between_the_shards_leaves_nothing() {
    let (table, listeners) = layout(1, 2).await;
    let mut listeners = listeners.into_iter();
    let node = Node::new(large_source(16 << 20), "source").with_router(router(0, &table));
    let at_relay = listeners.next().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = Pod::start(node, listener);
    let (relaying, seen) = relay(source.addr, at_relay, false, 2).await;
    let node = Node::new(database(1 << 20, None), "new").with_router(router(1, &table));
    let mut new = Pod::start(node, listeners.next().unwrap());
    let node = Node::replica(database(1 << 20, None), "replica", new.addr.to_string());
    let replica = Pod::start(
        node.with_router(router(1, &table)),
        listeners.next().unwrap(),
    );
    let slots = half();
    new.copy(&slots);
    let items = source.db().collection("items").unwrap();
    let mut round = 0;
    while seen.streams.load(Ordering::Acquire) < 3 {
        assert_eq!(new.node.copied_lsn(), 0);
        let made = source
            .db()
            .create_collection(&format!("made{round}"), Schema::new());
        for i in 0..20 {
            made.as_ref()
                .unwrap()
                .insert(&format!("k{i}"), &[])
                .unwrap();
            items.set_fields(&format!("k{i}"), &[("n", b"2")]).unwrap();
        }
        if round > 0 {
            let _ = source.db().drop_collection(&format!("made{}", round - 1));
        }
        round += 1;
        assert!(round < 3000, "the copy is not tried again");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for i in 0..RECORDS / 2 {
        items.delete(&format!("k{i}"));
    }
    copied(&source, &new).await;
    followed(&new, &replica).await;
    let want = state(source.db(), Some(&slots));
    assert!(state(new.db(), None) == want, "the copy differs");
    assert!(state(replica.db(), None) == want, "its replica differs");
    assert_eq!(seen.streams.load(Ordering::Acquire), 3, "tries");
    relaying.abort();
}

/// The log is too short even for one shard: the copy never counts as loaded, and is whole once the writes
/// are fewer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_whose_log_rolls_over_within_a_shard_starts_again() {
    let (table, listeners) = layout(1, 1).await;
    let mut listeners = listeners.into_iter();
    let node = Node::new(large_source(16 << 10), "source").with_router(router(0, &table));
    let at_relay = listeners.next().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = Pod::start(node, listener);
    let (relaying, seen) = relay(source.addr, at_relay, false, 0).await;
    let node = Node::new(database(1 << 20, None), "new").with_router(router(1, &table));
    let mut new = Pod::start(node, listeners.next().unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (node, stop) = (Arc::clone(&source.node), Arc::clone(&stop));
        std::thread::spawn(move || write_steadily(node.database(), &stop))
    };
    let slots = half();
    new.copy(&slots);
    wait_until("another try", || {
        assert_eq!(new.node.copied_lsn(), 0);
        seen.streams.load(Ordering::Acquire) >= 3
    })
    .await;
    stop.store(true, Ordering::Release);
    writer.join().unwrap();
    // What is to expire has.
    tokio::time::sleep(Duration::from_millis(600)).await;
    copied(&source, &new).await;
    assert!(
        state(new.db(), None) == state(source.db(), Some(&slots)),
        "they differ"
    );
    relaying.abort();
}

/// The source stays up but leads no longer: the copy goes on from the new master, without what only the
/// old one has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_from_a_source_that_loses_its_lease_starts_at_the_next_master() {
    let (mut table, listeners) = layout(2, 1).await;
    let mut listeners = listeners.into_iter();
    let [a, b] = pair(["a", "b"], 0, &table, &mut listeners).await;
    let value = [b'v'; 5000];
    let items = a
        .db()
        .create_collection("items", Schema::new().numeric("n"));
    let items = items.unwrap();
    for i in 0..2000 {
        let fields = [("n", b"1".as_slice()), ("v", &value)];
        items.insert(&format!("k{i}"), &fields).unwrap();
    }
    followed(&a, &b).await;
    let at_relay = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut pods = table.pods().to_vec();
    pods[0][0] = at_relay.local_addr().unwrap().to_string();
    table = table.with_pods(pods).unwrap();
    let (relaying, seen) = relay(a.addr, at_relay, false, 0).await;
    let lease = MemoryElector::new(LEASE);
    let mut c = Pod::elected("c", 1, &table, &lease, listeners.next().unwrap());
    wait_until("c to lead", || c.node.is_master()).await;
    let slots = half();
    c.copy(&slots);
    wait_until("the copy to begin", || {
        items.set_fields("k0", &[("n", b"2")]).unwrap();
        seen.between.load(Ordering::Acquire) >= 3
    })
    .await;
    // It does not renew its lease any more.
    a.tasks.last().unwrap().abort();
    wait_until("b to lead", || b.node.is_master()).await;
    // Nobody was told that these are written.
    if let Ok(items) = a.db().collection("items") {
        for i in 0..50 {
            let _ = items.insert(&format!("ghost{i}"), &[("n", b"1")]);
        }
    }
    let items = b.db().collection("items").unwrap();
    for i in 0..500 {
        items.delete(&format!("k{i}"));
    }
    put(b.db(), 1900..2100, "3");
    copied(&b, &c).await;
    let want = state(b.db(), Some(&slots));
    assert!(state(c.db(), None) == want, "they differ");
    assert!(!want["items"].1.keys().any(|key| key.starts_with("ghost")));
    relaying.abort();
}

/// Two partitions take slots from one. The first gets its own while the second still loads, so the source
/// deletes them between the shards of the second.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_is_exact_while_other_slots_leave_the_source() {
    let mut listeners = Vec::new();
    for _ in 0..3 {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let pods: Vec<Vec<String>> = listeners
        .iter()
        .map(|l| vec![l.local_addr().unwrap().to_string()])
        .collect();
    let table = SlotTable::first(vec![pods[0].clone()]).unwrap();
    let table = table.with_pods(pods).unwrap();
    let mut listeners = listeners.into_iter();
    let giver = router(0, &table);
    let node = Node::new(large_source(16 << 20), "source").with_router(Arc::clone(&giver));
    let at_relay = listeners.next().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let source = Pod::start(node, listener);
    let (relaying, seen) = relay(source.addr, at_relay, false, 0).await;
    let of = |rest: u32| (0..SLOTS).filter(|s| s % 4 == rest).collect::<Vec<u32>>();
    let (first, second) = (of(1), of(2));
    let routers = [router(1, &table), router(2, &table)];
    let mut start = |at: usize| {
        let node = Node::new(database(1 << 20, None), "new");
        let node = node.with_router(Arc::clone(&routers[at]));
        Pod::start(node, listeners.next().unwrap())
    };
    let (mut one, mut two) = (start(0), start(1));
    one.copy(&first);
    copied(&source, &one).await;
    seen.end.store(0, Ordering::Release);

    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (node, stop, first) = (Arc::clone(&source.node), Arc::clone(&stop), first.clone());
        std::thread::spawn(move || {
            let items = node.database().collection("items").unwrap();
            let mut n = 0_usize;
            while !stop.load(Ordering::Acquire) {
                n += 1;
                let key = format!("k{}", n * 7919 % (RECORDS + 500));
                if first.contains(&slot_of(&key)) {
                    continue;
                }
                let value = n.to_string();
                if n.is_multiple_of(5) {
                    items.delete(&key);
                } else {
                    items.set_fields(&key, &[("n", value.as_bytes())]).unwrap();
                }
                if n.is_multiple_of(10) {
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        })
    };
    two.copy(&second);
    in_the_middle(&seen).await;
    let before = state(one.db(), None);
    let next = table.with_moved(&first, 1).unwrap();
    for router in [&routers[1], &routers[0], &giver] {
        router.set_table(next.clone()).unwrap();
    }
    let left = || {
        let items = source.db().collection("items").unwrap().with_leaving();
        (0..RECORDS)
            .map(|i| format!("k{i}"))
            .filter(|key| first.contains(&slot_of(key)) && items.exists(key))
            .count()
    };
    wait_until("the source to delete them", || left() == 0).await;
    wait_until("the second copy", || two.node.copied_lsn() > 0).await;
    stop.store(true, Ordering::Release);
    writer.join().unwrap();
    copied(&source, &two).await;
    let mut got = state(two.db(), None);
    assert!(got.remove(&copy_mark(2)).is_some());
    assert!(got == state(source.db(), Some(&second)), "they differ");
    assert_eq!(
        state(one.db(), None)["items"].1.len(),
        before["items"].1.len()
    );
    relaying.abort();
}
