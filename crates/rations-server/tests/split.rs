//! Slots change owner while the cluster serves (`hand_over`): no answer shows it, no acknowledged
//! write is lost, whoever dies at whatever step, writes wait only for a short time, and the source
//! gets smaller. With `run_splits` the pods begin and finish the splits themselves.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::replication_client::ReplicationClient;
use rations_server::pb::split_status::Step;
use rations_server::pb::{self, admin_client::AdminClient, data_client::DataClient};
use rations_server::reserved::{copy_mark, HASHES};
use rations_server::{
    copy_slots, follow_master, follow_table, hand_over, run_election, run_splits, serve, slot_of,
    AckConfig, AckLevel, ElectionConfig, History, Holder, MemoryElector, MemoryProbe, MemoryUsage,
    Node, Replaced, Router, RouterConfig, SlotStore, SlotStoreError, SlotTable, Split, SLOTS,
};
use tokio::net::TcpListener;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::mpsc;
use tonic::transport::Channel;
use tonic::Streaming;

mod support;

use support::growing::{
    bind_again, field, records, wait_until, Growing, OfNode, Store, Switch, LIMIT, RECORD, ROOM,
};
use support::typed_seed::{numeric_sortable, tag, text, IndexSpec};

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const LEASE: Duration = Duration::from_millis(800);
const RENEW: Duration = Duration::from_millis(100);
/// How long a master that is about to be killed goes on without renewing: its replicas report a
/// few times meanwhile, so their verdicts name its last renewal. A master that dies before that is
/// not replaced (docs/SPEC.md, section 8.3).
const SETTLE: Duration = Duration::from_millis(300);
// ------------------------------------------------------------------ the cluster

/// A pod with a runtime of its own, so that it can be killed.
struct Pod {
    partition: u32,
    name: String,
    node: Arc<Node>,
    router: Arc<Router>,
    addr: std::net::SocketAddr,
    /// Until [`stop_renewing`](Self::stop_renewing).
    election: Option<tokio::task::AbortHandle>,
    runtime: Option<Runtime>,
}

impl Pod {
    fn alive(&self) -> bool {
        self.runtime.is_some()
    }

    /// Ends its election, so that it can be killed at once later.
    fn stop_renewing(&mut self) {
        if let Some(election) = self.election.take() {
            election.abort();
            if self.node.is_master() {
                std::thread::sleep(SETTLE);
            }
        }
    }

    /// Ends it as a killed process ends: nothing it does goes on.
    fn kill(&mut self) {
        self.stop_renewing();
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

impl Drop for Pod {
    fn drop(&mut self) {
        self.election = None;
        self.kill();
    }
}

/// Whether a slot moves.
type Moving = fn(u32) -> bool;

struct Plan {
    /// The pods of the source and of the new partition.
    pods: [usize; 2],
    /// How many pods of the new partition do not start.
    missing: usize,
    acks: AckLevel,
    pause: Duration,
    moving: Moving,
    /// Where the second pod of the source keeps its snapshots.
    snapshots: Option<PathBuf>,
    /// What every pod uses, with a memory guard; `None`: there is no guard.
    memory: Option<MemoryUsage>,
}

impl Default for Plan {
    fn default() -> Self {
        Self {
            pods: [2, 2],
            missing: 0,
            acks: AckLevel::All,
            pause: Duration::from_secs(2),
            moving: odd,
            snapshots: None,
            memory: None,
        }
    }
}

fn odd(slot: u32) -> bool {
    slot % 2 == 1
}

struct Cluster {
    pods: Vec<Pod>,
    store: Arc<Store>,
    leases: Vec<Arc<MemoryElector>>,
    listeners: Vec<std::net::TcpListener>,
    plan: Plan,
}

/// Whether the default plan moves `key`.
fn moves(key: &str) -> bool {
    odd(slot_of(key))
}

impl Cluster {
    /// A partition that holds every slot and a new one that holds none.
    async fn start(plan: Plan) -> Self {
        let mut listeners = Vec::new();
        for _ in 0..plan.pods[0] + plan.pods[1] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            listeners.push(listener);
        }
        let mut pods: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().unwrap().to_string())
            .collect();
        let new = pods.split_off(plan.pods[0]);
        let table = SlotTable::first(vec![pods.clone()]).unwrap();
        let table = table.with_pods(vec![pods, new]).unwrap();
        let store = Arc::new(Store::default());
        store.held.replace(None, &table).await.unwrap();
        listeners.reverse();
        let mut cluster = Self {
            pods: Vec::new(),
            store,
            leases: (0..2).map(|_| MemoryElector::new(LEASE)).collect(),
            listeners,
            plan,
        };
        for _ in 0..cluster.plan.pods.iter().sum::<usize>() - cluster.plan.missing {
            cluster.add_pod(&table);
            if cluster.pods.len() == 1 || cluster.pods.len() == cluster.plan.pods[0] + 1 {
                let node = Arc::clone(&cluster.pods.last().unwrap().node);
                wait_until("a master", || node.is_master()).await;
            }
        }
        cluster.in_sync().await;
        // A first master makes sure of the table: it replaces it, or finds that the other one did.
        let sure = |p: &Pod| !p.node.is_master() || p.router.table().version() > table.version();
        wait_until("the masters to know the table", || {
            cluster.pods.iter().all(sure)
        })
        .await;
        cluster
    }

    /// Starts the next pod.
    fn add_pod(&mut self, table: &SlotTable) {
        let listener = self.listeners.pop().unwrap();
        let pod = self.start_pod(self.pods.len(), listener, table);
        self.pods.push(pod);
    }

    /// Starts the dead pod `at` again at its address, with what its snapshots hold, if it has any.
    async fn restart(&mut self, at: usize, table: &SlotTable) {
        assert!(!self.pods[at].alive());
        let addr = self.pods[at].addr;
        let listener = bind_again(addr).await;
        listener.set_nonblocking(true).unwrap();
        let pod = self.start_pod(at, listener, table);
        let dead = std::mem::replace(&mut self.pods[at], pod);
        // A process that was killed writes no last snapshot, as a dropped database does.
        std::mem::forget(Arc::clone(&dead.node));
    }

    fn start_pod(&self, at: usize, listener: std::net::TcpListener, table: &SlotTable) -> Pod {
        let partition = u32::from(at >= self.plan.pods[0]);
        let name = format!("p{partition}-{at}");
        let runtime = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let guard = runtime.enter();
        let mut config = RouterConfig::of_table(partition, table);
        config.retry_delay = Duration::from_millis(250);
        let router = Router::new(config).unwrap().with_store(self.store.clone());
        let router = Arc::new(router);
        // As the server's `main` does it.
        let history = History::default();
        let db = Database::open(Config {
            log_enabled: true,
            log_buffer_bytes: 4 << 20,
            snapshot_dir: self.plan.snapshots.clone().filter(|_| at == 1),
            snapshot_interval: None,
            snapshot_tag: Some(history.tag()),
            keep_due: true,
            // Unused memory is freed shard by shard: as many on every machine, whatever its CPUs.
            shards_per_collection: NonZeroUsize::new(8).unwrap(),
            ..Config::default()
        });
        let node = Node::elected(db.unwrap(), &name).with_history(history);
        let checked = router.table().check_keys(node.database(), partition);
        checked.expect("the pod refuses to start");
        let node = node
            .with_router(Arc::clone(&router))
            .with_handover_pause(self.plan.pause)
            .with_ack_config(AckConfig {
                default_acks: self.plan.acks,
                min_insync_replicas: 1,
                replica_lag_max: Duration::from_secs(5),
                ack_timeout: Duration::from_secs(5),
            });
        let node = match self.plan.memory {
            Some(memory) => node.with_memory_probe(memory).with_memory_guard(90),
            None => node,
        };
        let node = Arc::new(node);
        let addr = listener.local_addr().unwrap();
        let listener = TcpListener::from_std(listener).unwrap();
        drop(guard);
        let serving = Arc::clone(&node);
        runtime.spawn(async move {
            let _ = serve(serving, listener, std::future::pending()).await;
        });
        runtime.spawn(follow_master(Arc::clone(&node)));
        let election = runtime.spawn(run_election(
            Arc::clone(&node),
            self.leases[partition as usize].clone(),
            Holder::new(&name, addr.to_string()),
            ElectionConfig {
                lease_duration: LEASE,
                renew_interval: RENEW,
                orphan_restore_after: Duration::from_secs(3600),
            },
        ));
        let election = Some(election.abort_handle());
        // The others only find out when they have to.
        if at % 2 == 1 {
            runtime.spawn(follow_table(Arc::clone(&router), self.store.clone()));
        }
        Pod {
            partition,
            name,
            node,
            router,
            addr,
            runtime: Some(runtime),
            election,
        }
    }

    async fn in_sync(&self) {
        wait_until("replicas in sync", || {
            let mut pods = self.pods.iter().filter(|p| p.alive());
            pods.all(|p| p.node.is_master() || (p.node.is_synced() && p.node.is_eligible()))
        })
        .await;
    }

    /// Every pod does its part.
    fn split(&self) {
        let slots: Vec<u32> = (0..SLOTS)
            .filter(|&slot| (self.plan.moving)(slot))
            .collect();
        for pod in self.pods.iter().filter(|p| p.alive()) {
            let (node, runtime) = (Arc::clone(&pod.node), pod.runtime.as_ref().unwrap());
            let slots = slots.clone();
            if pod.partition == 0 {
                runtime.spawn(async move { hand_over(node, 1, slots).await.unwrap() });
            } else {
                runtime.spawn(copy_slots(node, 0, slots));
            }
        }
    }

    fn master(&self, partition: u32) -> Option<usize> {
        self.pods
            .iter()
            .position(|p| p.partition == partition && p.alive() && p.node.is_leading_now())
    }

    async fn new_master(&self, partition: u32) -> usize {
        wait_until("a new master", || self.master(partition).is_some()).await;
        self.master(partition).unwrap()
    }

    /// Waits until the slots have moved and nothing is left of them.
    async fn split_is_over(&self) {
        self.moved(self.plan.moving).await;
    }

    /// As [`split_is_over`](Self::split_is_over), for these slots.
    async fn moved(&self, moving: impl Fn(u32) -> bool) {
        let deadline = Instant::now() + LIMIT;
        while self.store.table().await.holders() != [0, 1] {
            assert!(Instant::now() < deadline, "the slots do not move");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        wait_until("the records to go", || {
            let mut pods = self.pods.iter().filter(|p| p.alive());
            pods.all(|pod| {
                let db = pod.node.database();
                foreign_records(pod, &moving) == 0 && db.collection(&copy_mark(1)).is_err()
            })
        })
        .await;
    }

    async fn client(&self, at: usize) -> RationsClient<Channel> {
        let pod = support::Pod {
            node: Arc::clone(&self.pods[at].node),
            grpc: self.pods[at].addr,
        };
        support::typed(&pod).await
    }

    async fn status(&self, at: usize) -> Option<pb::SplitStatus> {
        self.partitions(at).await[0].split
    }

    /// What the pod `at` says about both partitions.
    async fn partitions(&self, at: usize) -> Vec<pb::PartitionStatus> {
        let uri = format!("http://{}", self.pods[at].addr);
        let mut admin = AdminClient::connect(uri).await.unwrap();
        let status = admin.cluster_status(pb::ClusterStatusRequest::default());
        status.await.unwrap().into_inner().partitions
    }
}

trait Leads {
    fn is_leading_now(&self) -> bool;
}

impl Leads for Node {
    fn is_leading_now(&self) -> bool {
        self.is_master() && !self.is_restoring()
    }
}

/// How many records `pod` stores that belong to the other partition, once the slots have moved.
fn foreign_records(pod: &Pod, moving: impl Fn(u32) -> bool) -> usize {
    let db = pod.node.database();
    let mut found = 0;
    for name in db.list_collections() {
        if name.starts_with("__rations_index") || name.starts_with("__rations_alias") {
            continue;
        }
        let Ok(collection) = db.collection(&name) else {
            continue;
        };
        let collection = collection.with_leaving();
        for shard in 0..collection.shard_count() {
            let (keys, _) = collection
                .scan_keys(shard, Default::default(), usize::MAX)
                .unwrap();
            let foreign = |key: &&String| u32::from(moving(slot_of(key))) != pod.partition;
            found += keys.iter().filter(foreign).count();
        }
    }
    found
}

// ------------------------------------------------------------------ the answers

/// What a pod answers to questions over all keys and about single ones, in a form that compares.
async fn answers(mut client: RationsClient<Channel>, keys: &[String]) -> Vec<String> {
    let mut all = Vec::new();
    let mut searches = Vec::new();
    for (query, with_scores) in [("*", false), ("red fox", true), ("@cat:{c1|c3}", false)] {
        searches.push(pb::SearchRequest {
            index: "ix".into(),
            query: query.into(),
            limit: Some(pb::SearchLimit {
                offset: 0,
                count: 5000,
            }),
            with_scores,
            ..Default::default()
        });
    }
    for search in searches {
        let reply = client.search(search.clone()).await;
        let reply = reply.unwrap_or_else(|e| panic!("{}: {e}", search.query));
        let reply = reply.into_inner();
        let mut documents: Vec<String> = reply
            .documents
            .iter()
            .map(|d| {
                let mut fields: Vec<_> = d.fields.iter().map(|f| format!("{f:?}")).collect();
                fields.sort();
                format!("{} {:?} {fields:?}", d.key, d.score)
            })
            .collect();
        documents.sort();
        all.push(format!("{}: {} {documents:?}", search.query, reply.total));
    }
    let group = pb::AggregateGroupBy {
        fields: vec!["cat".into()],
        reducers: vec![
            pb::AggregateReducer {
                function: "COUNT".into(),
                alias: "n".into(),
                ..Default::default()
            },
            pb::AggregateReducer {
                function: "SUM".into(),
                args: vec!["@qty".into()],
                alias: "sum".into(),
            },
        ],
    };
    let aggregate = pb::AggregateRequest {
        index: "ix".into(),
        query: "*".into(),
        steps: vec![pb::AggregateStep {
            kind: Some(pb::aggregate_step::Kind::GroupBy(group)),
        }],
        ..Default::default()
    };
    let reply = client.aggregate(aggregate).await.unwrap().into_inner();
    let mut rows: Vec<String> = reply.rows.iter().map(|r| format!("{r:?}")).collect();
    rows.sort();
    all.push(format!("aggregate: {} {rows:?}", reply.total));
    let pattern = "*".to_owned();
    let listed = client.list_keys(pb::ListKeysRequest { pattern }).await;
    let mut listed = listed.unwrap().into_inner().keys;
    listed.sort();
    all.push(format!("keys: {listed:?}"));
    let info = client.get_index(pb::GetIndexRequest { name: "ix".into() });
    let mut info = info.await.unwrap().into_inner();
    // The memory is not an answer about the records: those that move take it at both partitions
    // until the old one has deleted them.
    assert!(info.data_bytes > 0 && info.index_bytes > 0, "{info:?}");
    (info.data_bytes, info.index_bytes) = (0, 0);
    all.push(format!("index: {info:?}"));
    for key in keys {
        let request = pb::HashKeyRequest { key: key.clone() };
        let hash = client.hash_get_all(request).await.unwrap().into_inner();
        let mut fields: Vec<_> = hash.fields.iter().map(|f| format!("{f:?}")).collect();
        fields.sort();
        all.push(format!("{key}: {fields:?}"));
    }
    all
}

/// The writes, chosen by a counter, sent to the cluster and to the one database it has to equal.
async fn write(
    clients: &mut [RationsClient<Channel>],
    model: &mut RationsClient<Channel>,
    i: usize,
) {
    let mix = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 20;
    let key = format!("a:{}", mix % 300);
    let client = &mut clients[i % clients.len()];
    match mix % 19 {
        0..=9 => {
            let words = ["red fox", "red dog", "lazy fox fox", "a cat"][(mix >> 9) as usize % 4];
            let fields = vec![
                field("cat", format!("c{}", (mix >> 12) % 5)),
                field("qty", (mix >> 15) % 100),
                field("body", words),
            ];
            let request = pb::HashSetRequest { key, fields };
            let done = client.hash_set(request.clone()).await.unwrap().into_inner();
            assert_eq!(done, model.hash_set(request).await.unwrap().into_inner());
        }
        10 | 11 => {
            let keys = vec![key, format!("a:{}", (mix >> 9) % 300)];
            let request = pb::KeysRequest { keys };
            let done = client.delete_keys(request.clone()).await.unwrap();
            let want = model.delete_keys(request).await.unwrap();
            assert_eq!(done.into_inner(), want.into_inner());
        }
        12 | 13 => {
            let request = pb::HashIncrementRequest {
                key,
                field: "qty".into(),
                by: 3,
            };
            let done = client.hash_increment(request.clone()).await.unwrap();
            let want = model.hash_increment(request).await.unwrap();
            assert_eq!(done.into_inner(), want.into_inner());
        }
        14 => {
            let fields = vec!["cat".into()];
            let request = pb::HashRemoveRequest { key, fields };
            let done = client.hash_remove(request.clone()).await.unwrap();
            let want = model.hash_remove(request).await.unwrap();
            assert_eq!(done.into_inner(), want.into_inner());
        }
        15 | 16 => {
            // A hash that is written back whole must keep what it has, and its expiry.
            let seconds = 5000;
            let request = pb::ExpireKeyRequest { key, seconds };
            let done = client.expire_key(request.clone()).await.unwrap();
            let want = model.expire_key(request).await.unwrap();
            assert_eq!(done.into_inner(), want.into_inner());
        }
        17 => {
            let request = pb::HashKeyRequest { key };
            let done = client.persist_key(request.clone()).await.unwrap();
            let want = model.persist_key(request).await.unwrap();
            assert_eq!(done.into_inner(), want.into_inner());
        }
        // Moves hashes between collections.
        _ => {
            let name = "other".to_owned();
            let spec = IndexSpec {
                name: &name,
                prefixes: &["a:1", "a:2"],
                fields: vec![tag("cat")],
            };
            for client in [client, model] {
                if client.create_index(spec.request()).await.is_err() {
                    let request = pb::DropIndexRequest {
                        name: name.clone(),
                        delete_documents: false,
                    };
                    client.drop_index(request).await.unwrap();
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn answers_stay_exact_during_a_split() {
    let cluster = Cluster::start(Plan::default()).await;
    let mut switches = cluster.store.intercept();
    let one = support::cluster(1).await;
    let mut model = support::typed(&one[0]).await;
    let mut clients = Vec::new();
    for at in 0..cluster.pods.len() {
        clients.push(cluster.client(at).await);
    }
    let spec = IndexSpec {
        name: "ix",
        prefixes: &["a:"],
        fields: vec![tag("cat"), numeric_sortable("qty"), text("body")],
    };
    clients[0].create_index(spec.request()).await.unwrap();
    model.create_index(spec.request()).await.unwrap();
    let keys: Vec<String> = (0..300).step_by(37).map(|i| format!("a:{i}")).collect();
    let exact = async |when: &str, clients: &[RationsClient<Channel>], model: &RationsClient<_>| {
        let want = answers(model.clone(), &keys).await;
        let all = clients.iter().map(|c| answers(c.clone(), &keys));
        for (at, got) in futures::future::join_all(all).await.into_iter().enumerate() {
            for (got, want) in got.iter().zip(&want) {
                assert_eq!(got, want, "pod {at}, {when}");
            }
        }
    };

    let mut i = 0;
    while i < 600 {
        write(&mut clients, &mut model, i).await;
        i += 1;
    }
    exact("before", &clients, &model).await;
    cluster.split();
    let switch = loop {
        exact("while it is copied", &clients, &model).await;
        // The switch may begin at any moment, also while a write waits for it. So no write may be
        // awaited here without looking for the switch: nobody would answer it, and both time out.
        let next = write(&mut clients, &mut model, i);
        let mut next = std::pin::pin!(next);
        let switch = tokio::select! {
            () = &mut next => None,
            switch = switches.recv() => switch,
        };
        i += 1;
        if let Some(switch) = switch {
            // The writes wait, the reads do not: not even while the outcome is unknown.
            let (read, table) = (switch.read, switch.table.clone());
            let reads = &mut Vec::new();
            for at in 0..cluster.pods.len() {
                reads.push(cluster.client(at).await);
            }
            for client in &mut *reads {
                let pattern = "*".to_owned();
                let request = pb::ListKeysRequest { pattern };
                client.list_keys(request).await.unwrap();
            }
            let written = cluster.store.held.replace(read, &table).await.unwrap();
            assert_eq!(written, Replaced::Written);
            // The source has no answer yet, and must not answer by what it knew.
            for client in reads {
                let request = pb::HashGetRequest {
                    key: "a:1".into(),
                    field: "cat".into(),
                };
                client.hash_get(request).await.unwrap();
            }
            assert!(switch.answer.send(Ok(Replaced::Written)).is_ok());
            next.await;
            break table;
        }
        if cluster.store.table().await.holders().len() == 2 {
            panic!("the switch was not intercepted");
        }
    };
    assert_eq!(cluster.store.table().await, switch);
    for _ in 0..40 {
        exact("after the switch", &clients, &model).await;
        write(&mut clients, &mut model, i).await;
        i += 1;
    }
    cluster.split_is_over().await;
    exact("at the end", &clients, &model).await;
    assert_eq!(cluster.status(0).await, None);
}

/// While the source waits for the answer of the store, another pod may follow the new table
/// already: what the new partition acknowledges, the source must not deny.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_in_doubt_does_not_answer_by_its_old_table() {
    let cluster = Cluster::start(Plan::default()).await;
    let mut switches = cluster.store.intercept();
    let key = (0..).map(|i| format!("k{i}")).find(|k| moves(k)).unwrap();
    let source = format!("http://{}", cluster.pods[0].addr);
    let mut admin = AdminClient::connect(source.clone()).await.unwrap();
    let request = pb::CreateCollectionRequest {
        name: "items".into(),
        ..Default::default()
    };
    admin.create_collection(request).await.unwrap();
    let mut old = DataClient::connect(source).await.unwrap();
    let put = |value: &str| pb::InsertRequest {
        collection: "items".into(),
        key: key.clone(),
        fields: vec![field("v", value)],
        ..Default::default()
    };
    old.insert(put("1")).await.unwrap();
    cluster.split();
    let switch = tokio::time::timeout(LIMIT, switches.recv()).await;
    let switch = switch.unwrap().unwrap();
    let written = cluster.store.held.replace(switch.read, &switch.table).await;
    assert_eq!(written.unwrap(), Replaced::Written);
    // The new partition's second pod follows the store; its master learns it from the call.
    let new = &cluster.pods[3];
    wait_until("the new table", || new.router.table().holders().len() == 2).await;
    let mut data = DataClient::connect(format!("http://{}", new.addr)).await;
    data.as_mut().unwrap().insert(put("2")).await.unwrap();
    let get = pb::GetRequest {
        collection: "items".into(),
        key: key.clone(),
        ..Default::default()
    };
    let found = old.get(get.clone()).await.unwrap().into_inner();
    assert_eq!(found.fields, vec![field("v", "2")]);
    let query = pb::CountRequest {
        collection: "items".into(),
        ..Default::default()
    };
    assert_eq!(old.count(query).await.unwrap().into_inner().count, 1);
    // A write goes to the new owner too, also if the source never hears from the store.
    drop(switch.answer);
    old.insert(put("3")).await.unwrap();
    let found = old.get(get).await.unwrap().into_inner();
    assert_eq!(found.fields, vec![field("v", "3")]);
    cluster.split_is_over().await;
}

// ------------------------------------------------------------------ failures

/// What the writers know: per key, the last value acknowledged and the last one tried.
type Ledger = Arc<Mutex<BTreeMap<String, (u64, u64)>>>;

/// Writes rising values, each key by one writer, through any pod that lives, until told to stop. It
/// reads each acknowledged value back at once.
async fn writer(
    id: usize,
    addrs: Vec<std::net::SocketAddr>,
    ledger: Ledger,
    stop: Arc<AtomicBool>,
) {
    let mut clients = Vec::new();
    for addr in addrs {
        let channel = Channel::from_shared(format!("http://{addr}")).unwrap();
        clients.push(RationsClient::new(channel.connect_lazy()));
    }
    let mut i = id;
    while !stop.load(Ordering::SeqCst) {
        i += 1;
        let key = format!("w{id}:{}", i * 7 % 40);
        let value = {
            let mut ledger = ledger.lock();
            let entry = ledger.entry(key.clone()).or_default();
            entry.1 += 1;
            entry.1
        };
        let request = pb::HashSetRequest {
            key: key.clone(),
            fields: vec![field("n", value)],
        };
        let at = i % clients.len();
        let limit = Duration::from_secs(8);
        let done = tokio::time::timeout(limit, clients[at].hash_set(request)).await;
        if !matches!(done, Ok(Ok(_))) {
            tokio::time::sleep(Duration::from_millis(5)).await;
            continue;
        }
        ledger.lock().entry(key.clone()).or_default().0 = value;
        let request = pb::HashGetRequest {
            key: key.clone(),
            field: "n".into(),
        };
        let at = (i / 3) % clients.len();
        if let Ok(Ok(read)) = tokio::time::timeout(limit, clients[at].hash_get(request)).await {
            let read = String::from_utf8(read.into_inner().value).unwrap();
            assert_eq!(read, value.to_string(), "{key} right after its write");
        }
    }
}

/// The moment at which something fails.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Failure {
    /// A master dies while the slots are copied.
    Copying(u32),
    /// A master dies when the copy has ended and the table is about to be replaced, which then
    /// never happens (the source) or goes on (the new master).
    BeforeTheTable(u32),
    /// As before, and the change of the table arrives only when the next master leads.
    LateTable(u32),
    /// A master dies once the table is replaced, before the source knows.
    AfterTheTable(u32),
    /// A master dies while the source deletes what it handed over.
    Cleaning(u32),
    /// The Kubernetes API fails: the change is not written.
    NotWritten,
    /// It is written, but the answer is lost.
    AnswerLost,
    /// It is written, and then the API is away for longer than the pause.
    Away(bool),
}

/// What the source answers when it cannot find out whether the slots have moved: the calls about
/// other keys go on.
async fn calls_while_nobody_knows(mut client: RationsClient<Channel>) {
    let set = |key: &String| pb::HashSetRequest {
        key: key.clone(),
        fields: vec![field("n", 1)],
    };
    let get = |key: &String| pb::HashGetRequest {
        key: key.clone(),
        field: "n".into(),
    };
    let key = |moving| {
        let mut keys = (0..).map(|i| format!("f{i}"));
        keys.find(|key| moves(key) == moving).unwrap()
    };
    let (moving, stays) = (key(true), key(false));
    let start = Instant::now();
    let read = client.hash_get(get(&stays)).await.unwrap().into_inner();
    assert_eq!(read.value, b"1");
    client.hash_set(set(&stays)).await.unwrap();
    let took = start.elapsed();
    assert!(took < Duration::from_secs(1), "{took:?}");
    let read = client.hash_get(get(&moving)).await.unwrap_err();
    assert_eq!(read.code(), tonic::Code::Unavailable);
    let start = Instant::now();
    let write = client.hash_set(set(&moving)).await.unwrap_err();
    let took = start.elapsed();
    assert_eq!(write.code(), tonic::Code::Unavailable);
    let pause = Plan::default().pause;
    let about = pause - Duration::from_millis(100)..pause + Duration::from_secs(1);
    assert!(about.contains(&took), "{took:?}");
}

async fn survives(failure: Failure) {
    let plan = Plan {
        pods: [3, 3],
        ..Plan::default()
    };
    let mut cluster = Cluster::start(plan).await;
    let mut switches = cluster.store.intercept();
    // Enough that deleting them takes a while.
    let filler = 6000;
    {
        let mut client = cluster.client(0).await;
        for from in (0..filler).step_by(1000) {
            let entries = (from..from + 1000).map(|i| pb::HashEntry {
                key: format!("f{i}"),
                fields: vec![field("n", 1)],
            });
            let request = pb::HashSetManyRequest {
                entries: entries.collect(),
            };
            client.hash_set_many(request).await.unwrap();
        }
    }
    let ledger = Ledger::default();
    let stop = Arc::new(AtomicBool::new(false));
    let addrs: Vec<_> = cluster.pods.iter().map(|p| p.addr).collect();
    let writers: Vec<_> = (0..4)
        .map(|id| writer(id, addrs.clone(), Arc::clone(&ledger), Arc::clone(&stop)))
        .map(tokio::spawn)
        .collect();
    // A master that is killed while it does something that takes a while stops renewing first.
    if let Failure::Copying(partition) = failure {
        cluster.pods[partition as usize * 3].stop_renewing();
    }
    cluster.split();

    if let Failure::Copying(partition) = failure {
        let new = Arc::clone(&cluster.pods[3].node);
        wait_until("the copy to begin", || {
            !new.database().list_collections().is_empty()
        })
        .await;
        cluster.pods[partition as usize * 3].kill();
        cluster.new_master(partition).await;
    }
    let next = async |switches: &mut mpsc::UnboundedReceiver<Switch>| {
        let switch = tokio::time::timeout(LIMIT, switches.recv()).await;
        switch.expect("no switch").unwrap()
    };
    let switch = next(&mut switches).await;
    let store = Arc::clone(&cluster.store);
    let source = cluster.master(0).unwrap();
    let new = cluster.master(1).unwrap();
    let master = |partition: u32| if partition == 0 { source } else { new };
    let write = async |switch: &Switch| store.held.replace(switch.read, &switch.table).await;
    // Whether the split is still to be done by another try.
    let again = match failure {
        Failure::Copying(_) => {
            let written = write(&switch).await;
            let _ = switch.answer.send(written);
            false
        }
        Failure::BeforeTheTable(partition) => {
            cluster.pods[master(partition)].kill();
            if partition == 0 {
                true
            } else {
                let written = write(&switch).await;
                assert_eq!(written, Ok(Replaced::Written));
                let _ = switch.answer.send(written);
                false
            }
        }
        Failure::LateTable(partition) => {
            cluster.pods[master(partition)].kill();
            let next = cluster.new_master(partition).await;
            // It has made sure that the change cannot come any more.
            let version = switch.read.unwrap();
            wait_until("a newer table", || {
                cluster.pods[next].router.table().version() > version
            })
            .await;
            let late = write(&switch).await;
            assert!(matches!(late, Ok(Replaced::Lost(_))), "{late:?}");
            let _ = switch.answer.send(late);
            true
        }
        Failure::AfterTheTable(partition) => {
            assert_eq!(write(&switch).await, Ok(Replaced::Written));
            cluster.pods[master(partition)].kill();
            false
        }
        Failure::Cleaning(partition) => {
            cluster.pods[master(partition)].stop_renewing();
            let written = write(&switch).await;
            let _ = switch.answer.send(written);
            let node = Arc::clone(&cluster.pods[source].node);
            let (router, db) = (&cluster.pods[source].router, node.database());
            wait_until("the switch", || router.table().holders().len() == 2).await;
            assert!(db.leaving_key().is_some(), "deleted too soon for the test");
            cluster.pods[master(partition)].kill();
            false
        }
        Failure::NotWritten => {
            let lost = Err(SlotStoreError("the API failed".into()));
            let _ = switch.answer.send(lost);
            true
        }
        Failure::AnswerLost => {
            assert_eq!(write(&switch).await, Ok(Replaced::Written));
            let lost = Err(SlotStoreError("the connection broke".into()));
            let _ = switch.answer.send(lost);
            false
        }
        Failure::Away(written) => {
            store.away.store(true, Ordering::SeqCst);
            if written {
                assert_eq!(write(&switch).await, Ok(Replaced::Written));
            }
            drop(switch.answer);
            tokio::time::sleep(Duration::from_millis(2500)).await;
            calls_while_nobody_knows(cluster.client(source).await).await;
            store.away.store(false, Ordering::SeqCst);
            !written
        }
    };
    if again {
        let switch = next(&mut switches).await;
        let written = write(&switch).await;
        assert_eq!(written, Ok(Replaced::Written), "{failure:?}");
        let _ = switch.answer.send(written);
    }
    cluster.split_is_over().await;
    for partition in [0, 1] {
        cluster.new_master(partition).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    stop.store(true, Ordering::SeqCst);
    for writer in writers {
        writer.await.unwrap();
    }

    // Whoever is asked: every acknowledged write is there, once.
    let ledger = ledger.lock().clone();
    assert!(ledger.values().any(|&(acked, _)| acked > 0));
    let mut want: Vec<&String> = ledger.keys().collect();
    want.sort();
    for at in 0..cluster.pods.len() {
        if !cluster.pods[at].alive() {
            continue;
        }
        let name = &cluster.pods[at].name;
        let mut client = cluster.client(at).await;
        for (key, &(acked, tried)) in &ledger {
            let request = pb::HashGetRequest {
                key: key.clone(),
                field: "n".into(),
            };
            let read = client.hash_get(request).await.unwrap().into_inner();
            let value: u64 = match read.found {
                true => String::from_utf8(read.value).unwrap().parse().unwrap(),
                false => 0,
            };
            let ok = (acked..=tried).contains(&value);
            assert!(
                ok,
                "{failure:?}, {name}: {key} is {value}, not {acked} to {tried}"
            );
        }
        let pattern = "*".to_owned();
        let listed = client.list_keys(pb::ListKeysRequest { pattern }).await;
        let mut listed = listed.unwrap().into_inner().keys;
        listed.sort();
        let count = listed.len();
        listed.dedup();
        assert_eq!(listed.len(), count, "{failure:?}: a key twice");
        let fillers = listed.iter().filter(|k| k.starts_with('f')).count();
        assert_eq!(fillers, filler, "{failure:?}, {name}");
        let missing = want.iter().find(|&&key| {
            let acked = ledger[key].0 > 0;
            acked && listed.binary_search(key).is_err()
        });
        assert_eq!(missing, None, "{failure:?}, {name}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_survives_a_failure_at_every_step() {
    use Failure::*;
    let masters = [
        Copying(0),
        Copying(1),
        BeforeTheTable(0),
        BeforeTheTable(1),
        LateTable(0),
        LateTable(1),
        AfterTheTable(0),
        AfterTheTable(1),
        Cleaning(0),
        Cleaning(1),
    ];
    let api = [NotWritten, AnswerLost, Away(false), Away(true)];
    for failure in masters.into_iter().chain(api) {
        println!("{failure:?}");
        survives(failure).await;
    }
}

/// Pods of the source start while it still has records that it handed over: one empty, or with a
/// snapshot that has them all, and leads before any is deleted; the other while that one deletes.
async fn restarts(moving: Moving, snapshots: Option<PathBuf>) {
    let mut cluster = Cluster::start(Plan {
        moving,
        snapshots: snapshots.clone(),
        // So long the source waits for the answer of the store.
        pause: LIMIT,
        ..Plan::default()
    })
    .await;
    let mut switches = cluster.store.intercept();
    let mut client = cluster.client(0).await;
    let spec = IndexSpec {
        name: "ix",
        prefixes: &["a:"],
        fields: vec![tag("cat"), numeric_sortable("qty"), text("body")],
    };
    client.create_index(spec.request()).await.unwrap();
    let names = (0..2000).map(|i| format!("a:{i}"));
    let names: Vec<String> = names.chain((0..10_000).map(|i| format!("f{i}"))).collect();
    for names in names.chunks(1000) {
        let entries = names.iter().enumerate().map(|(i, key)| pb::HashEntry {
            key: key.clone(),
            fields: vec![
                field("cat", format!("c{}", i % 5)),
                field("qty", i % 100),
                field("body", ["red fox", "lazy fox fox", "a cat"][i % 3]),
            ],
        });
        let entries = entries.collect();
        let request = pb::HashSetManyRequest { entries };
        client.hash_set_many(request).await.unwrap();
    }
    let keys: Vec<String> = names.iter().step_by(97).cloned().collect();
    let want = answers(client, &keys).await;
    let exact = async |cluster: &Cluster, when: &str| {
        for (at, pod) in cluster.pods.iter().enumerate().filter(|(_, p)| p.alive()) {
            let got = answers(cluster.client(at).await, &keys).await;
            for (got, want) in got.iter().zip(&want) {
                assert_eq!(got, want, "{}, {when}", pod.name);
            }
        }
    };
    cluster.split();
    let switch = tokio::time::timeout(LIMIT, switches.recv()).await;
    let switch = switch.unwrap().unwrap();
    if snapshots.is_some() {
        cluster.pods[1].node.database().snapshot().unwrap();
    }
    cluster.pods[1].kill();
    let written = cluster.store.held.replace(switch.read, &switch.table).await;
    assert_eq!(written, Ok(Replaced::Written));
    // The master of the source has no answer yet, and so deletes nothing.
    cluster.restart(1, &switch.table).await;
    let left = names.iter().filter(|key| moving(slot_of(key))).count();
    if snapshots.is_some() {
        assert_eq!(foreign_records(&cluster.pods[1], moving), left);
    }
    cluster.in_sync().await;
    assert_eq!(foreign_records(&cluster.pods[1], moving), left);
    exact(&cluster, "before the promotion").await;
    assert_eq!(foreign_records(&cluster.pods[1], moving), left);

    cluster.pods[0].kill();
    drop(switch.answer);
    assert_eq!(cluster.new_master(0).await, 1);
    cluster.restart(0, &switch.table).await;
    cluster.in_sync().await;
    exact(&cluster, "after the promotion").await;
    cluster.split_is_over().await;
    exact(&cluster, "at the end").await;
    assert_eq!(cluster.master(0), Some(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pods_start_while_the_source_has_records_to_delete() {
    // The odd slots leave a table like the first one of two partitions, the others do not.
    let choices: [(&str, Moving); 2] = [("odd", odd), ("low", |slot| slot < SLOTS / 2)];
    for (name, moving) in choices {
        println!("{name} slots, a pod without data");
        restarts(moving, None).await;
        println!("{name} slots, a pod with a snapshot");
        let dir = format!("rations-split-{}-{name}", std::process::id());
        let dir = std::env::temp_dir().join(dir);
        let _ = std::fs::remove_dir_all(&dir);
        restarts(moving, Some(dir.clone())).await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

// ------------------------------------------------------------------ the pause

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_pause_is_bounded() {
    let pause = Duration::from_millis(600);
    // The second pod of the new partition is not there: what has to be on a replica never is.
    let mut cluster = Cluster::start(Plan {
        missing: 1,
        acks: AckLevel::Leader,
        pause,
        ..Plan::default()
    })
    .await;
    let table = cluster.store.table().await;
    let mut client = cluster.client(1).await;
    let keys: Vec<String> = (0..50).map(|i| format!("k{i}")).collect();
    cluster.split();
    let (mut longest, mut n) = (Duration::ZERO, 0u64);
    let mut held = 0;
    let deadline = Instant::now() + LIMIT;
    // Until it was tried more than once.
    while held < 2 {
        assert!(Instant::now() < deadline, "{held} writes were held");
        for key in &keys {
            n += 1;
            let request = pb::HashSetRequest {
                key: key.clone(),
                fields: vec![field("n", n)],
            };
            let start = Instant::now();
            client.hash_set(request).await.unwrap();
            let took = start.elapsed();
            longest = longest.max(took);
            held += u32::from(took > pause / 3);
        }
    }
    println!("the longest write took {longest:?}");
    assert!(longest < pause + Duration::from_millis(400), "{longest:?}");
    assert_eq!(cluster.store.table().await.slots(), table.slots());
    let step = cluster.status(0).await.map(|split| split.step());
    assert!(matches!(step, None | Some(Step::Copying | Step::Switching)));

    // The other pod starts, and the hand-over is tried again.
    let table = cluster.store.table().await;
    cluster.add_pod(&table);
    cluster.in_sync().await;
    cluster.split_is_over().await;
    let reply = client.list_keys(pb::ListKeysRequest {
        pattern: "*".into(),
    });
    assert_eq!(reply.await.unwrap().into_inner().keys.len(), keys.len());
}

/// The store of the table refuses the change again and again. The copy waits after each time, while the expiry
/// of records is extended or taken away just before it passes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hand_over_that_waits_keeps_what_was_to_expire() {
    let cluster = Cluster::start(Plan::default()).await;
    let mut switches = cluster.store.intercept();
    let mut client = cluster.client(0).await;
    let request = pb::HashSetRequest {
        key: "first".into(),
        fields: vec![field("n", 1)],
    };
    client.hash_set(request).await.unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let mut writers = tokio::task::JoinSet::new();
    for id in 0..16 {
        let (mut client, stop) = (client.clone(), Arc::clone(&stop));
        writers.spawn(async move {
            // Those whose change was acknowledged, so the old expiry had not passed.
            let mut kept = Vec::new();
            // Spread, so that some change is made at any moment.
            tokio::time::sleep(Duration::from_millis(53 * id)).await;
            for i in 0.. {
                if stop.load(Ordering::SeqCst) {
                    break;
                }
                let key = format!("w{id}:{i}");
                let request = pb::HashSetRequest {
                    key: key.clone(),
                    fields: vec![field("n", i)],
                };
                client.hash_set(request).await.unwrap();
                let request = pb::ExpireKeyRequest {
                    key: key.clone(),
                    seconds: 1,
                };
                client.expire_key(request.clone()).await.unwrap();
                tokio::time::sleep(Duration::from_millis(850)).await;
                let done = if i % 2 == 0 {
                    let request = pb::ExpireKeyRequest {
                        seconds: 5000,
                        ..request
                    };
                    client.expire_key(request).await.unwrap().into_inner()
                } else {
                    let request = pb::HashKeyRequest { key: key.clone() };
                    client.persist_key(request).await.unwrap().into_inner()
                };
                if done.applied {
                    kept.push(key);
                }
            }
            kept
        });
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    cluster.split();
    let mut refused = Instant::now();
    for _ in 0..5 {
        let switch = next_switch(&mut switches).await;
        refused = Instant::now();
        let answer = Err(SlotStoreError("refused".into()));
        switch.answer.send(answer).ok().unwrap();
    }
    // After 0.2, 0.4, 0.8 and 1.6 s the next try is after 3.2 s, but the copy goes on once the source knows
    // that the table is as it was.
    let next_try = Duration::from_millis(3200);
    let request = pb::HashSetRequest {
        key: "copied at once".into(),
        fields: vec![field("n", 1)],
    };
    assert!(moves(&request.key));
    client.hash_set(request.clone()).await.unwrap();
    let new = cluster.pods[2].node.database();
    let hashes = new.collection(rations_server::reserved::HASHES).unwrap();
    wait_until("the copy", || hashes.exists(&request.key)).await;
    let took = refused.elapsed();
    assert!(took < next_try, "{took:?}");
    let switch = next_switch(&mut switches).await;
    let written = cluster.store.held.replace(switch.read, &switch.table).await;
    assert_eq!(written, Ok(Replaced::Written));
    switch.answer.send(written).ok().unwrap();
    stop.store(true, Ordering::SeqCst);
    let kept = writers.join_all().await.concat();
    assert!(kept.iter().filter(|key| moves(key)).count() > 5);
    cluster.split_is_over().await;
    // By now every old expiry has passed.
    tokio::time::sleep(Duration::from_secs(1)).await;
    cluster.in_sync().await;
    for pod in &cluster.pods {
        let db = pod.node.database();
        let hashes = db.collection(rations_server::reserved::HASHES).unwrap();
        let here = |key: &&String| u32::from(moves(key)) == pod.partition;
        let lost = |key: &&String| !hashes.exists(key);
        let lost: Vec<_> = kept.iter().filter(here).filter(lost).collect();
        assert!(lost.is_empty(), "{} lost {lost:?}", pod.name);
    }
}

/// A try fails and nobody can read the table, so the copy stays ended while expiries run. Then the
/// source loses its lease, or it turns out that the table did change. Whoever has the slots extends the
/// expiries, and no pod that holds them loses a record.
async fn an_ended_copy_keeps_what_was_to_expire(changed: bool) {
    let cluster = Cluster::start(Plan::default()).await;
    let mut switches = cluster.store.intercept();
    let mut client = cluster.client(1).await;
    let names = (0..).map(|i| format!("k{i}")).filter(|key| moves(key));
    let keys: Vec<String> = names.take(40).collect();
    let ttl = 8;
    for key in &keys {
        let request = pb::HashSetRequest {
            key: key.clone(),
            fields: vec![field("n", 1)],
        };
        client.hash_set(request).await.unwrap();
        let request = pb::ExpireKeyRequest {
            key: key.clone(),
            seconds: ttl,
        };
        client.expire_key(request).await.unwrap();
    }
    let expired = Instant::now() + Duration::from_secs(ttl as u64);
    cluster.split();
    let switch = next_switch(&mut switches).await;
    cluster.store.away.store(true, Ordering::SeqCst);
    if changed {
        let written = cluster.store.held.replace(switch.read, &switch.table).await;
        assert_eq!(written, Ok(Replaced::Written));
    }
    let lost = Err(SlotStoreError("the connection broke".into()));
    switch.answer.send(lost).ok().unwrap();
    let source = cluster.master(0).unwrap();
    let name = &cluster.pods[source].name;
    if !changed {
        cluster.leases[0].cut_off(name);
        // The one that is cut off takes itself for the master, but does nothing as one.
        let other = &cluster.pods[1 - source].node;
        wait_until("another master", || other.is_leading_now()).await;
        // It follows now; a write to all needs it.
        cluster.leases[0].restore(name);
    } else {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    cluster.store.away.store(false, Ordering::SeqCst);

    let extend = async {
        for (i, key) in keys.iter().enumerate() {
            loop {
                assert!(Instant::now() < expired, "too slow for the test");
                let done = if i % 2 == 0 {
                    let request = pb::ExpireKeyRequest {
                        key: key.clone(),
                        seconds: 5000,
                    };
                    client.expire_key(request).await
                } else {
                    let request = pb::HashKeyRequest { key: key.clone() };
                    client.persist_key(request).await
                };
                match done {
                    // One that failed may have been applied: then there is nothing left to take away.
                    Ok(done) => {
                        assert!(done.into_inner().applied || i % 2 == 1, "{key}");
                        break;
                    }
                    Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        }
    };
    // The new master of the source tries again meanwhile, and writes wait while it does.
    let refuse = async {
        loop {
            let switch = next_switch(&mut switches).await;
            let _ = switch.answer.send(Err(SlotStoreError("refused".into())));
        }
    };
    tokio::select! {
        () = extend => {}
        () = refuse => {}
    }
    tokio::time::sleep_until((expired + Duration::from_millis(500)).into()).await;
    if !changed {
        // A try before this one may have ended without an answer.
        let switch = loop {
            let switch = next_switch(&mut switches).await;
            if !switch.answer.is_closed() {
                break switch;
            }
        };
        let written = cluster.store.held.replace(switch.read, &switch.table).await;
        assert_eq!(written, Ok(Replaced::Written));
        switch.answer.send(written).ok().unwrap();
    }
    cluster.split_is_over().await;
    cluster.in_sync().await;
    for pod in cluster.pods.iter().filter(|pod| pod.partition == 1) {
        let hashes = pod.node.database();
        let hashes = hashes.collection(rations_server::reserved::HASHES).unwrap();
        let lost: Vec<_> = keys.iter().filter(|key| !hashes.exists(key)).collect();
        assert!(lost.is_empty(), "{} lost {lost:?}", pod.name);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ended_copy_keeps_records_when_the_source_loses_its_lease() {
    an_ended_copy_keeps_what_was_to_expire(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ended_copy_keeps_records_when_the_table_did_change() {
    an_ended_copy_keeps_what_was_to_expire(true).await;
}

/// What `ClusterStatus` says of a split, step by step.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_status_shows_the_split() {
    let cluster = Cluster::start(Plan::default()).await;
    let mut switches = cluster.store.intercept();
    let mut client = cluster.client(0).await;
    let entries = (0..5000).map(|i| pb::HashEntry {
        key: format!("k{i}"),
        fields: vec![field("n", 1)],
    });
    let entries = entries.collect();
    let request = pb::HashSetManyRequest { entries };
    client.hash_set_many(request).await.unwrap();
    assert_eq!(cluster.status(0).await, None);
    cluster.split();
    let switch = tokio::time::timeout(LIMIT, switches.recv()).await;
    let switch = switch.unwrap().unwrap();
    // The new partition's pod is asked.
    let split = cluster.status(2).await.unwrap();
    assert_eq!((split.step(), split.to), (Step::Switching, 1));
    let latest = cluster.pods[0].node.database().latest_lsn();
    assert_eq!(split.copied_lsn, latest);
    let written = cluster.store.held.replace(switch.read, &switch.table).await;
    switch.answer.send(written).ok().unwrap();
    let mut steps = Vec::new();
    let deadline = Instant::now() + LIMIT;
    while let Some(split) = cluster.status(2).await {
        assert!(Instant::now() < deadline, "{split:?}");
        assert_eq!(split.to, 1);
        steps.push(split.step());
    }
    assert!(steps
        .iter()
        .all(|s| [Step::Switching, Step::Cleaning].contains(s)));
    cluster.split_is_over().await;
}

/// Whoever adds a partition before the first write: the source has nothing in its log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_without_a_write_is_split() {
    let cluster = Cluster::start(Plan::default()).await;
    cluster.split();
    cluster.split_is_over().await;
    assert_eq!(cluster.pods[0].node.database().latest_lsn(), 0);
    // Both partitions take their keys.
    let mut client = cluster.client(0).await;
    let entries = (0..100).map(|i| pb::HashEntry {
        key: format!("k{i}"),
        fields: vec![field("n", 1)],
    });
    let entries = entries.collect();
    let request = pb::HashSetManyRequest { entries };
    client.hash_set_many(request).await.unwrap();
    for pod in [&cluster.pods[0], &cluster.pods[2]] {
        assert!(pod.node.database().latest_lsn() > 0);
    }
}

/// The master of the source tells of the split as soon as its table has it: before it hands anything
/// over, and after a failover that leaves it in doubt because the store is away.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_status_shows_a_split_that_only_the_table_has() {
    let mut cluster = Cluster::start(Plan::default()).await;
    let mut client = cluster.client(0).await;
    let request = pb::HashSetRequest {
        key: "k".into(),
        fields: vec![field("n", 1)],
    };
    client.hash_set(request).await.unwrap();
    let table = cluster.store.table().await;
    let split = Split {
        from: 0,
        to: 1,
        slots: (0..SLOTS).filter(|&slot| odd(slot)).collect(),
    };
    let next = table.with_split(split).unwrap();
    let written = cluster.store.held.replace(Some(table.version()), &next);
    assert_eq!(written.await, Ok(Replaced::Written));
    for at in [1, 3] {
        let router = Arc::clone(&cluster.pods[at].router);
        wait_until("the split", || router.table().split().is_some()).await;
    }
    // Nobody hands over or copies yet.
    let given = Some(pb::SplitStatus {
        step: Step::Copying.into(),
        to: 1,
        copied_lsn: 0,
    });
    for at in [1, 3] {
        let partitions = cluster.partitions(at).await;
        assert_eq!((partitions[0].split, partitions[1].split), (given, None));
        assert_eq!((partitions[0].slots, partitions[1].slots), (SLOTS, 0));
    }

    cluster.store.away.store(true, Ordering::SeqCst);
    cluster.pods[0].kill();
    assert_eq!(cluster.new_master(0).await, 1);
    // Only the hand-over runs, and it cannot begin.
    let (node, runtime) = (&cluster.pods[1].node, cluster.pods[1].runtime.as_ref());
    let slots = (0..SLOTS).filter(|&slot| odd(slot)).collect();
    let giving = runtime
        .unwrap()
        .spawn(hand_over(Arc::clone(node), 1, slots));
    let until = Instant::now() + Duration::from_millis(500);
    while Instant::now() < until {
        assert_eq!(cluster.status(1).await, given);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    giving.abort();

    cluster.store.away.store(false, Ordering::SeqCst);
    cluster.split();
    cluster.split_is_over().await;
    let deadline = Instant::now() + LIMIT;
    while let Some(split) = cluster.status(1).await {
        assert!(Instant::now() < deadline, "{split:?}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Whichever pod is asked: the slots add up at any moment, and nobody can take the old owner for a
/// partition at rest while it has more in memory than it holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_status_tells_who_holds_slots_and_who_still_cleans() {
    const RECORDS: u64 = 8000;
    let slots = |p: &[pb::PartitionStatus]| p.iter().map(|p| p.slots).collect::<Vec<_>>();
    let cleaning = |p: &[pb::PartitionStatus]| p.iter().map(|p| p.cleaning).collect::<Vec<_>>();
    let cluster = Cluster::start(Plan {
        // The old owner waits for the store's answer as long as the test looks at it.
        pause: LIMIT,
        memory: Some(MemoryUsage {
            live_bytes: 1 << 20,
            process_bytes: 1 << 20,
            limit_bytes: 1 << 40,
        }),
        ..Plan::default()
    })
    .await;
    let mut switches = cluster.store.intercept();
    let mut client = cluster.client(0).await;
    let entries = (0..RECORDS).map(|i| pb::HashEntry {
        key: format!("k{i}"),
        fields: vec![field("n", 1)],
    });
    let entries = entries.collect();
    let request = pb::HashSetManyRequest { entries };
    client.hash_set_many(request).await.unwrap();
    for at in 0..4 {
        let before = cluster.partitions(at).await;
        assert_eq!(slots(&before), [SLOTS, 0]);
        assert_eq!(cleaning(&before), [false, false]);
    }

    cluster.split();
    let switch = tokio::time::timeout(LIMIT, switches.recv()).await;
    let switch = switch.unwrap().unwrap();
    for at in 0..4 {
        let during = cluster.partitions(at).await;
        assert_eq!(slots(&during), [SLOTS, 0]);
        assert_eq!(cleaning(&during), [false, false]);
    }
    let written = cluster.store.held.replace(switch.read, &switch.table).await;

    // The old owner's master does not know yet that its slots have gone; its replica does.
    assert_eq!(cluster.master(0), Some(0));
    let version = switch.table.version();
    let knows = |at: usize| cluster.pods[at].router.table().version() >= version;
    wait_until("the replica to have the table", || knows(1)).await;
    cluster.store.away.store(true, Ordering::SeqCst);
    let halves = [SLOTS / 2, SLOTS / 2];
    let unread = cluster.partitions(1).await;
    assert_eq!(slots(&unread), halves);
    assert!(unread[0].cleaning, "it cannot know that it is at rest");
    assert!(!knows(0), "the master read a store that is away");
    cluster.store.away.store(false, Ordering::SeqCst);
    let read = cluster.partitions(1).await;
    assert_eq!(slots(&read), halves);
    assert_eq!(cleaning(&read), [true, false]);
    assert!(knows(0), "the master did not read the store");
    assert!(read[0].memory_guard_bytes > 0);
    // The replica has the same records to lose, but its own view does not speak for the master.
    let uri = format!("http://{}", cluster.pods[1].addr);
    let mut replica = AdminClient::connect(uri).await.unwrap();
    let mut request = tonic::Request::new(pb::ClusterStatusRequest { master_only: false });
    let forwarded = "1".parse().unwrap();
    request
        .metadata_mut()
        .insert("x-rations-forwarded", forwarded);
    let own = replica.cluster_status(request).await.unwrap().into_inner();
    let own = &own.partitions[0];
    assert_eq!((own.partition, own.slots), (0, SLOTS / 2));
    assert_eq!((own.cleaning, own.memory_guard_bytes), (false, 0));
    assert!(cluster.partitions(1).await[0].cleaning);

    switch.answer.send(written).ok().unwrap();

    let hashes = cluster.pods[0].node.database().collection(HASHES).unwrap();
    let deadline = Instant::now() + LIMIT;
    let mut cleaned = false;
    let mut done = [false; 4];
    while done != [true; 4] {
        assert!(Instant::now() < deadline, "not over for all: {done:?}");
        for (at, done) in done.iter_mut().enumerate() {
            let now = cluster.partitions(at).await;
            assert_eq!(slots(&now).iter().sum::<u32>(), SLOTS, "{now:?}");
            if now[0].slots == SLOTS {
                continue;
            }
            assert_eq!(slots(&now), [SLOTS / 2, SLOTS / 2]);
            cleaned |= now[0].cleaning;
            *done = !now[0].cleaning;
            // Half of the records are left; up to a fifth of the room may stay unused.
            let places = support::places(&hashes.with_leaving());
            assert!(now[0].cleaning || places < RECORDS * 7 / 10, "{places}");
        }
    }
    assert!(cleaned, "the old owner never said that it cleans");
    cluster.split_is_over().await;
}

// ------------------------------------------------------------------ partitions that are added

/// Counts the hashes of its node as [`Records`] does, but one that is gone still takes three
/// quarters until its place in the tables is freed, as real ones do.
#[derive(Clone, Debug, Default)]
struct Tables(Arc<OnceLock<Weak<Node>>>);

impl Tables {
    /// The bytes per hash.
    const BYTES: u64 = RECORD / 10;
}

impl MemoryProbe for Tables {
    fn usage(&self) -> MemoryUsage {
        let Some(node) = self.0.get().and_then(Weak::upgrade) else {
            return MemoryUsage::default();
        };
        let db = node.database();
        let hashes = db.collection(HASHES).map(|c| c.with_leaving());
        let quarters = hashes.map_or(0, |c| 3 * support::places(&c) + c.len() as u64);
        MemoryUsage {
            live_bytes: 1 + quarters * Self::BYTES / 4 + db.log_memory_bytes() as u64,
            process_bytes: 0,
            limit_bytes: db.log_buffer_bytes() as u64 + ROOM,
        }
    }
}

impl OfNode for Tables {
    fn watch(&self, node: Weak<Node>) {
        self.0.set(node).unwrap();
    }
}

/// Waits until `written` has the table that gives slots to all 4 partitions: the store notes a table
/// only after the pods can read it.
async fn last_table_is_noted(store: &Store) {
    wait_until("the last table to be noted", || {
        let written = store.written.lock();
        written
            .last()
            .is_some_and(|table| table.holders().len() == 4)
    })
    .await;
}

/// The guard stays on meanwhile, and the split is what opens it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_waiting_partitions_are_filled_one_after_the_other() {
    let cluster = <Growing>::start(4, 2).await;
    let first = cluster.fill(0, 600).await;
    let second = cluster.fill(1, 900).await;
    let mut client = support::typed(&cluster.pods[0]).await;
    let set = pb::HashSetRequest {
        key: second[0].clone(),
        fields: vec![field("n", 2)],
    };
    let full = client.hash_set(set.clone()).await.unwrap_err();
    assert_eq!(full.code(), tonic::Code::ResourceExhausted);

    cluster.list(cluster.addrs.clone()).await;
    // It takes no new data, but all else.
    let get = |key: &String| pb::HashGetRequest {
        key: key.clone(),
        field: "n".into(),
    };
    let read = client.hash_get(get(&second[1])).await.unwrap();
    assert_eq!(read.into_inner().value, b"1");
    let request = pb::KeysRequest {
        keys: vec![second[2].clone()],
    };
    let deleted = client.delete_keys(request).await.unwrap().into_inner();
    assert_eq!(deleted.count, 1);
    let deadline = Instant::now() + LIMIT;
    while let Err(full) = client.hash_set(set.clone()).await {
        assert_eq!(full.code(), tonic::Code::ResourceExhausted, "{full}");
        assert!(Instant::now() < deadline, "the guard does not open");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // `written` gets a table just after the store does, so the wait is for `written`.
    let last = || {
        cluster
            .store
            .written
            .lock()
            .last()
            .map(|t| t.holders().len())
    };
    while last() != Some(4) {
        assert!(Instant::now() < deadline, "the slots do not move");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    last_table_is_noted(&cluster.store).await;
    let steps: Vec<_> = cluster
        .store
        .written
        .lock()
        .iter()
        .map(|t| {
            let split = t.split().map(|s| (s.from, s.to, s.slots.len()));
            (split, t.holders().to_vec())
        })
        .collect();
    // The fullest one first; what it gave away leaves the other one as the fullest.
    let want = [
        (Some((1, 2, 1260)), vec![0, 1]),
        (None, vec![0, 1, 2]),
        (Some((0, 3, 1260)), vec![0, 1, 2]),
        (None, vec![0, 1, 2, 3]),
    ];
    assert_eq!(steps, want);
    wait_until("the records to go", || {
        cluster.stored().iter().sum::<u64>() == 1499
    })
    .await;
    for (stored, want) in cluster.stored().into_iter().zip([300, 450, 450, 300_u64]) {
        assert!(stored.abs_diff(want) <= want / 20, "{stored} of {want}");
    }
    for key in first.iter().chain(&second) {
        let read = client.hash_get(get(key)).await.unwrap().into_inner();
        assert_eq!(read.found, key != &second[2], "{key}");
    }
}

/// Half of the records go, but the partition would stay closed if their room were kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_partition_opens_after_a_split() {
    // It closes above 7500 hashes and opens below 6000.
    const HASHES: u64 = 8000;
    let cluster = Growing::<Tables>::start(2, 1).await;
    let keys = cluster.fill(0, HASHES as usize).await;
    let mut client = support::typed(&cluster.pods[0]).await;
    let table = cluster.store.table().await;
    let kept = |table: &SlotTable| {
        let stays = |key: &&String| table.partition_of(key) == 0;
        keys.iter().find(stays).unwrap().clone()
    };
    let set = |key: String| pb::HashSetRequest {
        key,
        fields: vec![field("n", 2)],
    };
    let full = client.hash_set(set(kept(&table))).await.unwrap_err();
    assert_eq!(full.code(), tonic::Code::ResourceExhausted, "{full}");

    cluster.list(cluster.addrs.clone()).await;
    let deadline = Instant::now() + LIMIT;
    let table = loop {
        let table = cluster.store.table().await;
        if table.holders() == [0, 1] {
            break table;
        }
        assert!(Instant::now() < deadline, "the slots do not move");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    while let Err(full) = client.hash_set(set(kept(&table))).await {
        assert_eq!(full.code(), tonic::Code::ResourceExhausted, "{full}");
        assert!(Instant::now() < deadline, "the guard does not open");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let left = records(cluster.pods[0].node.database());
    assert!(left.abs_diff(HASHES / 2) < HASHES / 20, "{left}");
    // With the places of all: more than 6000.
    assert!((3 * HASHES + left) / 4 > 6000);
}

async fn replication(pod: &support::Pod, window: u32) -> ReplicationClient<Channel> {
    let channel = Channel::from_shared(format!("http://{}", pod.grpc)).unwrap();
    let channel = channel
        .initial_stream_window_size(window)
        .initial_connection_window_size(window);
    ReplicationClient::new(channel.connect().await.unwrap())
}

/// Stores 4000 records on `pod`, begins a full sync that nobody reads on, and deletes half of them.
async fn unread_sync(pod: &support::Pod) -> (Collection, Streaming<pb::ReplicationMessage>) {
    let db = pod.node.database();
    let items = db.create_collection("c", rations::schema::Schema::new());
    let items = items.unwrap();
    // More than what waits on the way to the replica.
    for i in 0..4000 {
        let text = i.to_string().repeat(400);
        items
            .insert(&format!("k{i}"), &[("text", text.as_bytes())])
            .unwrap();
    }
    let mut replica = replication(pod, 65_535).await;
    let request = pb::ReplicationRequest::default();
    let mut sync = replica.stream(request).await.unwrap().into_inner();
    sync.message().await.unwrap().expect("a first piece");
    for i in (0..4000).filter(|i| i % 2 == 0) {
        items.delete(&format!("k{i}"));
    }
    (items, sync)
}

/// Reads a full sync to its end; its stream goes on with the log.
async fn read_sync(sync: &mut Streaming<pb::ReplicationMessage>) {
    loop {
        let message = sync.message().await.unwrap().expect("no end").message;
        if let Some(pb::replication_message::Message::SnapshotEnd(_)) = message {
            return;
        }
    }
}

/// A full sync that its replica does not read holds a rebuild up, because both take memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_is_freed_after_a_full_sync() {
    let cluster = <Growing>::start(1, 1).await;
    let db = cluster.pods[0].node.database();
    let (items, mut sync) = unread_sync(&cluster.pods[0]).await;
    let places = support::places(&items);
    // Longer than it takes until a pod looks again.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(db.has_unused_memory());
    assert_eq!(support::places(&items), places);

    read_sync(&mut sync).await;
    wait_until("the memory to be freed", || !db.has_unused_memory()).await;
    assert_eq!(support::places(&items), 2000);
}

/// Until then nobody knows how much data the partition has, by which the one to split is picked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_waits_until_unused_memory_is_freed() {
    let cluster = <Growing>::start(2, 1).await;
    let db = cluster.pods[0].node.database();
    let (_items, mut sync) = unread_sync(&cluster.pods[0]).await;
    cluster.list(cluster.addrs.clone()).await;
    let check = async |partition: usize| {
        let request = pb::SplitCheckRequest {
            table_version: cluster.store.table().await.version(),
        };
        let mut pod = replication(&cluster.pods[partition], 1 << 20).await;
        pod.split_check(request).await.unwrap().into_inner()
    };
    let deadline = Instant::now() + LIMIT;
    loop {
        let new = check(1).await;
        if new.ready && new.leads {
            break;
        }
        assert!(Instant::now() < deadline, "the new partition is not ready");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The master asks the pods three times or more meanwhile.
    let ready = Instant::now();
    while ready.elapsed() < Duration::from_secs(4) {
        let master = check(0).await;
        assert!(master.leads && master.cleaning);
        assert_eq!(cluster.store.table().await.split(), None);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(db.has_unused_memory());
    assert!(cluster.store.written.lock().is_empty());

    read_sync(&mut sync).await;
    wait_until("the memory to be freed", || !db.has_unused_memory()).await;
    // The old tables go a moment after the new ones are in place.
    while check(0).await.cleaning {
        assert!(Instant::now() < deadline, "the master still cleans");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    wait_until("the split to begin", || {
        let written = cluster.store.written.lock();
        let split = written.first().and_then(SlotTable::split);
        split.is_some_and(|split| (split.from, split.to) == (0, 1))
    })
    .await;
}

/// An older pod drops from the table that slots have moved, and shows records that moved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_split_begins_before_every_pod_knows_splits() {
    let cluster = <Growing>::start(2, 1).await;
    cluster.fill(0, 50).await;
    // Serves, but not the call that asks.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let old = listener.local_addr().unwrap().to_string();
    let (_, health) = tonic_health::server::health_reporter();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(health)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    // Not up yet: nobody can tell its version.
    // Bound and not listening: it refuses, and no other test gets the port meanwhile.
    let down = tokio::net::TcpSocket::new_v4().unwrap();
    down.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let absent = down.local_addr().unwrap().to_string();
    for other in [old, absent] {
        for partition in 0..2 {
            let mut pods = cluster.addrs.clone();
            pods[partition].push(other.clone());
            cluster.list(pods).await;
            tokio::time::sleep(Duration::from_millis(1200)).await;
            let table = cluster.store.table().await;
            assert!(table.split().is_none() && table.holders() == [0]);
        }
    }
    cluster.list(cluster.addrs.clone()).await;
    let deadline = Instant::now() + LIMIT;
    while cluster.store.table().await.holders() != [0, 1] {
        assert!(Instant::now() < deadline, "the slots do not move");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The next change of the table that moves slots.
async fn next_switch(switches: &mut mpsc::UnboundedReceiver<Switch>) -> Switch {
    let switch = tokio::time::timeout(LIMIT, switches.recv()).await;
    switch.expect("no switch").unwrap()
}

/// The source's master dies when the copy is complete and the slots are about to move. The next one
/// knows of the split only from the table, which it replaces before it leads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_master_finishes_the_split_in_the_table() {
    let mut cluster = Cluster::start(Plan::default()).await;
    let mut switches = cluster.store.intercept();
    let mut keys: Vec<String> = (0..2000).map(|i| format!("k{i}")).collect();
    let entries = keys.iter().map(|key| pb::HashEntry {
        key: key.clone(),
        fields: vec![field("n", 1)],
    });
    let request = pb::HashSetManyRequest {
        entries: entries.collect(),
    };
    let mut client = cluster.client(0).await;
    client.hash_set_many(request).await.unwrap();
    for (at, pod) in cluster.pods.iter().enumerate() {
        let runtime = pod.runtime.as_ref().unwrap();
        // The cluster runs it only on every other pod; in Kubernetes every pod follows the table.
        if at % 2 == 0 {
            runtime.spawn(follow_table(Arc::clone(&pod.router), cluster.store.clone()));
        }
        runtime.spawn(run_splits(Arc::clone(&pod.node)));
    }

    let switch = next_switch(&mut switches).await;
    let before = cluster.store.table().await;
    let split = before.split().expect("a split in the table").clone();
    assert_eq!((split.from, split.to, split.slots.len()), (0, 1, 2520));
    assert_eq!(before.holders(), [0]);
    let master = cluster.master(0).unwrap();
    cluster.pods[master].kill();
    drop(switch);
    assert_ne!(cluster.new_master(0).await, master);

    let switch = next_switch(&mut switches).await;
    let table = cluster.store.table().await;
    assert!(table.version() > before.version());
    assert_eq!(table.split(), Some(&split));
    let written = cluster.store.held.replace(switch.read, &switch.table).await;
    assert_eq!(written, Ok(Replaced::Written));
    let _ = switch.answer.send(written);

    let moving = |slot: u32| split.slots.contains(&slot);
    cluster.moved(moving).await;
    let table = cluster.store.table().await;
    assert_eq!(table.split(), None);
    for (slot, &partition) in (0..).zip(table.slots()) {
        assert_eq!(partition, u32::from(moving(slot)), "slot {slot}");
    }
    keys.sort();
    let alive = (0..cluster.pods.len()).filter(|&at| cluster.pods[at].alive());
    for at in alive {
        let mut client = cluster.client(at).await;
        let pattern = "*".to_owned();
        let listed = client.list_keys(pb::ListKeysRequest { pattern }).await;
        let mut listed = listed.unwrap().into_inner().keys;
        listed.sort();
        assert_eq!(listed, keys, "asked {}", cluster.pods[at].name);
    }
}

/// The new partition's only pod dies when it has the whole copy and the slots are about to move.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_waits_for_a_new_partition_that_is_gone() {
    let mut cluster = <Growing>::start(4, 2).await;
    let mut switches = cluster.store.intercept();
    let mut keys = cluster.fill(0, 300).await;
    let source = cluster.fill(1, 500).await;
    keys.extend(source.iter().cloned());
    cluster.list(cluster.addrs.clone()).await;

    let switch = next_switch(&mut switches).await;
    let before = cluster.store.table().await;
    let split = before.split().expect("a split in the table").clone();
    assert_eq!((split.from, split.to), (1, 2));
    cluster.kill(2);
    let lost = Err(SlotStoreError("the API failed".into()));
    let _ = switch.answer.send(lost);

    // One key that is to move and one that stays.
    let moves = |key: &&String| split.slots.contains(&slot_of(key));
    let (going, staying): (Vec<_>, Vec<_>) = source.iter().partition(moves);
    let mut client = support::typed(&cluster.pods[0]).await;
    let set = |key: &String, n: u64| pb::HashSetRequest {
        key: key.clone(),
        fields: vec![field("n", n)],
    };
    // The source first finds out that the change was not written.
    let deadline = Instant::now() + LIMIT;
    while let Err(why) = client.hash_set(set(going[0], 1)).await {
        assert_eq!(why.code(), tonic::Code::Unavailable, "{why}");
        assert!(Instant::now() < deadline, "{why}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut value = 1;
    let gone = Instant::now();
    while gone.elapsed() < Duration::from_secs(4) {
        value += 1;
        for key in [going[0], staying[0]] {
            client.hash_set(set(key, value)).await.unwrap();
            let get = pb::HashGetRequest {
                key: key.clone(),
                field: "n".into(),
            };
            let read = client.hash_get(get).await.unwrap().into_inner();
            assert_eq!(read.value, value.to_string().as_bytes(), "{key}");
        }
        let pattern = "*".to_owned();
        let listed = client.list_keys(pb::ListKeysRequest { pattern }).await;
        assert_eq!(listed.unwrap().into_inner().keys.len(), keys.len());
        // Partition 3 waits all the time.
        let table = cluster.store.table().await;
        assert_eq!(table.split(), Some(&split));
        assert_eq!(table.slots(), before.slots());
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(switches.try_recv().is_err(), "the slots would have moved");

    *cluster.store.switches.lock() = None;
    cluster.restart(2).await;
    let deadline = Instant::now() + LIMIT;
    while cluster.store.table().await.holders().len() < 4 {
        assert!(Instant::now() < deadline, "the slots do not move");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    wait_until("the records to go", || {
        cluster.stored().iter().sum::<u64>() == keys.len() as u64
    })
    .await;
    last_table_is_noted(&cluster.store).await;
    let written = cluster.store.written.lock().clone();
    let mut splits: Vec<&Split> = written.iter().filter_map(SlotTable::split).collect();
    splits.dedup();
    assert_eq!((splits.len(), splits[0], splits[1].to), (2, &split, 3));
    let moved = written
        .iter()
        .find(|table| table.holders().contains(&2))
        .unwrap();
    for &slot in &split.slots {
        assert_eq!(moved.slots()[slot as usize], 2, "slot {slot}");
    }
    let pattern = "*".to_owned();
    let listed = client.list_keys(pb::ListKeysRequest { pattern }).await;
    let mut listed = listed.unwrap().into_inner().keys;
    listed.sort();
    keys.sort();
    assert_eq!(listed, keys);
    for key in [going[0], staying[0]] {
        let get = pb::HashGetRequest {
            key: key.clone(),
            field: "n".into(),
        };
        let read = client.hash_get(get).await.unwrap().into_inner();
        assert_eq!(read.value, value.to_string().as_bytes(), "{key}");
    }
}

// ------------------------------------------------------------------ the memory

#[cfg(not(target_env = "msvc"))]
const MEMORY_PART: &str = "RATIONS_SPLIT_MEMORY_PART";

/// Bytes this process has allocated and not freed.
#[cfg(not(target_env = "msvc"))]
fn live_bytes() -> u64 {
    tikv_jemalloc_ctl::epoch::advance().unwrap();
    tikv_jemalloc_ctl::stats::allocated::read().unwrap() as u64
}

/// Ends the last pod of `cluster` and frees all it had.
#[cfg(not(target_env = "msvc"))]
async fn end_last_pod(cluster: &mut Cluster) {
    let mut pod = cluster.pods.pop().unwrap();
    let runtime = pod.runtime.take().unwrap();
    tokio::task::spawn_blocking(move || runtime.shutdown_timeout(Duration::from_secs(10)))
        .await
        .unwrap();
    assert_eq!(Arc::strong_count(&pod.node), 1);
}

/// The master and the replica of the source each keep about what their share of the data takes.
///
/// All pods share a process here, so what the source holds is measured before there is a copy, and
/// after the split when the pod of the new partition is gone: once with both of its pods and once
/// with the master alone. The test starts itself again, so that no other test allocates meanwhile.
#[cfg(not(target_env = "msvc"))]
#[test]
fn the_source_gets_smaller() {
    if std::env::var_os(MEMORY_PART).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "the_source_gets_smaller", "--nocapture"])
            .env(MEMORY_PART, "1")
            // Threads keep no freed memory for their next allocations: it counts as allocated, and
            // there is more of it on a machine with more CPUs.
            .env("_RJEM_MALLOC_CONF", "tcache:false")
            .status();
        assert!(status.unwrap().success());
        return;
    }
    let runtime = Runtime::new().unwrap();
    runtime.block_on(async {
        let plan = Plan {
            pods: [2, 1],
            acks: AckLevel::Leader,
            ..Plan::default()
        };
        let mut cluster = Cluster::start(plan).await;
        let empty = live_bytes();
        let mut client = cluster.client(0).await;
        for from in (0..100_000).step_by(1000) {
            let entries = (from..from + 1000).map(|i| pb::HashEntry {
                key: format!("k{i}"),
                fields: vec![field("n", i), field("text", format!("{i:0300}"))],
            });
            let entries = entries.collect();
            let request = pb::HashSetManyRequest { entries };
            client.hash_set_many(request).await.unwrap();
        }
        cluster.in_sync().await;
        let target = cluster.pods[0].node.database().latest_lsn();
        let replica = Arc::clone(&cluster.pods[1].node);
        wait_until("the replica to follow", || replica.applied_lsn() == target).await;
        drop(replica);
        // What the pods of the source hold, without their logs, once nothing is left to free.
        let held = async |cluster: &Cluster| {
            wait_until("the memory to be freed", || {
                let mut pods = cluster.pods.iter();
                pods.all(|p| !p.node.database().has_unused_memory())
            })
            .await;
            // The old tables go right after.
            tokio::time::sleep(Duration::from_millis(500)).await;
            let pods = cluster.pods.iter();
            let logs = pods.map(|p| p.node.database().log_memory_bytes() as u64);
            live_bytes() - empty - logs.sum::<u64>()
        };
        // Both pods have the same data.
        let before = held(&cluster).await / 2;
        cluster.split();
        cluster.split_is_over().await;
        end_last_pod(&mut cluster).await;
        assert!(cluster.pods[0].node.is_master());
        let both = held(&cluster).await;
        end_last_pod(&mut cluster).await;
        let master = held(&cluster).await;
        let replica = both - master;
        let keys = (0..100_000).filter(|i| !moves(&format!("k{i}"))).count() as u64;
        let share = before * keys / 100_000;
        println!("{before} bytes before, {share} is the share it keeps: {master} and {replica}");
        for after in [master, replica] {
            assert!(after < share * 11 / 10, "{after} of {before}");
            assert!(after > share / 2, "{after} of {before}");
        }
    });
}

// ------------------------------------------------------------------ synonym groups

/// The synonym groups that the pod `at` itself holds for the index `ix`.
fn synonyms_held(cluster: &Cluster, at: usize) -> Vec<(String, Vec<String>)> {
    let defs = rations::registry::definitions(cluster.pods[at].node.database()).unwrap();
    let def = defs.iter().find(|d| d.name == "ix");
    def.map_or_else(Vec::new, |d| d.synonyms.groups().to_vec())
}

/// Groups that are there before a split, and groups set and deleted while it runs: the new
/// partition has what was acknowledged, also after its master dies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn synonym_groups_change_while_slots_move() {
    let mut cluster = Cluster::start(Plan::default()).await;
    let mut clients = Vec::new();
    for at in 0..cluster.pods.len() {
        clients.push(cluster.client(at).await);
    }
    let spec = IndexSpec {
        name: "ix",
        prefixes: &["a:"],
        fields: vec![text("body")],
    };
    clients[0].create_index(spec.request()).await.unwrap();
    // Records large enough that the copy lasts for many changes.
    let filler = " padding".repeat(4000);
    for i in 0..1000 {
        let words = ["red fox", "crimson dog"][i % 2];
        let request = pb::HashSetRequest {
            key: format!("a:{i}"),
            fields: vec![field("body", format!("{words}{filler}"))],
        };
        clients[0].hash_set(request).await.unwrap();
    }
    let group = |name: &str, words: &[&str]| pb::SetSynonymGroupRequest {
        index: "ix".into(),
        group: name.into(),
        words: words.iter().map(|w| (*w).to_owned()).collect(),
    };
    let colours = group("colours", &["red", "crimson"]);
    clients[0].set_synonym_group(colours).await.unwrap();

    cluster.split();
    let mut failed = Vec::new();
    let mut rounds = 0;
    while cluster.store.table().await.holders() != [0, 1] || rounds % 2 == 1 {
        let client = &mut clients[rounds % 4];
        let name = format!("g{}", rounds % 7);
        let word = format!("w{rounds}");
        if let Err(e) = client.set_synonym_group(group(&name, &[&word])).await {
            failed.push(format!("set: {e}"));
        }
        let request = pb::DeleteSynonymGroupRequest {
            index: "ix".into(),
            group: format!("g{}", (rounds + 3) % 7),
        };
        if let Err(e) = client.delete_synonym_group(request).await {
            if e.code() != tonic::Code::InvalidArgument {
                failed.push(format!("delete: {e}"));
            }
        }
        rounds += 1;
        assert!(rounds < 5000, "the slots do not move");
    }
    cluster.split_is_over().await;
    assert!(failed.is_empty(), "{rounds} rounds: {failed:?}");
    let last = group("last", &["fox", "vixen"]);
    clients[1].set_synonym_group(last).await.unwrap();
    cluster.in_sync().await;
    let want = synonyms_held(&cluster, cluster.master(0).unwrap());
    assert!(want.len() >= 2, "{want:?}");
    for at in 0..cluster.pods.len() {
        assert_eq!(synonyms_held(&cluster, at), want, "pod {at}");
    }
    let search = |query: &str| pb::SearchRequest {
        index: "ix".into(),
        query: query.into(),
        with_scores: true,
        ..Default::default()
    };
    for client in &mut clients {
        for (query, total) in [("red", 1000), ("vixen", 500)] {
            let found = client.search(search(query)).await.unwrap();
            assert_eq!(found.into_inner().total, total, "{query}");
        }
    }

    let new = cluster.master(1).unwrap();
    cluster.pods[new].kill();
    let new = cluster.new_master(1).await;
    assert_eq!(synonyms_held(&cluster, new), want);
    let mut client = cluster.client(new).await;
    let found = client.search(search("red")).await.unwrap();
    assert_eq!(found.into_inner().total, 1000);
}
