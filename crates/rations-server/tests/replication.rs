//! Replication tests: real masters and replicas in one process, talking over loopback.

use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use rations::analyzer::Features;
use rations::db::{Config, Database};
use rations::expiry::ManualClock;
use rations::log::{LogEntry, LogOp};
use rations::schema::Schema;
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::replication_client::ReplicationClient;
use rations_server::pb::replication_message::Message;
use rations_server::pb::replication_server::{Replication, ReplicationServer};
use rations_server::pb::{self, group_sort, projection};
use rations_server::{
    follow_master, serve, MemoryUsage, Node, Router, RouterConfig, SlotTable, SLOTS,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, Semaphore};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_stream::StreamExt;
use tonic::transport::Channel;
use tonic::{Code, Request, Response, Status};

#[path = "support/dictionaries.rs"]
mod dictionaries;
use dictionaries::dictionaries;

/// The allocator of the server binary: it counts the live bytes for
/// [`a_full_sync_needs_little_memory`].
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// A running server node (master or replica).
struct Running {
    node: Arc<Node>,
    addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    server: JoinHandle<()>,
    follower: Option<JoinHandle<()>>,
}

impl Running {
    async fn data(&self) -> DataClient<Channel> {
        DataClient::connect(format!("http://{}", self.addr))
            .await
            .unwrap()
    }

    async fn admin(&self) -> AdminClient<Channel> {
        AdminClient::connect(format!("http://{}", self.addr))
            .await
            .unwrap()
    }

    async fn stop(mut self) {
        if let Some(follower) = self.follower.take() {
            follower.abort();
        }
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = self.server.await;
    }
}

fn db_config(log_buffer_bytes: usize) -> Config {
    Config {
        log_enabled: true,
        log_buffer_bytes,
        ..Config::default()
    }
}

const BIG_BUFFER: usize = 64 << 20;

async fn start(node: Node) -> Running {
    let node = Arc::new(node);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let serving = Arc::clone(&node);
    let server = tokio::spawn(async move {
        serve(serving, listener, async {
            let _ = stopped.await;
        })
        .await
        .unwrap();
    });
    let follower = node
        .is_replica()
        .then(|| tokio::spawn(follow_master(Arc::clone(&node))));
    Running {
        node,
        addr,
        stop: Some(stop),
        server,
        follower,
    }
}

async fn start_master(log_buffer_bytes: usize) -> Running {
    start(Node::new(
        Database::new(db_config(log_buffer_bytes)),
        "master",
    ))
    .await
}

async fn start_replica(name: &str, master: SocketAddr) -> Running {
    start(Node::replica(
        Database::new(db_config(BIG_BUFFER)),
        name,
        master.to_string(),
    ))
    .await
}

/// A TCP forwarder whose connections the test can cut.
struct Proxy {
    addr: SocketAddr,
    connections: Arc<Mutex<Vec<JoinHandle<()>>>>,
    accept: JoinHandle<()>,
}

impl Proxy {
    async fn start(target: SocketAddr) -> Proxy {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let connections: Arc<Mutex<Vec<JoinHandle<()>>>> = Arc::default();
        let held = Arc::clone(&connections);
        let accept = tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                let connection = tokio::spawn(async move {
                    if let Ok(mut upstream) = TcpStream::connect(target).await {
                        let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
                    }
                });
                held.lock().push(connection);
            }
        });
        Proxy {
            addr,
            connections,
            accept,
        }
    }

    /// Cuts every open connection; new ones are accepted again.
    fn sever(&self) {
        for connection in self.connections.lock().drain(..) {
            connection.abort();
        }
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.accept.abort();
        self.sever();
    }
}

/// A small deterministic random number generator (xorshift64).
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

const KEYS: u64 = 150;
const COLORS: [&str; 3] = ["red", "green", "blue"];
const HOUR: Duration = Duration::from_secs(3600);

fn schema() -> Schema {
    Schema::new().text("color").numeric("price")
}

/// Creates the collections the workload uses.
fn create_collections(db: &Database) {
    db.create_collection("a", schema()).unwrap();
    db.create_collection("b", schema()).unwrap();
}

/// Runs `ops` random writes on the master's database.
fn workload(db: &Database, rng: &mut Rng, ops: usize) {
    for _ in 0..ops {
        // Now and then a scratch collection is created or dropped.
        if rng.below(97) == 0 {
            if db.drop_collection("tmp").is_err() {
                db.create_collection("tmp", schema()).unwrap();
            }
            continue;
        }
        let name = if rng.below(2) == 0 { "a" } else { "b" };
        let collection = db.collection(name).unwrap();
        let key = format!("k{}", rng.below(KEYS));
        let color = COLORS[rng.below(3) as usize];
        let price = format!("{}.{}", rng.below(1000), rng.below(100));
        let fields: [(&str, &[u8]); 2] = [("color", color.as_bytes()), ("price", price.as_bytes())];
        match rng.below(8) {
            0 | 1 => collection.insert(&key, &fields).unwrap(),
            2 => collection.set_fields(&key, &fields[..1]).unwrap(),
            3 => {
                collection.remove_fields(&key, &["color"]);
            }
            4 => {
                collection.delete(&key);
            }
            5 => {
                collection.expire(&key, HOUR);
            }
            6 => {
                collection.persist(&key);
            }
            _ => collection.insert_with_ttl(&key, &fields, HOUR).unwrap(),
        }
    }
}

type State = BTreeMap<(String, String), Vec<(String, Vec<u8>)>>;

/// Every record of every collection, with fields in name order (field order inside a
/// record is not part of replication, T037).
fn state_of(db: &Database) -> State {
    let mut state = State::new();
    for name in db.list_collections() {
        let collection = db.collection(&name).unwrap();
        for n in 0..KEYS {
            let key = format!("k{n}");
            if let Some(fields) = collection.get(&key) {
                let mut fields: Vec<(String, Vec<u8>)> = fields
                    .into_iter()
                    .map(|(field, value)| (field.to_string(), value))
                    .collect();
                fields.sort();
                state.insert((name.clone(), key), fields);
            }
        }
    }
    state
}

/// Waits until `replica` has applied everything `master` has logged.
async fn wait_caught_up(master: &Running, replica: &Running) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let target = master.node.database().latest_lsn();
        if replica.node.applied_lsn() == target && replica.node.is_synced() {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "replica stuck at {} of {target}",
            replica.node.applied_lsn()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

fn assert_same(master: &Running, replica: &Running) {
    assert_eq!(
        state_of(master.node.database()),
        state_of(replica.node.database())
    );
}

/// Gives the same query on the master and the replica and compares the answers.
async fn assert_same_queries(master: &Running, replica: &Running) {
    let mut on_master = master.data().await;
    let mut on_replica = replica.data().await;
    for collection in ["a", "b"] {
        let by_price = |preference: pb::ReadPreference| pb::QueryRequest {
            collection: collection.into(),
            sort: vec![pb::SortField {
                field: "price".into(),
                order: pb::Order::Asc as i32,
            }],
            projection: Some(pb::Projection {
                kind: Some(projection::Kind::Fields(pb::FieldList {
                    names: vec!["price".into()],
                })),
            }),
            read_preference: preference as i32,
            ..Default::default()
        };
        let m = on_master
            .query(by_price(pb::ReadPreference::Master))
            .await
            .unwrap()
            .into_inner();
        let r = on_replica
            .query(by_price(pb::ReadPreference::ReplicaOk))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(m.total, r.total, "{collection}");
        let prices = |response: &pb::QueryResponse| -> Vec<Vec<pb::Field>> {
            response.rows.iter().map(|row| row.fields.clone()).collect()
        };
        assert_eq!(prices(&m), prices(&r), "{collection}");

        let grouped = |preference: pb::ReadPreference| pb::QueryRequest {
            collection: collection.into(),
            group_by: vec!["color".into()],
            reducers: vec![pb::Reducer {
                kind: pb::reducer::Kind::Count as i32,
                field: String::new(),
            }],
            group_sort: vec![pb::GroupSort {
                key: Some(group_sort::Key::Field("color".into())),
                order: pb::Order::Asc as i32,
            }],
            read_preference: preference as i32,
            ..Default::default()
        };
        let m = on_master
            .query(grouped(pb::ReadPreference::ReplicaOk))
            .await
            .unwrap()
            .into_inner();
        let r = on_replica
            .query(grouped(pb::ReadPreference::ReplicaOk))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(m.groups, r.groups, "{collection}");
    }
}

#[tokio::test]
async fn replicas_match_the_master_after_a_random_workload() {
    let master = start_master(BIG_BUFFER).await;
    let one = start_replica("replica-1", master.addr).await;
    let two = start_replica("replica-2", master.addr).await;
    create_collections(master.node.database());

    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    let db = Arc::clone(&master.node);
    tokio::task::spawn_blocking(move || workload(db.database(), &mut rng, 3000))
        .await
        .unwrap();

    for replica in [&one, &two] {
        wait_caught_up(&master, replica).await;
        assert_same(&master, replica);
        assert_same_queries(&master, replica).await;
        // Every entry was applied once: the replica's own log has as many entries.
        assert_eq!(
            replica.node.database().latest_lsn(),
            master.node.database().latest_lsn()
        );
        assert_eq!(replica.node.full_syncs(), 0);
    }
    one.stop().await;
    two.stop().await;
    master.stop().await;
}

#[tokio::test]
async fn replicas_reject_writes_and_master_reads() {
    let master = start_master(BIG_BUFFER).await;
    master
        .admin()
        .await
        .create_collection(pb::CreateCollectionRequest {
            name: "a".into(),
            schema: vec![pb::FieldDef {
                name: "color".into(),
                r#type: pb::FieldType::Text as i32,
            }],
        })
        .await
        .unwrap();
    let replica = start_replica("replica", master.addr).await;
    wait_caught_up(&master, &replica).await;

    // Writes and collection changes are refused with FAILED_PRECONDITION.
    let mut data = replica.data().await;
    let err = data
        .insert(pb::InsertRequest {
            collection: "a".into(),
            key: "k".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let err = data
        .delete(pb::KeyRequest {
            collection: "a".into(),
            key: "k".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    let err = replica
        .admin()
        .await
        .drop_collection(pb::DropCollectionRequest { name: "a".into() })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!(replica.node.database().list_collections(), ["a"]);

    // The default read preference (MASTER) is refused; REPLICA_OK is served.
    let get = |preference: pb::ReadPreference| pb::GetRequest {
        collection: "a".into(),
        key: "k".into(),
        read_preference: preference as i32,
    };
    let err = data
        .get(get(pb::ReadPreference::Unspecified))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert!(
        !data
            .get(get(pb::ReadPreference::ReplicaOk))
            .await
            .unwrap()
            .into_inner()
            .found
    );

    // The master serves both preferences and takes writes.
    let mut on_master = master.data().await;
    on_master
        .insert(pb::InsertRequest {
            collection: "a".into(),
            key: "k".into(),
            fields: vec![pb::Field {
                name: "color".into(),
                value: b"red".to_vec(),
            }],
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        on_master
            .get(get(pb::ReadPreference::ReplicaOk))
            .await
            .unwrap()
            .into_inner()
            .found
    );
    wait_caught_up(&master, &replica).await;
    assert!(
        data.get(get(pb::ReadPreference::ReplicaOk))
            .await
            .unwrap()
            .into_inner()
            .found
    );

    // A replica does not feed other replicas.
    let mut chained =
        pb::replication_client::ReplicationClient::connect(format!("http://{}", replica.addr))
            .await
            .unwrap();
    let err = chained
        .stream(pb::ReplicationRequest::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    replica.stop().await;
    master.stop().await;
}

#[tokio::test]
async fn a_replica_started_late_catches_up_from_the_buffer() {
    let master = start_master(BIG_BUFFER).await;
    create_collections(master.node.database());
    let mut rng = Rng(42);
    workload(master.node.database(), &mut rng, 1500);

    // Several MiB of buffered writes require multiple bounded reads to catch up.
    let items = master.node.database().collection("a").unwrap();
    let payload = vec![b'x'; 32 * 1024];
    for i in 0..100 {
        items
            .insert(&format!("large{i}"), &[("payload", payload.as_slice())])
            .unwrap();
    }

    let replica = start_replica("late", master.addr).await;
    wait_caught_up(&master, &replica).await;
    assert_same(&master, &replica);
    let copy = replica.node.database().collection("a").unwrap();
    for i in 0..100 {
        let key = format!("large{i}");
        assert_eq!(items.get(&key), copy.get(&key));
    }
    assert_eq!(replica.node.full_syncs(), 0);

    workload(master.node.database(), &mut rng, 500);
    wait_caught_up(&master, &replica).await;
    assert_same(&master, &replica);
    assert_eq!(replica.node.full_syncs(), 0);
    replica.stop().await;
    master.stop().await;
}

#[tokio::test]
async fn a_replica_behind_the_buffer_does_a_full_sync_and_follows_on() {
    // A buffer this small has rolled over long before the replica starts.
    let master = start_master(4096).await;
    create_collections(master.node.database());
    let mut rng = Rng(7);
    workload(master.node.database(), &mut rng, 1500);
    assert!(master.node.database().log_from(1).is_none());

    let replica = start_replica("behind", master.addr).await;
    wait_caught_up(&master, &replica).await;
    assert_eq!(replica.node.full_syncs(), 1);
    assert_same(&master, &replica);
    assert_same_queries(&master, &replica).await;

    let status = replica
        .admin()
        .await
        .cluster_status(pb::ClusterStatusRequest::default())
        .await
        .expect("replica cluster status")
        .into_inner();
    let partition = &status.partitions[0];
    assert_eq!(partition.master, master.addr.to_string());
    assert_eq!(partition.master_lsn, master.node.database().latest_lsn());
    assert_eq!(partition.replicas.len(), 1);
    assert_eq!(partition.replicas[0].node, "behind");
    assert_eq!(partition.replicas[0].lsn, replica.node.applied_lsn());

    // After the full sync the replica follows the stream (a few writes, so the tiny buffer
    // cannot roll over again before the replica reads them).
    workload(master.node.database(), &mut rng, 4);
    wait_caught_up(&master, &replica).await;
    assert_same(&master, &replica);
    assert_eq!(replica.node.full_syncs(), 1);
    replica.stop().await;
    master.stop().await;
}

/// The master's status has its own memory and what each replica reported; a replica's local
/// view has the replica's own numbers and does not guess the master's.
#[tokio::test]
async fn cluster_status_reports_memory() {
    let usage = |n: u64| MemoryUsage {
        live_bytes: n,
        process_bytes: n + 1,
        limit_bytes: n + 2,
    };
    let numbers = |r: &pb::ReplicaStatus| MemoryUsage {
        live_bytes: r.memory_used_bytes,
        process_bytes: r.memory_process_bytes,
        limit_bytes: r.memory_limit_bytes,
    };
    let of_partition = |p: &pb::PartitionStatus| MemoryUsage {
        live_bytes: p.memory_used_bytes,
        process_bytes: p.memory_process_bytes,
        limit_bytes: p.memory_limit_bytes,
    };
    let database = || Database::new(db_config(BIG_BUFFER));
    let master = start(Node::new(database(), "master").with_memory_probe(usage(1000))).await;
    let replica = |name: &'static str, n: u64| {
        let node = Node::replica(database(), name, master.addr.to_string());
        start(node.with_memory_probe(usage(n)))
    };
    let r1 = replica("r1", 2000).await;
    let r2 = replica("r2", 3000).await;

    let mut admin = master.admin().await;
    let deadline = Instant::now() + Duration::from_secs(20);
    let partition = loop {
        let status = admin
            .cluster_status(pb::ClusterStatusRequest::default())
            .await
            .unwrap()
            .into_inner();
        if status.partitions[0].replicas.len() == 2 {
            break status.partitions[0].clone();
        }
        assert!(Instant::now() < deadline, "no two replicas: {status:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert_eq!(of_partition(&partition), usage(1000));
    let reported: BTreeMap<&str, MemoryUsage> = partition
        .replicas
        .iter()
        .map(|r| (r.node.as_str(), numbers(r)))
        .collect();
    assert_eq!(
        reported,
        BTreeMap::from([("r1", usage(2000)), ("r2", usage(3000))])
    );

    let local = r1
        .admin()
        .await
        .cluster_status(pb::ClusterStatusRequest::default())
        .await
        .unwrap()
        .into_inner()
        .partitions
        .remove(0);
    assert_eq!(of_partition(&local), MemoryUsage::default());
    assert_eq!(local.replicas.len(), 1);
    assert_eq!(local.replicas[0].node, "r1");
    assert_eq!(numbers(&local.replicas[0]), usage(2000));

    r1.stop().await;
    r2.stop().await;
    master.stop().await;
}

/// The master's status has its own last snapshot and what each replica reported; a replica's local
/// view has the replica's own.
#[tokio::test]
async fn the_status_has_the_last_snapshot_of_every_pod() {
    let base = std::env::temp_dir().join(format!("rations-last-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    let database = |name: &str| {
        Database::open(Config {
            snapshot_dir: Some(base.join(name)),
            snapshot_interval: None,
            ..db_config(BIG_BUFFER)
        })
        .unwrap()
    };
    let master = start(Node::new(database("master"), "master")).await;
    let to = master.addr.to_string();
    let blocked = start(Node::replica(database("blocked"), "blocked", to)).await;
    let memory = start_replica("memory", master.addr).await;
    let numbers = |r: &pb::ReplicaStatus| (r.last_snapshot_unix_ms, r.last_snapshot_error.clone());
    let of = |status: &pb::PartitionStatus, name: &str| {
        let replica = status.replicas.iter().find(|r| r.node == name);
        replica.map(numbers)
    };
    async fn status(of: &Running) -> pb::PartitionStatus {
        let request = pb::ClusterStatusRequest::default();
        let status = of.admin().await.cluster_status(request).await;
        status.unwrap().into_inner().partitions.remove(0)
    }
    /// What `master` says once it has two replicas and `done` holds.
    async fn wait_for(
        master: &Running,
        done: impl Fn(&pb::PartitionStatus) -> bool,
    ) -> pb::PartitionStatus {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let said = status(master).await;
            if said.replicas.len() == 2 && done(&said) {
                return said;
            }
            assert!(Instant::now() < deadline, "{said:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    let none = (0, String::new());
    let now = || {
        let since = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        u64::try_from(since.as_millis()).unwrap()
    };

    let began = now();
    blocked.node.database().snapshot().unwrap();
    let said = wait_for(&master, |s| of(s, "blocked").is_some_and(|n| n.0 > 0)).await;
    let (old, error) = of(&said, "blocked").unwrap();
    assert!(old >= began && old <= now());
    assert_eq!(error, "");
    assert_eq!(of(&said, "memory"), Some(none.clone()));
    let own = (said.last_snapshot_unix_ms, said.last_snapshot_error);
    assert_eq!(own, none);

    // The replica cannot write any more; the master can.
    std::fs::remove_dir_all(base.join("blocked")).unwrap();
    std::fs::write(base.join("blocked"), b"x").unwrap();
    let error = blocked.node.database().snapshot().unwrap_err().to_string();
    master.node.database().snapshot().unwrap();
    let said = wait_for(&master, |s| {
        of(s, "blocked").is_some_and(|n| !n.1.is_empty())
    })
    .await;
    assert_eq!(of(&said, "blocked"), Some((old, error.clone())));
    assert_eq!(of(&said, "memory"), Some(none.clone()));
    assert!(said.last_snapshot_unix_ms >= old);
    assert_eq!(said.last_snapshot_error, "");

    let local = status(&blocked).await;
    assert_eq!(numbers(&local.replicas[0]), (old, error));
    let of_the_master = (local.last_snapshot_unix_ms, local.last_snapshot_error);
    assert_eq!(of_the_master, none);

    blocked.stop().await;
    memory.stop().await;
    master.stop().await;
    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test]
async fn cutting_the_connection_mid_stream_loses_and_duplicates_nothing() {
    let master = start_master(BIG_BUFFER).await;
    create_collections(master.node.database());
    let proxy = Proxy::start(master.addr).await;
    let replica = start_replica("cut", proxy.addr).await;
    wait_caught_up(&master, &replica).await;

    // A writer keeps writing while the connection is cut again and again.
    let node = Arc::clone(&master.node);
    let writer = tokio::task::spawn_blocking(move || {
        let mut rng = Rng(0xDEAD_BEEF);
        for _ in 0..40 {
            workload(node.database(), &mut rng, 50);
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    for _ in 0..15 {
        tokio::time::sleep(Duration::from_millis(20)).await;
        proxy.sever();
    }
    writer.await.unwrap();

    wait_caught_up(&master, &replica).await;
    assert_same(&master, &replica);
    // The replica's own log has one entry per entry the master logged: none missing,
    // none applied twice, and it never needed a full sync.
    assert_eq!(
        replica.node.database().latest_lsn(),
        master.node.database().latest_lsn()
    );
    assert_eq!(replica.node.full_syncs(), 0);
    drop(proxy);
    replica.stop().await;
    master.stop().await;
}

#[tokio::test]
async fn a_cut_connection_after_the_buffer_rolled_over_does_a_full_sync() {
    let master = start_master(4096).await;
    create_collections(master.node.database());
    let proxy = Proxy::start(master.addr).await;
    let replica = start_replica("rolled", proxy.addr).await;
    wait_caught_up(&master, &replica).await;

    // Keep the replica cut off (the proxy refuses nothing, so cut repeatedly) while the
    // master writes far more than its buffer holds.
    let mut rng = Rng(99);
    for _ in 0..30 {
        proxy.sever();
        workload(master.node.database(), &mut rng, 100);
    }
    wait_caught_up(&master, &replica).await;
    assert_same(&master, &replica);
    // The cut-off replica fell behind the buffer, so it was brought back by full sync.
    assert!(replica.node.full_syncs() >= 1);
    replica.stop().await;
    master.stop().await;
}

#[tokio::test]
async fn a_master_shuts_down_with_a_replica_attached_and_the_replica_stops_serving() {
    let master = start_master(BIG_BUFFER).await;
    create_collections(master.node.database());
    let replica = start_replica("attached", master.addr).await;
    wait_caught_up(&master, &replica).await;
    assert!(replica.node.is_synced());

    // The endless replication stream must not hold the master's shutdown up.
    tokio::time::timeout(Duration::from_secs(10), master.stop())
        .await
        .expect("master did not shut down");

    // Without its master the replica is no longer in sync and refuses REPLICA_OK reads.
    let deadline = Instant::now() + Duration::from_secs(10);
    while replica.node.is_synced() {
        assert!(
            Instant::now() < deadline,
            "replica still claims to be in sync"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let err = replica
        .data()
        .await
        .get(pb::GetRequest {
            collection: "a".into(),
            key: "k".into(),
            read_preference: pb::ReadPreference::ReplicaOk as i32,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    replica.stop().await;
}

/// The standard health status of `service` (`""` is the overall status) on `addr`.
async fn health_status(addr: SocketAddr, service: &str) -> i32 {
    let channel = Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    tonic_health::pb::health_client::HealthClient::new(channel)
        .check(tonic_health::pb::HealthCheckRequest {
            service: service.to_owned(),
        })
        .await
        .unwrap()
        .into_inner()
        .status
}

const SERVING: i32 = tonic_health::pb::health_check_response::ServingStatus::Serving as i32;
const NOT_SERVING: i32 = tonic_health::pb::health_check_response::ServingStatus::NotServing as i32;

/// Polls the health status of `service` until it is `want`.
async fn wait_health(addr: SocketAddr, service: &str, want: i32) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let now = health_status(addr, service).await;
        if now == want {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "health of {service:?} stuck at {now}, wanted {want}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn a_replica_is_not_ready_until_it_is_in_sync() {
    // A replica whose master is not there never syncs: not ready, but alive.
    // The listener stays bound and never accepts, so no other test can take the port.
    let silent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead = silent.local_addr().unwrap();
    let lonely = start_replica("lonely", dead).await;
    wait_health(lonely.addr, "", NOT_SERVING).await;
    for service in ["rations.v1.Data", "rations.v1.Admin"] {
        wait_health(lonely.addr, service, NOT_SERVING).await;
    }
    assert_eq!(
        health_status(lonely.addr, "rations.v1.Replication").await,
        SERVING
    );
    assert!(!lonely.node.is_synced());
    lonely.stop().await;

    // With a master it catches up and turns ready; the master is ready all along.
    let master = start_master(BIG_BUFFER).await;
    create_collections(master.node.database());
    let mut rng = Rng(7);
    workload(master.node.database(), &mut rng, 300);
    assert_eq!(health_status(master.addr, "").await, SERVING);
    let replica = start_replica("synced", master.addr).await;
    wait_caught_up(&master, &replica).await;
    wait_health(replica.addr, "", SERVING).await;
    wait_health(replica.addr, "rations.v1.Data", SERVING).await;

    // Losing the master turns it not ready again, while it stays alive.
    master.stop().await;
    wait_health(replica.addr, "", NOT_SERVING).await;
    wait_health(replica.addr, "rations.v1.Data", NOT_SERVING).await;
    assert_eq!(
        health_status(replica.addr, "rations.v1.Replication").await,
        SERVING
    );
    replica.stop().await;
    drop(silent);
}

/// Starts `node` on `addr` (a port a stopped server has just left).
async fn start_at(node: Node, addr: SocketAddr) -> Running {
    let node = Arc::new(node);
    let listener = TcpListener::bind(addr).await.unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let serving = Arc::clone(&node);
    let server = tokio::spawn(async move {
        serve(serving, listener, async {
            let _ = stopped.await;
        })
        .await
        .unwrap();
    });
    Running {
        node,
        addr,
        stop: Some(stop),
        server,
        follower: None,
    }
}

/// A database with the collections the workload uses and at least `entries` log entries,
/// from another random workload than the one the old master ran: the same entries apply
/// to the old state, with another result.
fn other_history(entries: u64) -> Database {
    let db = Database::new(db_config(BIG_BUFFER));
    create_collections(&db);
    let mut rng = Rng(99);
    while db.latest_lsn() < entries {
        workload(&db, &mut rng, 10);
    }
    db
}

/// T039: a master that restarts with another history, and at least as many entries as the
/// replica had applied, must not be resumed by LSN: the replica would keep its old state and
/// apply the new entries on top of it.
#[tokio::test]
async fn a_replica_does_a_full_sync_when_the_master_restarts_with_another_history() {
    let master = start_master(BIG_BUFFER).await;
    create_collections(master.node.database());
    let mut rng = Rng(1);
    workload(master.node.database(), &mut rng, 300);
    let replica = start_replica("follower", master.addr).await;
    wait_caught_up(&master, &replica).await;
    assert_same(&master, &replica);
    assert_eq!(replica.node.full_syncs(), 0);
    let applied = replica.node.applied_lsn();
    let addr = master.addr;
    master.stop().await;

    // The master comes back on the same address with another history that already holds
    // at least as many entries, before the replica reconnects.
    let restarted = start_at(Node::new(other_history(applied + 5), "master"), addr).await;
    wait_caught_up(&restarted, &replica).await;
    assert_eq!(replica.node.full_syncs(), 1, "the replica resumed by LSN");
    assert_same(&restarted, &replica);

    // Following the new master on goes by the log again, with no more full syncs.
    workload(restarted.node.database(), &mut Rng(5), 20);
    wait_caught_up(&restarted, &replica).await;
    assert_same(&restarted, &replica);
    assert_eq!(replica.node.full_syncs(), 1);
    replica.stop().await;
    restarted.stop().await;
}

/// A reconnect to the same master (same epoch) still resumes without a full sync.
#[tokio::test]
async fn a_reconnect_to_the_same_master_resumes_without_a_full_sync() {
    let master = start_master(BIG_BUFFER).await;
    create_collections(master.node.database());
    let mut rng = Rng(3);
    workload(master.node.database(), &mut rng, 300);
    let proxy = Proxy::start(master.addr).await;
    let replica = start_replica("steady", proxy.addr).await;
    wait_caught_up(&master, &replica).await;
    assert_eq!(replica.node.full_syncs(), 0);

    for _ in 0..3 {
        proxy.sever();
        workload(master.node.database(), &mut rng, 50);
        wait_caught_up(&master, &replica).await;
        assert_same(&master, &replica);
    }
    assert_eq!(replica.node.full_syncs(), 0, "a reconnect did a full sync");
    replica.stop().await;
    master.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_refuses_the_keys_of_other_partitions_in_a_log_and_in_a_full_sync() {
    // A master without a router stands for one of an older version: it holds any key.
    let master = start_master(BIG_BUFFER).await;
    let items = master
        .node
        .database()
        .create_collection("items", Schema::new())
        .unwrap();
    for i in 0..100 {
        items
            .insert(&format!("k{i}"), &[("f", b"1".as_slice())])
            .unwrap();
    }
    let peers = |partitions: usize| vec![vec!["127.0.0.1:1".to_owned()]; partitions];
    let replica = |table: SlotTable, to: SocketAddr| {
        let router = Router::new(RouterConfig::of_table(3, &table)).unwrap();
        let db = Database::new(db_config(BIG_BUFFER));
        let node = Node::replica(db, format!("of-{}", table.partitions()), to.to_string());
        start(node.with_router(Arc::new(router)))
    };
    // Every key belongs to the partition of this one.
    let slots = vec![3; SLOTS as usize];
    let taken = replica(SlotTable::new(2, slots, peers(11)).unwrap(), master.addr).await;
    // 10 divides the slots and 11 does not: misplaced keys are refused either way.
    let even = replica(SlotTable::first(peers(10)).unwrap(), master.addr).await;
    // Every session of the refusing replica is one connection through the proxy.
    let proxy = Proxy::start(master.addr).await;
    let sessions = || proxy.connections.lock().len();
    let refused = replica(SlotTable::first(peers(11)).unwrap(), proxy.addr).await;
    let started = Instant::now();
    let deadline = started + Duration::from_secs(30);
    while !taken.node.is_synced() {
        assert!(Instant::now() < deadline, "the replica never synced");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The log is refused first, then the full sync asked for instead: only a refusal ends a
    // session with this healthy master, so a third one means both were refused.
    while sessions() < 3 {
        assert!(Instant::now() < deadline, "the replica refused nothing");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // The waits double from 100 ms: tries at about 0, 0.1, 0.3, 0.7, 1.5 and 3.1 s.
    tokio::time::sleep(Duration::from_secs(3).saturating_sub(started.elapsed())).await;
    let tries = sessions();
    assert!(tries <= 6, "{tries} sessions in {:?}", started.elapsed());
    // The refusals leave nothing.
    for pod in [&refused, &even] {
        assert!(!pod.node.is_synced());
        let kept = pod.node.database();
        while !kept.list_collections().is_empty() || pod.node.applied_lsn() != 0 {
            assert!(Instant::now() < deadline, "the refused data is still there");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(pod.node.full_syncs(), 0);
    }
    taken.stop().await;
    even.stop().await;
    refused.stop().await;
    master.stop().await;
}

/// What a [`Relay`] does with one stream of its master.
#[derive(Clone, Copy)]
enum Fault {
    /// Ends the stream.
    Cut,
    /// Ends the stream before the second piece, without waiting for the test.
    CutEarly,
    /// Passes the whole snapshot on and ends the stream before the entries that finish it, as when
    /// the master's log rolls over.
    CutTail,
    /// Ends the stream right after the first entries between two shards, when the test lets it.
    CutAfterEntries,
    /// Changes one byte of a piece of the snapshot.
    Damage,
    /// Passes everything on.
    None,
    /// Passes everything on as a master of an older version sends it.
    OldVersion,
    /// Passes everything on, but waits [`Relay::PAUSE`] before each piece of the snapshot.
    Slow,
}

/// Stands between a replica and its master. Each stream of the snapshot waits after
/// [`Relay::BEFORE`] pieces until the test lets it go on, and has its fault then.
#[derive(Clone)]
struct Relay {
    master: ReplicationClient<Channel>,
    faults: Arc<Mutex<VecDeque<Fault>>>,
    /// One permit for each stream that may begin, and one for each that may go on.
    begin: Arc<Semaphore>,
    go_on: Arc<Semaphore>,
}

impl Relay {
    const BEFORE: usize = 40;
    const PAUSE: Duration = Duration::from_millis(60);

    async fn start(master: SocketAddr, faults: &[Fault]) -> (Relay, SocketAddr) {
        let relay = Relay {
            master: ReplicationClient::connect(format!("http://{master}"))
                .await
                .unwrap(),
            faults: Arc::new(Mutex::new(faults.iter().copied().collect())),
            begin: Arc::new(Semaphore::new(0)),
            go_on: Arc::new(Semaphore::new(0)),
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(ReplicationServer::new(relay.clone()))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        (relay, addr)
    }
}

#[tonic::async_trait]
impl Replication for Relay {
    type StreamStream = ReceiverStream<Result<pb::ReplicationMessage, Status>>;

    async fn stream(
        &self,
        request: Request<pb::ReplicationRequest>,
    ) -> Result<Response<Self::StreamStream>, Status> {
        self.begin.acquire().await.unwrap().forget();
        let fault = self.faults.lock().pop_front().unwrap_or(Fault::None);
        let mut request = request.into_inner();
        if matches!(fault, Fault::OldVersion) {
            // It does not know the field.
            request.entries_between_shards = false;
        }
        let mut from = self.master.clone().stream(request).await?.into_inner();
        let (to, stream) = mpsc::channel(1);
        let go_on = Arc::clone(&self.go_on);
        tokio::spawn(async move {
            let mut pieces = 0;
            while let Some(mut message) = from.next().await {
                if let (Fault::OldVersion, Ok(message)) = (fault, &mut message) {
                    as_an_old_version(message);
                }
                if let Ok(pb::ReplicationMessage {
                    message: Some(Message::SnapshotChunk(chunk)),
                    ..
                }) = &mut message
                {
                    pieces += 1;
                    if matches!(fault, Fault::Slow) {
                        tokio::time::sleep(Relay::PAUSE).await;
                    }
                    if pieces == 2 && matches!(fault, Fault::CutEarly) {
                        return;
                    }
                    if pieces == Relay::BEFORE && !matches!(fault, Fault::Slow) {
                        go_on.acquire().await.unwrap().forget();
                        match fault {
                            Fault::Cut => return,
                            Fault::Damage => chunk.data[1000] ^= 1,
                            Fault::None
                            | Fault::OldVersion
                            | Fault::CutEarly
                            | Fault::CutAfterEntries
                            | Fault::CutTail
                            | Fault::Slow => {}
                        }
                    }
                }
                let mut last = false;
                let entries = matches!(
                    &message,
                    Ok(pb::ReplicationMessage {
                        message: Some(Message::Entries(_)),
                        ..
                    })
                );
                if let (
                    Fault::CutTail,
                    Ok(pb::ReplicationMessage {
                        message: Some(Message::SnapshotEnd(end)),
                        ..
                    }),
                ) = (fault, &mut message)
                {
                    end.tail_entries += 1;
                    end.next_lsn += 1;
                    last = true;
                }
                if to.send(message).await.is_err() || last {
                    return;
                }
                if entries && matches!(fault, Fault::CutAfterEntries) {
                    go_on.acquire().await.unwrap().forget();
                    return;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(stream)))
    }

    async fn report_applied(
        &self,
        request: Request<pb::AppliedReport>,
    ) -> Result<Response<pb::AppliedAck>, Status> {
        self.master.clone().report_applied(request).await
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

    type CopySlotsStream = Self::StreamStream;

    async fn copy_slots(
        &self,
        _: Request<pb::CopySlotsRequest>,
    ) -> Result<Response<Self::CopySlotsStream>, Status> {
        Err(Status::unimplemented("not relayed"))
    }
}

/// An older version tells no clock, and logs a merge of fields into a new record as one into a record
/// that is there.
fn as_an_old_version(message: &mut pb::ReplicationMessage) {
    message.clock_ms = 0;
    let Some(Message::Entries(batch)) = &mut message.message else {
        return;
    };
    for bytes in &mut batch.entries {
        let mut entry = LogEntry::decode(bytes).unwrap();
        if let LogOp::Put {
            collection,
            key,
            fields,
            expires_at: None,
        } = entry.op
        {
            entry.op = LogOp::SetFields {
                collection,
                key,
                fields,
            };
            *bytes = entry.encode();
        }
    }
}

/// Waits until `done`, for at most 20 s.
async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The replica loads the shards that have arrived while the rest is still to come, and a stream
/// that is cut or damaged after that leaves it empty, not with a part of the data.
#[tokio::test]
async fn a_cut_full_sync_starts_again() {
    const RECORDS: usize = 5000;
    let config = || Config {
        shards_per_collection: NonZeroUsize::new(16).unwrap(),
        ..db_config(BIG_BUFFER)
    };
    let value = |i: usize| format!("{i:05000}");
    let db = Database::new(config());
    let items = db.create_collection("items", Schema::new()).unwrap();
    for i in 0..RECORDS {
        let fields = [("v", value(i).into_bytes())];
        let fields = fields.each_ref().map(|(name, v)| (*name, v.as_slice()));
        items.insert(&format!("k{i}"), &fields).unwrap();
    }
    // Nobody can start from the first entry any more.
    db.reset_log(db.latest_lsn());
    let master = start(Node::new(db, "master")).await;

    // The replica held something else before.
    let old = Database::new(config());
    let other = old.create_collection("old", Schema::new()).unwrap();
    other.insert("k", &[("v", b"1".as_slice())]).unwrap();
    let (relay, addr) = Relay::start(master.addr, &[Fault::Cut, Fault::Damage]).await;
    let replica = start(Node::replica(old, "replica", addr.to_string())).await;
    let node = Arc::clone(&replica.node);
    let loaded = || {
        let items = node.database().collection("items");
        items.map_or(0, |items| items.len())
    };
    let mut data = replica.data().await;
    let count = pb::CountRequest {
        collection: "items".to_owned(),
        read_preference: pb::ReadPreference::ReplicaOk as i32,
        ..Default::default()
    };

    for fault in ["cut", "damaged", "whole"] {
        relay.begin.add_permits(1);
        // 10 MB of 25 are there: several shards of 16, and more than one batch of the load.
        wait_until("some shards are loaded", || loaded() > RECORDS / 16).await;
        assert!(loaded() < RECORDS / 2, "{fault}: {}", loaded());
        assert!(!node.is_synced() && !node.is_eligible(), "{fault}");
        let refused = data.count(count.clone()).await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable, "{fault}");
        if fault == "whole" {
            // Written while the snapshot is on its way: into shards that were sent and into
            // shards that were not.
            for i in (0..RECORDS).step_by(7) {
                items.delete(&format!("k{i}"));
            }
            for i in (1..RECORDS).step_by(7) {
                items
                    .set_fields(&format!("k{i}"), &[("v", b"new".as_slice())])
                    .unwrap();
            }
        }
        relay.go_on.add_permits(1);
        if fault == "whole" {
            break;
        }
        // The next stream does not begin before the test lets it.
        wait_until("what was loaded is dropped", || {
            node.database().list_collections().is_empty()
        })
        .await;
        assert_eq!((node.applied_lsn(), node.full_syncs()), (0, 0), "{fault}");
        assert!(!node.is_synced() && !node.is_eligible(), "{fault}");
        let refused = data.count(count.clone()).await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable, "{fault}");
    }

    wait_caught_up(&master, &replica).await;
    assert_eq!(node.full_syncs(), 1);
    assert_eq!(node.database().list_collections(), ["items"]);
    let copy = node.database().collection("items").unwrap();
    assert_eq!(copy.len(), items.len());
    for i in 0..RECORDS {
        let key = format!("k{i}");
        assert_eq!(copy.get(&key), items.get(&key), "{key}");
    }
    // And it follows on.
    items.insert("after", &[("v", b"1".as_slice())]).unwrap();
    wait_caught_up(&master, &replica).await;
    assert!(copy.exists("after"));
    replica.stop().await;
    master.stop().await;
}

/// A master whose data takes several pieces and that replicas can only get by a full sync, a relay
/// that lets every stream begin and cuts the first `cuts`, and the address of the relay.
async fn master_behind_cuts(cuts: usize) -> (Running, Relay, SocketAddr) {
    let master = start_master(BIG_BUFFER).await;
    let db = master.node.database();
    let items = db.create_collection("items", Schema::new()).unwrap();
    let value = vec![b'v'; 10_000];
    for i in 0..200 {
        items
            .insert(&format!("k{i}"), &[("v", value.as_slice())])
            .unwrap();
    }
    db.reset_log(db.latest_lsn());
    let (relay, addr) = Relay::start(master.addr, &vec![Fault::CutEarly; cuts]).await;
    relay.begin.add_permits(PERMITS);
    (master, relay, addr)
}

/// More than the streams that any test begins.
const PERMITS: usize = 10_000;

/// Each try costs the master a full sync, so tries that fail come ever less often.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_full_sync_is_tried_ever_less_often() {
    let (master, relay, addr) = master_behind_cuts(PERMITS).await;
    let replica = start_replica("replica", addr).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let begun = PERMITS - relay.begin.available_permits();
    assert!((3..=8).contains(&begun), "{begun} streams in 3 s");
    assert!(!replica.node.is_synced());
    relay.faults.lock().clear();
    wait_until("the uncut full sync", || replica.node.is_synced()).await;
    assert_eq!(replica.node.full_syncs(), 1);
    assert_same(&master, &replica);
    replica.stop().await;
    master.stop().await;
}

/// A snapshot that arrived whole is no progress while the entries that finish it are missing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_sync_that_loses_its_tail_is_tried_ever_less_often() {
    let (master, relay, addr) = master_behind_cuts(0).await;
    relay.faults.lock().extend([Fault::CutTail; 100]);
    let replica = start_replica("replica", addr).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let begun = PERMITS - relay.begin.available_permits();
    assert!((3..=8).contains(&begun), "{begun} streams in 3 s");
    assert!(!replica.node.is_synced());
    assert_eq!(replica.node.full_syncs(), 0);
    relay.faults.lock().clear();
    wait_until("the uncut full sync", || replica.node.is_synced()).await;
    assert_same(&master, &replica);
    replica.stop().await;
    master.stop().await;
}

/// The waits start over once the replica is in sync, also when nothing is written after that.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_that_was_in_sync_reconnects_quickly() {
    // After five failed tries the waits are at 1.6 to 3.2 s.
    let (master, relay, addr) = master_behind_cuts(5).await;
    let proxy = Proxy::start(addr).await;
    let replica = start_replica("replica", proxy.addr).await;
    wait_until("the first full sync", || replica.node.is_synced()).await;
    assert!(relay.faults.lock().is_empty());
    // Without a write, being caught up is all the progress that a connection makes.
    for cut in 0..6 {
        proxy.sever();
        wait_until("the cut to be noticed", || !replica.node.is_synced()).await;
        let since = Instant::now();
        wait_until("the replica to be back", || replica.node.is_synced()).await;
        let away = since.elapsed();
        assert!(
            away < Duration::from_secs(1),
            "cut {cut}: away for {away:?}"
        );
    }
    assert_eq!(replica.node.full_syncs(), 1);
    replica.stop().await;
    master.stop().await;
}

/// The part a process plays in [`a_full_sync_needs_little_memory`]: `master`, or the address of
/// the master for a replica.
#[cfg(not(target_env = "msvc"))]
const MEMORY_PART: &str = "RATIONS_FULL_SYNC_MEMORY_PART";

/// Bytes this process has allocated and not freed.
#[cfg(not(target_env = "msvc"))]
fn live_bytes() -> u64 {
    tikv_jemalloc_ctl::epoch::advance().unwrap();
    tikv_jemalloc_ctl::stats::allocated::read().unwrap() as u64
}

/// Reads [`live_bytes`] all the time until it is asked for the most there were.
#[cfg(not(target_env = "msvc"))]
struct Peak {
    stop: Arc<AtomicBool>,
    thread: std::thread::JoinHandle<u64>,
}

#[cfg(not(target_env = "msvc"))]
impl Peak {
    fn start() -> Peak {
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = Arc::clone(&stop);
        let thread = std::thread::spawn(move || {
            let mut peak = live_bytes();
            while !stopped.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_micros(200));
                peak = peak.max(live_bytes());
            }
            peak
        });
        Peak { stop, thread }
    }

    fn stop(self) -> u64 {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.join().unwrap()
    }
}

/// Plays `part`, and prints what the data takes and the most the process had while it was sent.
#[cfg(not(target_env = "msvc"))]
async fn play(part: &str) {
    const RECORDS: usize = 200_000;
    let empty = live_bytes();
    // The log is not data, so it is kept small.
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(16).unwrap(),
        ..db_config(1 << 20)
    });
    let (held, peak);
    // Serves until the end of this function.
    let server;
    if part == "master" {
        let schema = schema().text("brand").numeric("stock");
        let items = db.create_collection("items", schema).unwrap();
        for i in 0..RECORDS {
            let mix = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            let values = [
                ("color", COLORS[(mix % 3) as usize].to_owned()),
                ("brand", format!("brand{}", mix % 5000)),
                ("price", (mix % 100_000).to_string()),
                ("stock", (mix % 1000).to_string()),
                ("name", format!("item {i} {mix:x}")),
                ("sku", format!("sku-{i}")),
                ("city", format!("city{}", mix % 800)),
                ("note", format!("{:x}", mix >> 40)),
            ];
            let fields = values.each_ref().map(|(name, v)| (*name, v.as_bytes()));
            items.insert(&format!("key{i}"), &fields).unwrap();
        }
        held = live_bytes() - empty;
        let sampler = Peak::start();
        server = start(Node::new(db, "master")).await;
        println!("address={}", server.addr);
        let mut admin = server.admin().await;
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let request = pb::ClusterStatusRequest::default();
            let status = admin.cluster_status(request).await.unwrap().into_inner();
            let replicas = &status.partitions[0].replicas;
            let lsn = status.partitions[0].master_lsn;
            if replicas.iter().filter(|r| r.lsn == lsn).count() == 2 {
                break;
            }
            assert!(Instant::now() < deadline, "{status:?}");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        peak = sampler.stop() - empty;
    } else {
        let sampler = Peak::start();
        let name = format!("replica-{}", std::process::id());
        server = start(Node::replica(db, name, part)).await;
        let deadline = Instant::now() + Duration::from_secs(120);
        while !server.node.is_synced() {
            assert!(Instant::now() < deadline, "no full sync");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(server.node.full_syncs(), 1);
        let items = server.node.database().collection("items").unwrap();
        assert_eq!(items.len(), RECORDS);
        peak = sampler.stop() - empty;
        held = live_bytes() - empty;
    }
    println!("held={held}\npeak={peak}");
    // The others still need this process: a replica whose master has gone is not in sync, and the
    // master waits for the reports of both. The test closes the pipe when it has every number.
    tokio::task::spawn_blocking(|| std::io::copy(&mut std::io::stdin(), &mut std::io::sink()))
        .await
        .unwrap()
        .unwrap();
}

/// A master and two replicas, each in a process of its own, so that each counts only its memory:
/// this test starts itself three times.
#[cfg(not(target_env = "msvc"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_sync_needs_little_memory() {
    use std::io::{BufRead, BufReader};
    use std::process::{Child, ChildStdout, Command, Stdio};

    if let Ok(part) = std::env::var(MEMORY_PART) {
        play(&part).await;
        return;
    }
    let process = |part: &str| {
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "a_full_sync_needs_little_memory", "--nocapture"])
            .env(MEMORY_PART, part)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap()
    };
    /// The next value of `name` the process prints.
    fn value(out: &mut impl BufRead, name: &str) -> String {
        for line in out.lines() {
            // The harness may write the name of the test in front of it.
            if let Some((_, value)) = line.unwrap().split_once(&format!("{name}=")) {
                return value.to_owned();
            }
        }
        panic!("the process ended without {name}");
    }
    let output = |child: &mut Child| -> BufReader<ChildStdout> {
        BufReader::new(child.stdout.take().unwrap())
    };
    let mut master = process("master");
    let mut master_out = output(&mut master);
    let address = value(&mut master_out, "address");
    let replicas = [process(&address), process(&address)];
    let mut parts = vec![("master", master, master_out)];
    for mut replica in replicas {
        let out = output(&mut replica);
        parts.push(("replica", replica, out));
    }
    let mut measured = Vec::new();
    for (what, _, out) in &mut parts {
        let held: u64 = value(out, "held").parse().unwrap();
        let peak: u64 = value(out, "peak").parse().unwrap();
        println!("{what}: {held} bytes of data, at most {peak}");
        measured.push((*what, held, peak));
    }
    for (what, child, out) in &mut parts {
        // Lets it end.
        drop(child.stdin.take());
        // Reads to the end, so the harness can still write.
        std::io::copy(out, &mut std::io::sink()).unwrap();
        assert!(child.wait().unwrap().success(), "{what}");
    }
    for (what, held, peak) in measured {
        assert!(peak < held + held / 4, "{what}: peak {peak} of {held}");
    }
}

/// A replica that was away while expiry times were moved reads the log after the first times.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_follows_a_moved_expiry() {
    let clock = Arc::new(ManualClock::new(UNIX_EPOCH + HOUR));
    let config = || Config {
        clock: clock.clone(),
        ..db_config(BIG_BUFFER)
    };
    let master = start(Node::new(Database::new(config()), "master")).await;
    let mut replica = start(Node::replica(
        Database::new(config()),
        "replica",
        master.addr.to_string(),
    ))
    .await;
    let fields: [(&str, &[u8]); 2] = [("color", b"red"), ("price", b"1")];
    let source = master
        .node
        .database()
        .create_collection("a", schema())
        .unwrap();
    for key in ["k0", "k1", "k2", "k3"] {
        source.insert(key, &fields).unwrap();
    }
    wait_caught_up(&master, &replica).await;

    let follower = replica.follower.take().unwrap();
    follower.abort();
    let _ = follower.await;
    let second = Duration::from_secs(1);
    for key in ["k0", "k1", "k2", "k3"] {
        assert!(source.expire(key, second));
    }
    assert!(source.expire("k0", 13 * second));
    assert!(source.persist("k1"));
    // Its time passes, then it is written anew, without one.
    source.set_fields("k2", &[("color", b"blue")]).unwrap();
    clock.advance(second);
    source.set_fields("k2", &[("color", b"green")]).unwrap();
    assert_eq!(state_of(master.node.database()).len(), 3);

    replica.follower = Some(tokio::spawn(follow_master(Arc::clone(&replica.node))));
    wait_caught_up(&master, &replica).await;
    assert_same(&master, &replica);
    let copy = replica.node.database().collection("a").unwrap();
    for (key, left) in [
        ("k0", Some(Some(12 * second))),
        ("k1", Some(None)),
        ("k2", Some(None)),
        ("k3", None),
    ] {
        assert_eq!((source.ttl(key), copy.ttl(key)), (left, left), "{key}");
    }
    replica.stop().await;
    master.stop().await;
}

/// The change that keeps the record is many messages behind the one that has it expire, and the
/// master's clock is past the expiry all the while.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_far_behind_is_told_the_clock_after_the_entries() {
    let clock = Arc::new(ManualClock::new(UNIX_EPOCH + HOUR));
    let config = || Config {
        clock: clock.clone(),
        ..db_config(BIG_BUFFER)
    };
    let master = start(Node::new(Database::new(config()), "master")).await;
    let node = Node::replica(Database::new(config()), "replica", master.addr.to_string());
    let mut replica = start(node).await;
    let source = master.node.database();
    let source = source.create_collection("a", schema()).unwrap();
    source.insert("k", &[("color", b"red")]).unwrap();
    wait_caught_up(&master, &replica).await;
    let syncs = replica.node.full_syncs();

    let follower = replica.follower.take().unwrap();
    follower.abort();
    let _ = follower.await;
    let second = Duration::from_secs(1);
    assert!(source.expire("k", second));
    let value = [b'x'; 1024];
    for n in 0..24 << 10 {
        let key = format!("k{}", n % KEYS);
        source.insert(&key, &[("blob", &value)]).unwrap();
    }
    assert!(source.persist("k"));
    clock.advance(second);

    replica.follower = Some(tokio::spawn(follow_master(Arc::clone(&replica.node))));
    wait_caught_up(&master, &replica).await;
    let copy = replica.node.database().collection("a").unwrap();
    assert!(source.exists("k"));
    assert_eq!(copy.get("k"), source.get("k"));
    assert_eq!(copy.ttl("k"), Some(None));
    assert_same(&master, &replica);
    assert_eq!(replica.node.full_syncs(), syncs);
    replica.stop().await;
    master.stop().await;
}

/// Whether `db` still stores the record `key` of collection `a`, also if it is due.
fn stores(db: &Database, key: &str) -> bool {
    let mut snapshot = Vec::new();
    db.snapshot_to(&mut snapshot).unwrap();
    let long_ago = Arc::new(ManualClock::new(UNIX_EPOCH));
    let all = Database::new(Config {
        clock: long_ago,
        ..Config::default()
    });
    all.restore(&snapshot[..], &[]).unwrap();
    all.collection("a").unwrap().exists(key)
}

/// Collection `a` with four records that expire after 10 s.
fn expiring(db: &Database) -> rations::collection::Collection {
    let a = db.create_collection("a", schema()).unwrap();
    for key in ["extended", "persisted", "merged", "left"] {
        let ttl = Duration::from_secs(10);
        a.insert_with_ttl(key, &[("color", b"red")], ttl).unwrap();
    }
    a
}

/// Extends all but one of them.
fn extend(a: &rations::collection::Collection) {
    assert!(a.expire("extended", 100 * HOUR));
    a.set_fields("merged", &[("price", b"1")]).unwrap();
    assert!(a.expire("merged", 100 * HOUR));
    assert!(a.persist("persisted"));
}

/// The replica looks at its data only an hour after the first expiry times by its own clock, once
/// after a full sync and once after a restart from its snapshot, and gets the changes after that.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_that_loads_late_keeps_what_was_extended() {
    for restart in [false, true] {
        let clock = Arc::new(ManualClock::new(UNIX_EPOCH + HOUR));
        let late = Arc::new(ManualClock::new(UNIX_EPOCH + HOUR));
        let db = Database::new(Config {
            clock: clock.clone(),
            ..db_config(BIG_BUFFER)
        });
        let source = expiring(&db);
        // Nobody can start from the first entry any more.
        db.reset_log(db.latest_lsn());
        let master = start(Node::new(db, "master")).await;

        let dir = std::env::temp_dir().join(format!("rations-late-load-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let replica = || {
            let history = rations_server::History::default();
            let db = Database::open(Config {
                clock: late.clone(),
                snapshot_dir: restart.then(|| dir.clone()),
                snapshot_interval: None,
                snapshot_tag: Some(history.tag()),
                keep_due: true,
                ..db_config(BIG_BUFFER)
            });
            let node = Node::replica(db.unwrap(), "replica", master.addr.to_string());
            start(node.with_history(history))
        };
        if restart {
            let first = replica().await;
            wait_caught_up(&master, &first).await;
            first.node.database().close();
            first.stop().await;
        }
        late.advance(HOUR);
        let replica = if restart {
            extend(&source);
            replica().await
        } else {
            let replica = replica().await;
            wait_caught_up(&master, &replica).await;
            extend(&source);
            replica
        };
        wait_caught_up(&master, &replica).await;
        assert_eq!(replica.node.full_syncs(), u64::from(!restart));
        let copy = replica.node.database().collection("a").unwrap();
        assert_eq!(copy.len(), 3, "restart: {restart}");
        for key in ["extended", "persisted", "merged"] {
            assert_eq!(copy.get(key), source.get(key), "{key}, restart: {restart}");
        }

        // The last one is hidden, and goes when the master's clock says so.
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(!copy.exists("left") && stores(replica.node.database(), "left"));
        clock.advance(Duration::from_secs(10));
        wait_until("the due record is removed", || {
            !stores(replica.node.database(), "left")
        })
        .await;
        assert_eq!(copy.len(), 3);
        replica.stop().await;
        master.stop().await;
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// The replica has removed a record that its master still has, as by the clock of the master before
/// that was ahead. When the master changes it, the replica gets it with a full sync, and never shows a
/// part of it, whichever change it is.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_that_lacks_a_changed_record_gets_a_full_sync() {
    type Change = fn(&rations::collection::Collection);
    let changes: [Change; 4] = [
        |a| a.set_fields("k", &[("price", b"1")]).unwrap(),
        |a| assert_eq!(a.remove_fields("k", &["price"]), 1),
        |a| assert!(a.expire("k", HOUR)),
        |a| assert!(a.persist("k")),
    ];
    for change in changes {
        let master = start_master(BIG_BUFFER).await;
        let source = master.node.database();
        let source = source.create_collection("a", schema()).unwrap();
        let fields: [(&str, &[u8]); 2] = [("color", b"red"), ("price", b"2")];
        source.insert_with_ttl("k", &fields, 2 * HOUR).unwrap();
        source.insert("other", &fields).unwrap();
        let replica = start_replica("replica", master.addr).await;
        wait_caught_up(&master, &replica).await;
        assert_eq!(replica.node.full_syncs(), 0);
        let copy = replica.node.database().collection("a").unwrap();
        assert!(copy.delete("k"));

        // Nothing is wrong as long as the master does not change it.
        source.insert("another", &fields).unwrap();
        wait_caught_up(&master, &replica).await;
        assert_eq!(replica.node.full_syncs(), 0);

        change(&source);
        let want = source.get("k");
        wait_until("the replica to have the record", || {
            let copy = replica.node.database().collection("a");
            let found = copy.ok().and_then(|a| a.get("k"));
            assert!(found.is_none() || found == want, "a part: {found:?}");
            found.is_some()
        })
        .await;
        wait_caught_up(&master, &replica).await;
        assert_eq!(replica.node.full_syncs(), 1);
        assert_same(&master, &replica);
        source.set_fields("k", &[("color", b"blue")]).unwrap();
        wait_caught_up(&master, &replica).await;
        assert_eq!(replica.node.full_syncs(), 1);
        assert_same(&master, &replica);
        replica.stop().await;
        master.stop().await;
    }
}

/// Such a master logs a merge into a new record as one into the old record: with what is due
/// kept, the new one would get the old fields and the old expiry.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_of_an_older_master_goes_by_its_own_clock() {
    let clock = Arc::new(ManualClock::new(UNIX_EPOCH + HOUR));
    let config = || Config {
        clock: clock.clone(),
        ..db_config(BIG_BUFFER)
    };
    let master = start(Node::new(Database::new(config()), "master")).await;
    let source = expiring(master.node.database());
    let (relay, addr) = Relay::start(master.addr, &[Fault::OldVersion]).await;
    relay.begin.add_permits(1);
    let node = Node::replica(Database::new(config()), "replica", addr.to_string());
    let replica = start(node).await;
    wait_caught_up(&master, &replica).await;

    clock.advance(Duration::from_secs(10));
    source.set_fields("merged", &[("price", b"1")]).unwrap();
    wait_caught_up(&master, &replica).await;
    let copy = replica.node.database().collection("a").unwrap();
    assert_eq!(source.get("merged").unwrap().len(), 1);
    assert_eq!(copy.get("merged"), source.get("merged"));
    assert_eq!(copy.ttl("merged"), Some(None));
    wait_until("the due records are removed", || {
        !stores(replica.node.database(), "left")
    })
    .await;
    replica.stop().await;
    master.stop().await;
}

/// While the master writes nothing and while it writes all the time, its clock arrives, never
/// ahead of the time.
#[tokio::test(flavor = "multi_thread")]
async fn a_master_tells_its_clock() {
    let master = start_master(BIG_BUFFER).await;
    let a = master
        .node
        .database()
        .create_collection("a", schema())
        .unwrap();
    let mut client = ReplicationClient::connect(format!("http://{}", master.addr))
        .await
        .unwrap();
    for busy in [false, true] {
        let request = pb::ReplicationRequest {
            from_lsn: 1,
            ..Default::default()
        };
        let mut stream = client.stream(request).await.unwrap().into_inner();
        let mut told = Vec::new();
        while told.len() < 5 {
            if busy {
                a.insert("k", &[("price", b"1")]).unwrap();
            }
            let message = stream.message().await.unwrap().unwrap();
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
            assert!((1..=now.as_millis() as u64).contains(&message.clock_ms));
            if message.clock_ms > 1 && told.last() != Some(&message.clock_ms) {
                told.push(message.clock_ms);
            }
        }
        assert!(told.is_sorted(), "{told:?}");
    }
    drop(client);
    master.stop().await;
}

/// A log entry can be larger than any request: a write of a hash that no index holds logs all of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_takes_an_entry_larger_than_a_request() {
    let master = start_master(256 << 20).await;
    let db = master.node.database();
    let a = db.create_collection("a", schema()).unwrap();
    let value = vec![b'x'; 65 << 20];
    a.insert("k0", &[("blob", &value)]).unwrap();
    let replica = start_replica("replica", master.addr).await;
    wait_caught_up(&master, &replica).await;
    assert_eq!(replica.node.full_syncs(), 0);
    assert_same(&master, &replica);
    replica.stop().await;
    master.stop().await;
}

/// Entries that each nearly fill a request follow each other on one stream, and the clock goes on
/// behind them; a replica that comes later gets the same records by a full sync.
#[tokio::test(flavor = "multi_thread")]
async fn large_entries_in_a_row_arrive_and_the_clock_after_them() {
    let master = start_master(512 << 20).await;
    let db = master.node.database();
    let a = db.create_collection("a", schema()).unwrap();
    let value = vec![b'x'; (64 << 20) - 1];
    let ttl = Duration::from_millis(500);
    a.insert_with_ttl("left", &[("color", b"red")], ttl)
        .unwrap();
    // Writing one of these can take longer than `ttl`: it must not be due before it is persisted.
    let large = ["k0", "k1", "k2"];
    for key in large {
        a.insert_with_ttl(key, &[("blob", &value)], Duration::from_secs(3600))
            .unwrap();
        assert!(a.persist(key));
    }
    let replica = start_replica("replica", master.addr).await;
    wait_caught_up(&master, &replica).await;
    assert_eq!(replica.node.full_syncs(), 0);
    assert_same(&master, &replica);
    let persisted = |pod: &Running| {
        let records = pod.node.database().collection("a").unwrap();
        for key in large {
            assert_eq!(records.ttl(key), Some(None), "{key}");
        }
    };
    persisted(&replica);
    wait_until("the due record is removed", || {
        let shown = replica.node.database().collection("a").unwrap();
        shown.len() == 3 && !stores(replica.node.database(), "left")
    })
    .await;
    replica.stop().await;

    db.reset_log(db.latest_lsn());
    let replica = start_replica("later", master.addr).await;
    wait_caught_up(&master, &replica).await;
    assert_eq!(replica.node.full_syncs(), 1);
    assert_same(&master, &replica);
    persisted(&replica);
    replica.stop().await;
    master.stop().await;
}

// ------------------------------------------------------------------ an analyzer that is missing

/// Creates an index with the analyzer `chinese` on `pod`, over no key there is.
async fn create_chinese_index(pod: &Running) {
    create_analyzed_index(pod, "chinese").await;
}

/// Creates the index `shop` with `analyzer` on `pod`.
async fn create_analyzed_index(pod: &Running, analyzer: &str) {
    let mut client = RationsClient::connect(format!("http://{}", pod.addr))
        .await
        .unwrap();
    let field = pb::IndexField {
        name: "t".to_owned(),
        r#type: pb::IndexFieldType::Text.into(),
        analyzer: Some(analyzer.to_owned()),
        ..Default::default()
    };
    let index = pb::CreateIndexRequest {
        name: "shop".to_owned(),
        prefixes: vec!["shop:".to_owned()],
        fields: vec![field],
        ..Default::default()
    };
    client.create_index(index).await.unwrap();
}

/// A replica whose build has no Cargo feature.
async fn start_replica_without_features(master: SocketAddr) -> Running {
    let db = Database::new(Config {
        features: Features::none(),
        ..db_config(BIG_BUFFER)
    });
    start(Node::replica(db, "without", master.to_string())).await
}

/// Waits until `replica` has said that the index `shop` needs `chinese`; it is not ready then.
async fn wait_refused(replica: &Running) {
    wait_refused_for(replica, &["\"shop\"", "\"chinese\"", "not in this build"]).await;
}

/// Waits until `replica` has refused what its master has and says so with `parts`.
async fn wait_refused_for(replica: &Running, parts: &[&str]) {
    wait_until("the replica refused nothing", || {
        !replica.node.replication_note().is_empty()
    })
    .await;
    let note = replica.node.replication_note();
    for part in parts {
        assert!(note.contains(part), "{part} is not in: {note}");
    }
    wait_health(replica.addr, "", NOT_SERVING).await;
    assert!(!replica.node.is_synced() && !replica.node.is_eligible());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_without_the_analyzer_does_not_take_the_copy() {
    // The buffer has rolled over, so a new replica gets a copy.
    let master = start_master(4096).await;
    create_collections(master.node.database());
    create_chinese_index(&master).await;
    workload(master.node.database(), &mut Rng(7), 1500);
    assert!(master.node.database().log_from(1).is_none());

    let without = start_replica_without_features(master.addr).await;
    wait_refused(&without).await;
    // Time for more tries.
    tokio::time::sleep(Duration::from_millis(500)).await;
    wait_refused(&without).await;
    assert_eq!(without.node.full_syncs(), 0);
    let db = without.node.database();
    wait_until("the refused copy is still there", || {
        db.list_collections().is_empty()
    })
    .await;

    let with = start_replica("with", master.addr).await;
    wait_caught_up(&master, &with).await;
    wait_health(with.addr, "", SERVING).await;
    assert_eq!(with.node.replication_note(), "");
    for pod in [with, without, master] {
        pod.stop().await;
    }
}

/// A pod that finds its dictionaries in `dictionary_dir`.
fn with_dictionaries(dictionary_dir: Option<PathBuf>, log_buffer_bytes: usize) -> Database {
    Database::new(Config {
        dictionary_dir,
        ..db_config(log_buffer_bytes)
    })
}

/// How many documents of the index `shop` hold `query`.
async fn total_in_shop(pod: &Running, query: &str) -> Result<u64, Status> {
    let mut client = RationsClient::connect(format!("http://{}", pod.addr))
        .await
        .unwrap();
    let request = pb::SearchRequest {
        index: "shop".to_owned(),
        query: query.to_owned(),
        ..Default::default()
    };
    Ok(client.search(request).await?.into_inner().total)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_without_the_dictionary_does_not_take_the_copy() {
    let there = tokio::task::spawn_blocking(dictionaries).await.unwrap();
    // The buffer has rolled over, so a new replica gets a copy.
    let db = with_dictionaries(Some(there.clone()), 4096);
    let master = start(Node::new(db, "master")).await;
    create_collections(master.node.database());
    let mut client = RationsClient::connect(format!("http://{}", master.addr))
        .await
        .unwrap();
    client
        .hash_set(pb::HashSetRequest {
            key: "shop:1".to_owned(),
            fields: vec![pb::Field {
                name: "t".to_owned(),
                value: "東京都に住んでいます".into(),
            }],
        })
        .await
        .unwrap();
    create_analyzed_index(&master, "japanese").await;
    workload(master.node.database(), &mut Rng(7), 1500);
    assert!(master.node.database().log_from(1).is_none());
    assert_eq!(total_in_shop(&master, "東京").await.unwrap(), 1);

    // Without a directory, and with one that lacks the folder.
    let empty = PathBuf::from("/no/dictionaries");
    for (dir, why) in [
        (None, "--dictionary-dir"),
        (Some(empty), "/no/dictionaries/lindera-ipadic"),
    ] {
        let db = with_dictionaries(dir, BIG_BUFFER);
        let without = start(Node::replica(db, "without", master.addr.to_string())).await;
        let parts = ["\"shop\"", "\"japanese\"", why];
        wait_refused_for(&without, &parts).await;
        // Time for more tries.
        tokio::time::sleep(Duration::from_millis(500)).await;
        wait_refused_for(&without, &parts).await;
        assert_eq!(without.node.full_syncs(), 0);
        let db = without.node.database();
        wait_until("the refused copy is still there", || {
            db.list_collections().is_empty()
        })
        .await;
        without.stop().await;
    }

    let db = with_dictionaries(Some(there), BIG_BUFFER);
    let with = start(Node::replica(db, "with", master.addr.to_string())).await;
    wait_caught_up(&master, &with).await;
    wait_health(with.addr, "", SERVING).await;
    assert_eq!(with.node.replication_note(), "");
    for pod in [with, master] {
        pod.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_without_the_analyzer_stops_at_the_new_index() {
    let master = start_master(BIG_BUFFER).await;
    create_collections(master.node.database());
    workload(master.node.database(), &mut Rng(7), 300);
    let without = start_replica_without_features(master.addr).await;
    let with = start_replica("with", master.addr).await;
    for replica in [&with, &without] {
        wait_caught_up(&master, replica).await;
        wait_health(replica.addr, "", SERVING).await;
    }
    let before = state_of(without.node.database());

    create_chinese_index(&master).await;
    workload(master.node.database(), &mut Rng(8), 50);
    wait_refused(&without).await;
    let stopped_at = without.node.applied_lsn();
    wait_caught_up(&master, &with).await;
    wait_health(with.addr, "", SERVING).await;

    // It tries again and stays where it is, with what it had: nothing after the index is applied, and
    // no copy is asked for.
    tokio::time::sleep(Duration::from_millis(500)).await;
    wait_refused(&without).await;
    assert_eq!(without.node.applied_lsn(), stopped_at);
    assert_eq!(without.node.full_syncs(), 0);
    let after = state_of(without.node.database());
    assert!(before
        .iter()
        .all(|(name, held)| after.get(name) == Some(held)));
    assert!(without.node.database().collection("shop").is_err());
    for pod in [with, without, master] {
        pod.stop().await;
    }
}

/// Records of [`under_writes`] at first.
const RECORDS: usize = 2000;

/// The fields of the records of [`under_writes`]: a snapshot of [`RECORDS`] of them takes 10 MB.
fn large(n: usize) -> [(&'static str, Vec<u8>); 2] {
    [
        ("price", n.to_string().into_bytes()),
        ("v", vec![b'v'; 5000]),
    ]
}

fn borrowed<'a>(fields: &'a [(&'static str, Vec<u8>)]) -> Vec<(&'a str, &'a [u8])> {
    fields.iter().map(|(n, v)| (*n, v.as_slice())).collect()
}

/// A master with [`RECORDS`] large records in 64 shards, which a replica can only get by a full sync.
async fn large_master(log_buffer_bytes: usize) -> Running {
    master_of(RECORDS, log_buffer_bytes).await
}

/// [`large_master`] with `records` records.
async fn master_of(records: usize, log_buffer_bytes: usize) -> Running {
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(64).unwrap(),
        ..db_config(log_buffer_bytes)
    });
    let items = db.create_collection("items", schema()).unwrap();
    for i in 0..records {
        items
            .insert(&format!("k{i}"), &borrowed(&large(i)))
            .unwrap();
    }
    db.reset_log(db.latest_lsn());
    start(Node::new(db, "master")).await
}

/// Changes, deletes, expires and creates records at a steady rate until `stop`.
fn write_steadily(db: &Database, seed: u64, stop: &AtomicBool) {
    let items = db.collection("items").unwrap();
    let mut rng = Rng(seed);
    while !stop.load(Ordering::Acquire) {
        for _ in 0..5 {
            let n = usize::try_from(rng.next() % 1_000_000).unwrap();
            // A quarter of the keys is new at first.
            let key = format!("k{}", n % (RECORDS + RECORDS / 3));
            let fields = [
                ("price", n.to_string().into_bytes()),
                ("w", vec![b'w'; 500]),
            ];
            let fields = borrowed(&fields);
            match rng.below(10) {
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

/// Per key the fields, in name order, and whether the record expires.
type Items = BTreeMap<String, (Vec<(String, Vec<u8>)>, bool)>;

/// The records of `items` in `db`.
fn items_of(db: &Database) -> Items {
    let items = db.collection("items").unwrap();
    let keys = (0..2 * RECORDS).map(|i| format!("k{i}"));
    keys.filter_map(|key| {
        let fields = items.get(&key)?;
        let mut fields: Vec<_> = fields
            .into_iter()
            .map(|(n, v)| (n.to_string(), v))
            .collect();
        fields.sort();
        let expires = items.ttl(&key).flatten().is_some();
        Some((key, (fields, expires)))
    })
    .collect()
}

/// Has `count` replicas get their first full sync through a slow relay, under writes that roll
/// the log over again and again meanwhile.
async fn under_writes(count: usize) {
    let master = large_master(512 << 10).await;
    let (relay, addr) = Relay::start(master.addr, &vec![Fault::Slow; count]).await;
    relay.begin.add_permits(PERMITS);
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (1..=2)
        .map(|seed| {
            let (node, stop) = (Arc::clone(&master.node), Arc::clone(&stop));
            std::thread::spawn(move || write_steadily(node.database(), seed, &stop))
        })
        .collect();
    let mut replicas = Vec::new();
    for i in 0..count {
        replicas.push(start_replica(&format!("replica{i}"), addr).await);
    }

    // Counts how often everything the log held was dropped from it.
    let db = master.node.database();
    let (mut rolled, mut mark) = (0, db.latest_lsn() + 1);
    let deadline = Instant::now() + Duration::from_secs(60);
    while !replicas.iter().all(|replica| replica.node.is_synced()) {
        assert!(Instant::now() < deadline, "no full sync, {rolled} rolls");
        if db.log_range(mark, 0).is_none() {
            rolled += 1;
            mark = db.latest_lsn() + 1;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    println!("the log rolled over {rolled} times");
    assert!(rolled >= 3, "the log rolled over {rolled} times");
    // They follow on while the writes do.
    let reached = db.latest_lsn();
    for replica in &replicas {
        wait_until("the replica follows", || {
            replica.node.applied_lsn() > reached
        })
        .await;
    }
    assert!(writers.iter().all(|writer| !writer.is_finished()));
    stop.store(true, Ordering::Release);
    for writer in writers {
        writer.join().unwrap();
    }

    for replica in &replicas {
        wait_caught_up(&master, replica).await;
        assert_eq!(replica.node.full_syncs(), 1);
    }
    assert_eq!(PERMITS - relay.begin.available_permits(), count, "streams");
    // What is to expire has, so both are read in the same state.
    tokio::time::sleep(Duration::from_millis(600)).await;
    let expected = items_of(db);
    assert!(expected.len() > RECORDS / 4, "{}", expected.len());
    for replica in &replicas {
        assert!(items_of(replica.node.database()) == expected, "they differ");
    }
    for replica in replicas {
        replica.stop().await;
    }
    master.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_sync_converges_under_sustained_writes() {
    under_writes(1).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_replicas_converge_at_once_under_sustained_writes() {
    under_writes(2).await;
}

/// Changes, deletes and creates records in shards that were sent and in some that were not.
fn write_everywhere(db: &Database) {
    let items = db.collection("items").unwrap();
    for i in 0..300 {
        items.delete(&format!("k{}", 3 * i));
        items
            .set_fields(&format!("k{}", 3 * i + 1), &[("price", b"7")])
            .unwrap();
        items
            .insert(&format!("k{}", RECORDS + i), &borrowed(&large(i)))
            .unwrap();
    }
}

/// A replica of an older version does not say that it takes entries between the shards, and
/// fails if it gets one there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_older_replica_gets_the_entries_after_the_snapshot() {
    let master = large_master(BIG_BUFFER).await;
    let db = master.node.database();
    let first = db.latest_lsn() + 1;
    let mut client = ReplicationClient::connect(format!("http://{}", master.addr))
        .await
        .unwrap();
    let request = pb::ReplicationRequest {
        full_sync: true,
        ..Default::default()
    };
    let mut stream = client.stream(request).await.unwrap().into_inner();
    let (mut bytes, mut entries, mut end) = (Vec::new(), Vec::new(), None);
    while end.is_none_or(|tail: u64| (entries.len() as u64) < tail) {
        match stream.next().await.unwrap().unwrap().message {
            Some(Message::SnapshotChunk(chunk)) => {
                if bytes.is_empty() {
                    write_everywhere(db);
                }
                bytes.extend(chunk.data);
            }
            Some(Message::SnapshotEnd(sent)) => end = Some(sent.tail_entries),
            Some(Message::Entries(batch)) => {
                assert!(end.is_some(), "entries in the middle of the snapshot");
                let batch = batch.entries.iter().map(|e| LogEntry::decode(e).unwrap());
                entries.extend(batch);
            }
            None => {}
        }
    }
    assert_eq!(end, Some(900));
    let lsns = entries.iter().map(|entry| entry.lsn);
    assert!(lsns.eq(first..=db.latest_lsn()));
    let replica = Database::new(Config::default());
    replica.restore(bytes.as_slice(), &entries).unwrap();
    assert!(items_of(&replica) == items_of(db), "they differ");
    drop(stream);
    master.stop().await;
}

/// An older master does not know what the replica asks for: every entry comes after the snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replica_that_takes_entries_between_shards_follows_an_older_master() {
    let master = large_master(BIG_BUFFER).await;
    let db = master.node.database();
    let (relay, addr) = Relay::start(master.addr, &[Fault::OldVersion]).await;
    relay.begin.add_permits(PERMITS);
    let replica = start_replica("replica", addr).await;
    // The relay holds the snapshot back in the middle.
    wait_until("some shards are loaded", || {
        let items = replica.node.database().collection("items");
        items.is_ok_and(|items| !items.is_empty())
    })
    .await;
    assert!(!replica.node.is_synced());
    write_everywhere(db);
    relay.go_on.add_permits(1);
    wait_caught_up(&master, &replica).await;
    write_everywhere(db);
    wait_caught_up(&master, &replica).await;
    assert_eq!(replica.node.full_syncs(), 1);
    assert!(items_of(replica.node.database()) == items_of(db));
    replica.stop().await;
    master.stop().await;
}

/// A stream that ends right after the entries between two shards leaves nothing behind, and the next
/// full sync begins anew, all while the writes go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_right_after_entries_between_shards_leaves_the_replica_empty() {
    let master = large_master(BIG_BUFFER).await;
    let faults = [Fault::CutAfterEntries, Fault::CutAfterEntries, Fault::Slow];
    let (relay, addr) = Relay::start(master.addr, &faults).await;
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (node, stop) = (Arc::clone(&master.node), Arc::clone(&stop));
        std::thread::spawn(move || write_steadily(node.database(), 7, &stop))
    };
    let replica = start_replica("replica", addr).await;
    let node = Arc::clone(&replica.node);
    for cut in 0..2 {
        relay.begin.add_permits(1);
        wait_until("a collection has begun to arrive", || {
            !node.database().list_collections().is_empty()
        })
        .await;
        assert!(!node.is_synced() && !node.is_eligible(), "cut {cut}");
        relay.go_on.add_permits(1);
        wait_until("what was loaded is dropped", || {
            node.database().list_collections().is_empty()
        })
        .await;
        assert_eq!((node.applied_lsn(), node.full_syncs()), (0, 0), "cut {cut}");
        assert!(!node.is_synced() && !node.is_eligible(), "cut {cut}");
    }
    relay.begin.add_permits(1);
    wait_until("the uncut full sync", || node.is_synced()).await;
    stop.store(true, Ordering::Release);
    writer.join().unwrap();
    wait_caught_up(&master, &replica).await;
    assert_eq!(node.full_syncs(), 1);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(items_of(node.database()) == items_of(master.node.database()));
    replica.stop().await;
    master.stop().await;
}

/// The replica takes nothing for so long that the log rolls over within one shard: it must not get
/// what follows the gap, but starts again and gets everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_log_that_rolls_over_within_one_shard_starts_the_full_sync_again() {
    const LARGE: usize = 5000;
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(16).unwrap(),
        ..db_config(512 << 10)
    });
    let items = db.create_collection("items", schema()).unwrap();
    for i in 0..LARGE {
        items
            .insert(&format!("k{i}"), &borrowed(&large(i)))
            .unwrap();
    }
    db.reset_log(db.latest_lsn());
    let master = start(Node::new(db, "master")).await;
    let db = master.node.database();
    let (relay, addr) = Relay::start(master.addr, &[]).await;
    let replica = start_replica("replica", addr).await;
    let node = Arc::clone(&replica.node);
    let some_loaded = || {
        let items = node.database().collection("items");
        items.is_ok_and(|items| !items.is_empty())
    };

    relay.begin.add_permits(1);
    // The relay holds the snapshot back in the middle, and with it the master.
    wait_until("some shards are loaded", some_loaded).await;
    let first = db.latest_lsn() + 1;
    for i in 0..LARGE {
        let key = format!("k{i}");
        if i % 5 == 0 {
            items.delete(&key);
        } else {
            let value = vec![b'w'; 500];
            items.set_fields(&key, &[("w", &value)]).unwrap();
        }
    }
    assert!(db.log_range(first, 0).is_none(), "the log rolled over");
    relay.go_on.add_permits(1);
    wait_until("what was loaded is dropped", || {
        node.database().list_collections().is_empty()
    })
    .await;
    assert_eq!((node.applied_lsn(), node.full_syncs()), (0, 0));
    assert!(!node.is_synced() && !node.is_eligible());

    // The next one is held back too, but the log keeps what is written.
    relay.begin.add_permits(1);
    wait_until("some shards are loaded again", some_loaded).await;
    let first = db.latest_lsn() + 1;
    for i in 0..200 {
        items.delete(&format!("k{}", 7 * i));
        items
            .insert(&format!("new{i}"), &[("price", b"1")])
            .unwrap();
    }
    assert!(db.log_range(first, 0).is_some());
    relay.go_on.add_permits(1);
    wait_caught_up(&master, &replica).await;
    assert_eq!(node.full_syncs(), 1);
    let copy = node.database().collection("items").unwrap();
    assert_eq!(copy.len(), items.len());
    let new = (0..200).map(|i| format!("new{i}"));
    for key in (0..LARGE).map(|i| format!("k{i}")).chain(new) {
        assert_eq!(copy.get(&key), items.get(&key), "{key}");
    }
    replica.stop().await;
    master.stop().await;
}

/// No index is there when the full sync begins: it arrives as an entry between two shards. The replica
/// drops what it has loaded there and then, says why, and never serves any of it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_without_the_analyzer_stops_at_an_index_between_the_shards() {
    // So many that most shards are still to be read when the relay holds the snapshot back.
    let master = master_of(3 * RECORDS, BIG_BUFFER).await;
    let faults = [Fault::CutAfterEntries, Fault::None];
    let (relay, addr) = Relay::start(master.addr, &faults).await;
    let without = start_replica_without_features(addr).await;
    let node = Arc::clone(&without.node);
    let some_loaded = || {
        let items = node.database().collection("items");
        items.is_ok_and(|items| !items.is_empty())
    };
    relay.begin.add_permits(1);
    // The relay holds the snapshot back in the middle, and with it the master.
    wait_until("some shards are loaded", some_loaded).await;
    create_chinese_index(&master).await;
    relay.go_on.add_permits(1);
    // The relay passes nothing on after the entries, so it is they that are refused.
    wait_until("what was loaded is dropped", || {
        node.database().list_collections().is_empty()
    })
    .await;
    assert_eq!((node.applied_lsn(), node.full_syncs()), (0, 0));
    assert!(!node.is_synced() && !node.is_eligible());
    wait_health(without.addr, "", NOT_SERVING).await;
    // The stream is still open: it was not a cut that dropped it.
    assert_eq!(node.replication_note(), "");

    // The next one is not cut: the index is in the snapshot now, and the reason arrives.
    relay.go_on.add_permits(2);
    relay.begin.add_permits(1);
    wait_until("the reason does not arrive", || {
        node.replication_note().contains("chinese")
    })
    .await;
    wait_refused(&without).await;
    assert!(node.database().list_collections().is_empty());
    assert_eq!((node.applied_lsn(), node.full_syncs()), (0, 0));
    without.stop().await;
    master.stop().await;
}
