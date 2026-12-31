//! The metrics of a node: what an exporter gets, what a real server sends to a collector, and that
//! a collector that is away holds up nothing.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant, UNIX_EPOCH};

use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::Temporality;
use parking_lot::Mutex;
use rations::db::{Config, Database};
use rations_server::metrics::Metrics;
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::replication_client::ReplicationClient;
use rations_server::{
    copy_slots, follow_master, hand_over, partition_of, pb, run_election, run_sink, serve,
    ElectionConfig, Holder, MemoryElector, MemoryProbe, MemorySlotStore, MemoryUsage, Node,
    Replaced, Router, RouterConfig, SinkConfig, SlotStore, SlotStoreError, SlotTable,
    SnapshotFailures, SLOTS,
};
use tokio::net::TcpListener;
use tonic::transport::Channel;
use tonic::Code;

mod support;

use support::{raw, typed, Pod};

const MIB: u64 = 1 << 20;
const LIMIT: Duration = Duration::from_secs(60);

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + LIMIT;
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ------------------------------------------------------------------ an exporter in memory

/// One number of an export; of a histogram, how many values it has.
#[derive(Clone, Debug)]
struct Point {
    name: String,
    attributes: BTreeMap<String, String>,
    value: f64,
}

/// Keeps the latest export.
#[derive(Clone, Default)]
struct Kept(Arc<Mutex<Vec<Point>>>);

impl PushMetricExporter for Kept {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        let mut points = Vec::new();
        for metric in metrics.scope_metrics().flat_map(|scope| scope.metrics()) {
            let mut keep = |attributes: Vec<&opentelemetry::KeyValue>, value: f64| {
                points.push(Point {
                    name: metric.name().to_owned(),
                    attributes: attributes
                        .into_iter()
                        .map(|kv| (kv.key.to_string(), kv.value.to_string()))
                        .collect(),
                    value,
                });
            };
            match metric.data() {
                AggregatedMetrics::F64(MetricData::Gauge(gauge)) => gauge
                    .data_points()
                    .for_each(|p| keep(p.attributes().collect(), p.value())),
                AggregatedMetrics::I64(MetricData::Sum(sum)) => sum
                    .data_points()
                    .for_each(|p| keep(p.attributes().collect(), p.value() as f64)),
                AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
                    .data_points()
                    .for_each(|p| keep(p.attributes().collect(), p.value() as f64)),
                AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
                    .data_points()
                    .for_each(|p| keep(p.attributes().collect(), p.count() as f64)),
                other => panic!("{}: {other:?}", metric.name()),
            }
        }
        *self.0.lock() = points;
        Ok(())
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        Ok(())
    }

    fn temporality(&self) -> Temporality {
        Temporality::Cumulative
    }
}

/// The metrics of a node, exported when the test asks.
struct Watched {
    metrics: Metrics,
    kept: Kept,
}

impl Watched {
    fn new(node: &Arc<Node>) -> Self {
        let kept = Kept::default();
        let metrics = Metrics::start(node, kept.clone(), Duration::from_secs(3600));
        Self { metrics, kept }
    }

    /// The points of `name` now.
    fn points(&self, name: &str) -> Vec<Point> {
        assert!(self.metrics.flush());
        let kept = self.kept.0.lock();
        kept.iter().filter(|p| p.name == name).cloned().collect()
    }

    /// The only number of `name` now; `None` if it is not reported.
    fn value(&self, name: &str) -> Option<f64> {
        let points = self.points(name);
        assert!(points.len() < 2, "{points:?}");
        points.first().map(|p| p.value)
    }

    /// The calls measured so far: method, status and error, and how many.
    fn calls(&self) -> BTreeMap<[String; 3], f64> {
        let points = self.points("rpc.server.call.duration");
        let of = |p: &Point, name: &str| p.attributes.get(name).cloned().unwrap_or_default();
        points
            .iter()
            .map(|p| {
                assert_eq!(of(p, "rpc.system.name"), "grpc");
                let names = ["rpc.method", "rpc.response.status_code", "error.type"];
                (names.map(|name| of(p, name)), p.value)
            })
            .collect()
    }
}

// ------------------------------------------------------------------ nodes

fn database() -> Database {
    Database::new(Config {
        log_enabled: true,
        log_buffer_bytes: MIB as usize,
        ..Config::default()
    })
}

/// Live bytes that the test sets.
#[derive(Clone, Debug)]
struct Gauge(Arc<AtomicU64>);

impl Gauge {
    fn new(live: u64) -> Self {
        Self(Arc::new(AtomicU64::new(live)))
    }
}

impl MemoryProbe for Gauge {
    fn usage(&self) -> MemoryUsage {
        MemoryUsage {
            live_bytes: self.0.load(Ordering::SeqCst),
            process_bytes: 700 * MIB,
            limit_bytes: 1001 * MIB,
        }
    }
}

/// Serves `node` with metrics on `listener`.
fn start(node: Node, listener: TcpListener) -> (Pod, Watched) {
    let grpc = listener.local_addr().unwrap();
    let node = Arc::new(node);
    let watched = Watched::new(&node);
    tokio::spawn(serve(Arc::clone(&node), listener, std::future::pending()));
    (Pod { node, grpc }, watched)
}

async fn bind() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

/// Two partitions of one pod each, with `live` bytes in use and a guard at 500 MiB.
async fn two_partitions(live: &Gauge) -> Vec<(Pod, Watched)> {
    let listeners = [bind().await, bind().await];
    let peers = listeners
        .each_ref()
        .map(|l| vec![l.local_addr().unwrap().to_string()]);
    let mut pods = Vec::new();
    for (partition, listener) in listeners.into_iter().enumerate() {
        let config = RouterConfig::new(partition as u32, peers.to_vec());
        let node = Node::new(database(), format!("p{partition}"))
            .with_router(Arc::new(Router::new(config).unwrap()))
            .with_memory_probe(live.clone())
            .with_memory_guard(50);
        pods.push(start(node, listener));
    }
    pods
}

async fn channel(pod: &Pod) -> Channel {
    let endpoint = Channel::from_shared(format!("http://{}", pod.grpc)).unwrap();
    endpoint.connect().await.unwrap()
}

/// What `pod` says about its own partition.
async fn status(pod: &Pod) -> pb::PartitionStatus {
    let mut admin = AdminClient::new(channel(pod).await);
    let status = admin.cluster_status(pb::ClusterStatusRequest::default());
    status.await.unwrap().into_inner().partitions.remove(0)
}

fn hash(key: &str) -> pb::HashSetRequest {
    pb::HashSetRequest {
        key: key.to_owned(),
        fields: vec![pb::Field {
            name: "f".to_owned(),
            value: b"v".to_vec(),
        }],
    }
}

/// `count` keys of `partition`, of two.
fn keys(partition: u32, count: usize) -> Vec<String> {
    let keys = (0..).map(|i| format!("k{i}"));
    let own = keys.filter(|key| partition_of(key, 2) == partition);
    own.take(count).collect()
}

// ------------------------------------------------------------------ the numbers

/// The metrics that only the master of a partition reports, without those that are about a split
/// or a bucket.
const OF_THE_MASTER: [&str; 4] = [
    "rations.partition.generation",
    "rations.partition.slots",
    "rations.replication.in_sync",
    "rations.replication.lag",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_numbers_are_those_of_cluster_status() {
    let timing = ElectionConfig {
        lease_duration: Duration::from_millis(800),
        renew_interval: Duration::from_millis(100),
        orphan_restore_after: Duration::from_secs(3600),
    };
    let lease = MemoryElector::new(timing.lease_duration);
    let mut pods = Vec::new();
    for (name, live) in [("a", 300 * MIB), ("b", 200 * MIB)] {
        let node = Node::elected(database(), name)
            .with_partition(3)
            .with_memory_probe(Gauge::new(live))
            .with_memory_guard(50);
        let (pod, watched) = start(node, bind().await);
        let holder = Holder::new(name, pod.grpc.to_string());
        let elector = lease.clone();
        tokio::spawn(run_election(Arc::clone(&pod.node), elector, holder, timing));
        tokio::spawn(follow_master(Arc::clone(&pod.node)));
        if name == "a" {
            wait_until("the first pod leads", || pod.node.is_master()).await;
        }
        pods.push((pod, watched));
    }
    let [(a, at_a), (b, at_b)] = pods.try_into().ok().unwrap();
    wait_until("the replica in sync", || {
        b.node.is_synced() && b.node.is_eligible()
    })
    .await;
    let mut client = typed(&a).await;
    for i in 0..100 {
        client.hash_set(hash(&format!("k{i}"))).await.unwrap();
    }
    wait_until("the replica to have it all", || {
        b.node.applied_lsn() == a.node.database().latest_lsn()
            && at_a.value("rations.replication.lag") == Some(0.0)
    })
    .await;

    let same = |at: &Watched, said: &pb::PartitionStatus, replica: Option<&str>| {
        let data = said.memory_used_bytes - said.memory_log_bytes;
        let in_sync = said.replicas.iter().filter(|r| r.in_sync).count();
        for (name, said) in [
            ("rations.partition.data.usage", data),
            ("rations.partition.data.limit", said.memory_guard_bytes),
            ("rations.log.usage", said.memory_log_bytes),
            ("process.memory.usage", said.memory_process_bytes),
            ("rations.memory.limit", said.memory_limit_bytes),
            ("rations.partition.generation", said.generation),
            ("rations.partition.slots", u64::from(said.slots)),
            ("rations.replication.in_sync", in_sync as u64),
            ("rations.partition.leader", 1),
        ] {
            let points = at.points(name);
            assert_eq!(points.len(), 1, "{name}: {points:?}");
            assert_eq!(points[0].value, said as f64, "{name}");
            let partition = points[0].attributes.get("rations.partition");
            let expected = name.starts_with("rations.").then(|| "3".to_owned());
            assert_eq!(partition, expected.as_ref(), "{name}");
        }
        let lag = at.points("rations.replication.lag");
        let of = lag.iter().map(|p| p.attributes["rations.replica"].as_str());
        assert_eq!(of.collect::<Vec<_>>(), Vec::from_iter(replica));
        // No split and no bucket.
        for name in ["split.active", "s3.upload.errors", "s3.upload.lag"] {
            assert_eq!(at.value(&format!("rations.{name}")), None, "{name}");
        }
    };
    let said = status(&a).await;
    assert_eq!(said.memory_guard_bytes, 500 * MIB);
    assert_eq!((said.slots, said.generation), (SLOTS, 1));
    assert!(said.memory_log_bytes > 0);
    same(&at_a, &said, Some("b"));

    let follows = |at: &Watched, live: u64| {
        assert_eq!(at.value("rations.partition.leader"), Some(0.0));
        for name in OF_THE_MASTER {
            assert_eq!(at.value(name), None, "{name}");
        }
        // Its own memory, which its view in `ClusterStatus` does not tell.
        let log = at.value("rations.log.usage").unwrap();
        assert!(log > 0.0);
        let data = at.value("rations.partition.data.usage").unwrap();
        assert_eq!(data + log, live as f64);
        let limit = at.value("rations.partition.data.limit");
        assert_eq!(limit, Some((500 * MIB) as f64));
    };
    follows(&at_b, 200 * MIB);

    // The master loses its lease. From then on nobody else tells what the new one tells.
    lease.cut_off("a");
    wait_until("the replica to lead", || b.node.is_master()).await;
    follows(&at_a, 300 * MIB);
    let said = status(&b).await;
    assert_eq!(said.generation, 2);
    same(&at_b, &said, None);
}

/// What the S3 sink of a master has done; its replica tells nothing about it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_master_with_a_bucket_tells_about_uploads() {
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let config = SinkConfig {
        segment_interval: Duration::from_millis(20),
        ..SinkConfig::default()
    };
    let (master, at_master) = start(Node::new(database(), "a"), bind().await);
    let replica = Node::replica(database(), "b", master.grpc.to_string());
    let (replica, at_replica) = start(replica, bind().await);
    typed(&master).await.hash_set(hash("k")).await.unwrap();
    assert_eq!(at_master.value("rations.s3.upload.lag"), None);
    for pod in [&master, &replica] {
        let node = Arc::clone(&pod.node);
        tokio::spawn(run_sink(node, Arc::clone(&store), config.clone()));
    }
    wait_until("the upload", || {
        at_master.value("rations.s3.upload.lag") == Some(0.0)
    })
    .await;
    assert_eq!(at_master.value("rations.s3.upload.errors"), Some(0.0));
    for name in ["rations.s3.upload.lag", "rations.s3.upload.errors"] {
        assert_eq!(at_replica.value(name), None, "{name}");
    }
}

/// A replica has the data of its master, but only the master takes writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_does_not_warn() {
    let timing = ElectionConfig {
        lease_duration: Duration::from_millis(800),
        renew_interval: Duration::from_millis(100),
        orphan_restore_after: Duration::from_secs(3600),
    };
    let lease = MemoryElector::new(timing.lease_duration);
    // 80% of what the guard allows.
    let live = Gauge::new(400 * MIB);
    let mut pods = Vec::new();
    for name in ["a", "b"] {
        let node = Node::elected(database(), name)
            .with_memory_probe(live.clone())
            .with_memory_guard(50)
            .with_memory_warning(70);
        let (pod, watched) = start(node, bind().await);
        let holder = Holder::new(name, pod.grpc.to_string());
        let elector = lease.clone();
        tokio::spawn(run_election(Arc::clone(&pod.node), elector, holder, timing));
        tokio::spawn(follow_master(Arc::clone(&pod.node)));
        if name == "a" {
            wait_until("the first pod leads", || pod.node.is_master()).await;
        }
        pods.push((pod, watched));
    }
    let [(a, at_a), (b, at_b)] = pods.try_into().ok().unwrap();
    let says = |at: &Watched| {
        let names = ["nearly_full", "cleaning"];
        names.map(|name| at.value(&format!("rations.partition.{name}")))
    };
    wait_until("the replica in sync", || {
        b.node.is_synced() && b.node.is_eligible()
    })
    .await;
    wait_until("the master to warn", || {
        says(&at_a) == [Some(1.0), Some(0.0)]
    })
    .await;
    // More looks than a master needs.
    let until = Instant::now() + Duration::from_secs(11);
    while Instant::now() < until {
        assert_eq!(says(&at_b), [None, None]);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    lease.cut_off("a");
    wait_until("the replica to lead", || b.node.is_master()).await;
    // It begins to count then.
    assert_ne!(says(&at_b)[0], Some(1.0));
    wait_until("the new master to warn", || {
        says(&at_b) == [Some(1.0), Some(0.0)]
    })
    .await;
    // The old one cannot learn that, but its lease has run out.
    assert!(a.node.is_master());
    assert_eq!(says(&at_a), [None, None]);
}

/// Without a probe the memory is unknown, and what is unknown is not reported as 0.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_unknown_is_not_reported() {
    let (_pod, at) = start(Node::new(database(), "n"), bind().await);
    for name in [
        "rations.partition.data.usage",
        "rations.partition.data.limit",
        "process.memory.usage",
        "rations.memory.limit",
    ] {
        assert_eq!(at.value(name), None, "{name}");
    }
    assert_eq!(at.value("rations.log.usage"), Some(0.0));
}

#[tokio::test(flavor = "multi_thread")]
async fn the_last_snapshot_is_a_metric() {
    const LAST: &str = "rations.snapshot.last.timestamp";
    const FAILURES: &str = "rations.snapshot.failures";
    let base = std::env::temp_dir().join(format!("rations-metric-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir(&base).unwrap();
    // It leads to a directory that is missing: opening finds no snapshot, and none can be written.
    let (dir, target) = (base.join("link"), base.join("target"));
    std::os::unix::fs::symlink(&target, &dir).unwrap();
    let failures = SnapshotFailures::default();
    let open = |snapshot_dir: &std::path::Path, interval| {
        Database::open(Config {
            snapshot_dir: Some(snapshot_dir.to_owned()),
            snapshot_interval: interval,
            snapshot_failed: Some(failures.report()),
            ..Config::default()
        })
        .unwrap()
    };
    let (_idle, at) = start(
        Node::new(open(&base.join("idle"), None), "idle"),
        bind().await,
    );
    assert_eq!((at.value(LAST), at.value(FAILURES)), (None, Some(0.0)));
    let (_memory, at) = start(Node::new(database(), "memory"), bind().await);
    assert_eq!((at.value(LAST), at.value(FAILURES)), (None, None));

    let db = open(&dir, Some(Duration::from_millis(20)));
    let node = Node::new(db, "n").with_snapshot_failures(failures.clone());
    let (pod, at) = start(node, bind().await);
    wait_until("two failures", || at.value(FAILURES) >= Some(2.0)).await;
    assert_eq!(at.value(LAST), None);
    std::fs::create_dir(&target).unwrap();
    wait_until("a snapshot", || at.value(LAST).is_some()).await;
    let failed = at.value(FAILURES);
    let written = pod.node.database().last_snapshot().unwrap().written;
    let latest = written.unwrap().duration_since(UNIX_EPOCH).unwrap();
    let last = at.value(LAST).unwrap();
    assert!((last - latest.as_secs_f64()).abs() < 60.0, "{last}");
    wait_until("the next one", || at.value(LAST) > Some(last)).await;
    assert_eq!(at.value(FAILURES), failed);
    drop((pod, at));
    let _ = std::fs::remove_dir_all(&base);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_call_is_counted_once() {
    let live = Gauge::new(100 * MIB);
    let pods = two_partitions(&live).await;
    let refusals = || [0, 1].map(|p: usize| pods[p].1.value("rations.write.refusals").unwrap());
    assert_eq!(refusals(), [0.0, 0.0]);
    let mut client = typed(&pods[0].0).await;
    let (own, other) = (keys(0, 1).remove(0), keys(1, 1).remove(0));
    client.hash_set(hash(&own)).await.unwrap();
    assert_eq!(refusals(), [0.0, 0.0]);

    live.0.store(900 * MIB, Ordering::SeqCst);
    let full = |code: Code| assert_eq!(code, Code::ResourceExhausted);
    full(client.hash_set(hash(&own)).await.unwrap_err().code());
    assert_eq!(refusals(), [1.0, 0.0]);
    // Pod 0 passes it on, and pod 1 refuses it.
    full(client.hash_set(hash(&other)).await.unwrap_err().code());
    assert_eq!(refusals(), [1.0, 1.0]);
    // More entries than one round writes.
    let entries = keys(1, 3000).into_iter().map(|key| pb::HashEntry {
        key,
        fields: hash("").fields,
    });
    let many = pb::HashSetManyRequest {
        entries: entries.collect(),
    };
    full(client.hash_set_many(many).await.unwrap_err().code());
    assert_eq!(refusals(), [1.0, 2.0]);
    // Every partition is asked, and each refuses it.
    let index = pb::CreateIndexRequest {
        name: "idx".to_owned(),
        prefixes: vec!["k".to_owned()],
        fields: vec![support::typed_seed::tag("f")],
        ..Default::default()
    };
    full(client.create_index(index).await.unwrap_err().code());
    assert_eq!(refusals(), [2.0, 3.0]);
    let collection = pb::CreateCollectionRequest {
        name: "c".to_owned(),
        ..Default::default()
    };
    let mut admin = AdminClient::new(channel(&pods[0].0).await);
    full(
        admin
            .create_collection(collection)
            .await
            .unwrap_err()
            .code(),
    );
    assert_eq!(refusals(), [3.0, 4.0]);
    // Reads, deletes and looks at the guard are no refusals.
    let key = pb::HashKeyRequest { key: own };
    client.hash_get_all(key).await.unwrap();
    assert!(pods[0].0.node.refuses_new_data());
    assert_eq!(refusals(), [3.0, 4.0]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_are_measured_with_their_status() {
    let pods = two_partitions(&Gauge::new(100 * MIB)).await;
    let (pod, at) = &pods[0];
    let mut client = typed(pod).await;
    let mut expected = BTreeMap::new();
    let mut expect = |method: &str, status: &str, count: f64| {
        let error = if status == "OK" { "" } else { status };
        expected.insert([method, status, error].map(str::to_owned), count);
    };

    // A success; the second one is passed on, and the pod that gets it does not count it again.
    for key in [keys(0, 1), keys(1, 1)].concat() {
        client.hash_set(hash(&key)).await.unwrap();
    }
    expect("rations.v1.Rations/HashSet", "OK", 2.0);

    // An error at once.
    let nothing = pb::HashSetRequest {
        key: "k".to_owned(),
        fields: Vec::new(),
    };
    let refused = client.hash_set(nothing).await.unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    expect("rations.v1.Rations/HashSet", "INVALID_ARGUMENT", 1.0);

    // Methods that the server does not have, in a service that it has and in one that it has not.
    for path in ["/rations.v1.Data/Nope", "/rations.v1.Nope/Get"] {
        let unknown = raw::call(channel(pod).await, path, Vec::new()).await;
        assert_eq!(unknown.unwrap_err().code(), Code::Unimplemented);
    }
    expect("_OTHER", "UNIMPLEMENTED", 1.0);

    // A call that the client gives up while the server waits for more of it.
    let mut data = DataClient::new(channel(pod).await);
    let endless = tokio_stream::pending::<pb::WriteBatchRequest>();
    let batch = data.write_batch(endless);
    assert!(tokio::time::timeout(Duration::from_millis(300), batch)
        .await
        .is_err());
    expect("rations.v1.Data/WriteBatch", "CANCELLED", 1.0);

    // Neither a health probe nor what a replica asks of its master.
    let mut health = tonic_health::pb::health_client::HealthClient::new(channel(pod).await);
    let probe = tonic_health::pb::HealthCheckRequest::default();
    health.check(probe).await.unwrap();
    let mut replication = ReplicationClient::new(channel(pod).await);
    let _ = replication.stream(pb::ReplicationRequest::default()).await;

    let deadline = Instant::now() + LIMIT;
    while at.calls() != expected {
        assert!(Instant::now() < deadline, "{:?}", at.calls());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(pods[1].1.calls(), BTreeMap::new());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_call_is_in_the_histogram() {
    let node = Node::new(database(), "a").with_max_calls(1);
    let (pod, at) = start(node, bind().await);
    let held = support::held::Held::start(&pod, channel(&pod).await, "k").await;
    let refused = typed(&pod).await.hash_set(hash("h")).await.unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused}");
    let call = |method: &str, status: &str, error: &str| [method, status, error].map(str::to_owned);
    let exhausted = "RESOURCE_EXHAUSTED";
    let refusal = call("rations.v1.Rations/HashSet", exhausted, exhausted);
    let mut expected = BTreeMap::from([(refusal, 1.0)]);
    assert_eq!(at.calls(), expected);
    held.finish().await;
    expected.insert(call("rations.v1.Data/WriteBatch", "OK", ""), 1.0);
    assert_eq!(at.calls(), expected);
    // The guard of the memory has a count of its own.
    assert_eq!(at.value("rations.write.refusals"), Some(0.0));
}

// ------------------------------------------------------------------ a split

/// Holds back every change of the slot table while the test has `gate`.
#[derive(Default)]
struct Gated {
    held: MemorySlotStore,
    gate: tokio::sync::Mutex<()>,
}

#[tonic::async_trait]
impl SlotStore for Gated {
    async fn read(&self) -> Result<Option<SlotTable>, SlotStoreError> {
        self.held.read().await
    }

    async fn newer(&self, version: u64) -> Result<SlotTable, SlotStoreError> {
        self.held.newer(version).await
    }

    async fn replace(
        &self,
        read: Option<u64>,
        table: &SlotTable,
    ) -> Result<Replaced, SlotStoreError> {
        let _open = self.gate.lock().await;
        self.held.replace(read, table).await
    }
}

/// Partition 0 with 40,000 hashes and a new partition 1 without slots, with a guard and a warning
/// at 300 of 500 MiB, and the store of their slot table.
async fn before_a_split() -> (Vec<(Pod, Watched)>, Arc<Gated>) {
    let listeners = [bind().await, bind().await];
    let peers = listeners
        .each_ref()
        .map(|l| vec![l.local_addr().unwrap().to_string()]);
    let table = SlotTable::first(vec![peers[0].clone()]).unwrap();
    let table = table.with_pods(peers.to_vec()).unwrap();
    let store = Arc::new(Gated::default());
    store.replace(None, &table).await.unwrap();
    let mut pods = Vec::new();
    for (partition, listener) in listeners.into_iter().enumerate() {
        let config = RouterConfig::of_table(partition as u32, &table);
        let router = Router::new(config).unwrap().with_store(store.clone());
        let node = Node::new(database(), format!("p{partition}"))
            .with_router(Arc::new(router))
            .with_memory_probe(Gauge::new(300 * MIB))
            .with_memory_guard(50)
            .with_memory_warning(70)
            .with_handover_pause(LIMIT);
        pods.push(start(node, listener));
    }
    let mut client = typed(&pods[0].0).await;
    for from in (0..40_000).step_by(5000) {
        let entries = (from..from + 5000).map(|i| pb::HashEntry {
            key: format!("k{i}"),
            fields: hash("").fields,
        });
        let entries = entries.collect();
        let request = pb::HashSetManyRequest { entries };
        client.hash_set_many(request).await.unwrap();
    }
    (pods, store)
}

/// The slots that go to the new partition.
fn odd_slots() -> Vec<u32> {
    (0..SLOTS).filter(|slot| slot % 2 == 1).collect()
}

/// A snapshot that waits for the test after its first piece: meanwhile no memory is freed.
struct Held {
    begun: Option<mpsc::Sender<()>>,
    go_on: mpsc::Receiver<()>,
}

impl Write for Held {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if let Some(begun) = self.begun.take() {
            begun.send(()).unwrap();
            // Ends when the test drops the other side.
            let _ = self.go_on.recv();
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cleaning_is_that_of_cluster_status() {
    let (pods, _store) = before_a_split().await;
    let cleaning = |p: usize| pods[p].1.value("rations.partition.cleaning");
    wait_until("the first looks", || {
        cleaning(0) == Some(0.0) && cleaning(1) == Some(0.0)
    })
    .await;
    assert!(!status(&pods[0].0).await.cleaning);

    let (begun, began) = mpsc::channel();
    let (go_on, wait) = mpsc::channel::<()>();
    let node = Arc::clone(&pods[0].0.node);
    let snapshot = std::thread::spawn(move || {
        let held = Held {
            begun: Some(begun),
            go_on: wait,
        };
        node.database().snapshot_to(held).unwrap();
    });
    began.recv_timeout(LIMIT).unwrap();
    let copy = copy_slots(Arc::clone(&pods[1].0.node), 0, odd_slots());
    tokio::spawn(copy);
    let node = Arc::clone(&pods[0].0.node);
    hand_over(node, 1, odd_slots()).await.unwrap();
    wait_until("the cleaning", || cleaning(0) == Some(1.0)).await;
    // Several looks later still, because the snapshot holds it up.
    let until = Instant::now() + Duration::from_millis(2500);
    while Instant::now() < until {
        assert!(status(&pods[0].0).await.cleaning);
        assert_eq!(cleaning(0), Some(1.0));
        assert_eq!(cleaning(1), Some(0.0));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    drop(go_on);
    wait_until("the end", || cleaning(0) == Some(0.0)).await;
    assert!(!status(&pods[0].0).await.cleaning);
    snapshot.join().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_split_shows_its_step() {
    let (pods, store) = before_a_split().await;
    let at = &pods[0].1;
    let step = || -> Option<String> {
        let points = at.points("rations.split.active");
        assert!(points.len() < 2, "{points:?}");
        let point = points.first()?;
        assert_eq!(point.value, 1.0);
        Some(point.attributes["rations.split.step"].clone())
    };
    assert_eq!(step(), None);
    assert_eq!(at.value("rations.partition.slots"), Some(f64::from(SLOTS)));

    let gate = store.gate.lock().await;
    let slots = odd_slots();
    let moved = slots.len() as f64;
    let giving = tokio::spawn(hand_over(Arc::clone(&pods[0].0.node), 1, slots.clone()));
    wait_until("the copy", || step().as_deref() == Some("copying")).await;
    tokio::spawn(copy_slots(Arc::clone(&pods[1].0.node), 0, slots));
    wait_until("the switch", || step().as_deref() == Some("switching")).await;
    drop(gate);
    // Between two steps there may be none for a moment. Without a pause: this one is short.
    let deadline = Instant::now() + LIMIT;
    while step().as_deref() != Some("cleaning") {
        assert!(Instant::now() < deadline, "no cleaning");
    }
    wait_until("the end", || step().is_none()).await;
    giving.await.unwrap().unwrap();
    assert_eq!(
        at.value("rations.partition.slots"),
        Some(f64::from(SLOTS) - moved)
    );
    // The new partition gives nothing away.
    assert_eq!(pods[1].1.value("rations.split.active"), None);
}

// ------------------------------------------------------------------ the real server

/// The real server, killed when the test ends.
struct Server {
    child: Child,
    addr: String,
    /// What it wrote to stderr, line by line.
    log: Arc<Mutex<Vec<String>>>,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn command(endpoint: &str) -> Command {
    command_with_memory(endpoint, 1024 * MIB)
}

fn command_with_memory(endpoint: &str, limit: u64) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rations-server"));
    command
        .args(["--listen", "127.0.0.1:0", "--node-name", "pod-7"])
        .args(["--memory-limit-bytes", &limit.to_string()])
        .args(["--partition", "2"])
        .args(["--metrics-interval-secs", "1"])
        .args(["--metrics-otlp-endpoint", endpoint])
        // The collector of the test is not behind the proxy of the machine.
        // Not `*`, which the HTTP client takes for names only.
        .env("NO_PROXY", "127.0.0.1")
        .env_remove("OTEL_SERVICE_NAME")
        .env_remove("OTEL_RESOURCE_ATTRIBUTES")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    command
}

impl Server {
    async fn start(mut command: Command) -> Self {
        let mut child = command.spawn().unwrap();
        let log = Arc::new(Mutex::new(Vec::new()));
        let lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let written = Arc::clone(&log);
        std::thread::spawn(move || {
            lines
                .map_while(Result::ok)
                .for_each(|line| written.lock().push(line))
        });
        let mut server = Self {
            child,
            addr: String::new(),
            log,
        };
        wait_until("the server listens", || {
            let log = server.log.lock();
            let addr = log.iter().find_map(|l| l.split_once("listening on "));
            server.addr = addr.map(|(_, addr)| addr.to_owned()).unwrap_or_default();
            !server.addr.is_empty()
        })
        .await;
        server
    }

    /// The lines about metrics so far.
    fn said(&self) -> Vec<String> {
        let log = self.log.lock();
        log.iter()
            .filter(|l| l.contains("metrics"))
            .cloned()
            .collect()
    }

    async fn set_a_hash(&self) {
        let uri = format!("http://{}", self.addr);
        let client = pb::rations_client::RationsClient::connect(uri).await;
        client.unwrap().hash_set(hash("k")).await.unwrap();
    }

    /// Stops it as Kubernetes does and returns how long it took.
    async fn stop(&mut self) -> Duration {
        let since = Instant::now();
        let pid = self.child.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status();
        assert!(sent.unwrap().success());
        let child = &mut self.child;
        wait_until("the server stops", || child.try_wait().unwrap().is_some()).await;
        since.elapsed()
    }
}

/// Answers HTTP requests with the statuses of `answers`, then with 200, and hands over the bodies.
fn collector(answers: &'static [u16]) -> (String, mpsc::Receiver<Vec<u8>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}/v1/metrics", listener.local_addr().unwrap());
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let mut answers = answers.iter();
        for stream in listener.incoming() {
            let mut stream = BufReader::new(stream.unwrap());
            // Ends when the client closes the connection.
            while let Some(body) = request(&mut stream) {
                let status = answers.next().unwrap_or(&200);
                let reply = format!("HTTP/1.1 {status} X\r\ncontent-length: 0\r\n\r\n");
                if stream.get_mut().write_all(reply.as_bytes()).is_err()
                    || sender.send(body).is_err()
                {
                    break;
                }
            }
        }
    });
    (endpoint, receiver)
}

/// The body of the next request.
fn request(stream: &mut BufReader<std::net::TcpStream>) -> Option<Vec<u8>> {
    let mut head = Vec::new();
    loop {
        let mut line = String::new();
        if stream.read_line(&mut line).ok()? == 0 {
            return None;
        }
        if line == "\r\n" {
            break;
        }
        head.push(line.trim_end().to_ascii_lowercase());
    }
    assert_eq!(head[0], "post /v1/metrics http/1.1");
    assert!(head.contains(&"content-type: application/x-protobuf".to_owned()));
    let length = head
        .iter()
        .find_map(|l| l.strip_prefix("content-length: "))
        .unwrap();
    let mut body = vec![0; length.parse().unwrap()];
    stream.read_exact(&mut body).ok()?;
    Some(body)
}

/// The fields of a protobuf message that are messages, texts or numbers of 8 bytes, with their
/// numbers.
fn fields(mut message: &[u8]) -> Vec<(u64, &[u8])> {
    fn varint(message: &mut &[u8]) -> u64 {
        let mut value = 0;
        for shift in (0..).step_by(7) {
            let (byte, rest) = message.split_first().unwrap();
            *message = rest;
            value |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                break;
            }
        }
        value
    }
    let mut fields = Vec::new();
    while !message.is_empty() {
        let tag = varint(&mut message);
        let skip = match tag & 7 {
            0 => {
                varint(&mut message);
                continue;
            }
            1 => 8,
            5 => 4,
            2 => varint(&mut message) as usize,
            other => panic!("wire type {other}"),
        };
        let (value, rest) = message.split_at(skip);
        message = rest;
        if [1, 2].contains(&(tag & 7)) {
            fields.push((tag >> 3, value));
        }
    }
    fields
}

/// The parts of `message` at field `number`.
fn at(message: &[u8], number: u64) -> Vec<&[u8]> {
    let fields = fields(message).into_iter();
    fields
        .filter(|(n, _)| *n == number)
        .map(|(_, v)| v)
        .collect()
}

fn text_at(message: &[u8], number: u64) -> String {
    let text = at(message, number).first().map(|t| t.to_vec());
    String::from_utf8(text.unwrap_or_default()).unwrap()
}

/// The attributes of the resource in an `ExportMetricsServiceRequest`, and the unit of each metric.
fn sent(body: &[u8]) -> [BTreeMap<String, String>; 2] {
    let resource_metrics = at(body, 1).remove(0);
    let resource = at(resource_metrics, 1).remove(0);
    let attributes = at(resource, 1)
        .into_iter()
        .map(|kv| (text_at(kv, 1), text_at(at(kv, 2)[0], 1)))
        .collect();
    let metrics = at(resource_metrics, 2)
        .into_iter()
        .flat_map(|scope| at(scope, 2))
        .map(|metric| (text_at(metric, 1), text_at(metric, 3)))
        .collect();
    [attributes, metrics]
}

/// The values of the gauge `name` in an `ExportMetricsServiceRequest`.
fn gauge(body: &[u8], name: &str) -> Vec<f64> {
    let points = points_at(body, name, 5).into_iter();
    points
        .map(|point| f64::from_le_bytes(at(point, 4)[0].try_into().unwrap()))
        .collect()
}

/// The values of the counter `name` in an `ExportMetricsServiceRequest`.
fn counter(body: &[u8], name: &str) -> Vec<i64> {
    let points = points_at(body, name, 7).into_iter();
    points
        .map(|point| i64::from_le_bytes(at(point, 6)[0].try_into().unwrap()))
        .collect()
}

/// The points of the metric `name`, whose kind has the field number `kind`.
fn points_at<'a>(body: &'a [u8], name: &str, kind: u64) -> Vec<&'a [u8]> {
    let metrics = at(body, 1)
        .into_iter()
        .flat_map(|resource| at(resource, 2))
        .flat_map(|scope| at(scope, 2));
    metrics
        .filter(|metric| text_at(metric, 1) == name)
        .flat_map(|metric| at(metric, kind))
        .flat_map(|data| at(data, 1))
        .collect()
}

/// The real server with its own memory: the warning comes before the first refusal, in the log and
/// at the collector, and goes when there is room again.
#[tokio::test(flavor = "multi_thread")]
async fn a_master_warns_before_it_refuses() {
    let (endpoint, bodies) = collector(&[]);
    let latest = Arc::new(Mutex::new(Vec::new()));
    let kept = Arc::clone(&latest);
    std::thread::spawn(move || {
        bodies.iter().for_each(|body| {
            *kept.lock() = gauge(&body, "rations.partition.nearly_full");
        });
    });
    // The guard closes at 32 MiB.
    let mut command = command_with_memory(&endpoint, 129 * MIB);
    command.args(["--log-buffer-bytes", "1048576"]);
    let server = Server::start(command).await;
    let lines = || -> Vec<String> {
        let log = server.log.lock();
        let of_it = log
            .iter()
            .filter(|l| l.contains("rations-server: partition 2 "));
        of_it.cloned().collect()
    };
    let uri = format!("http://{}", server.addr);
    let channel = Channel::from_shared(uri).unwrap().connect().await.unwrap();
    let mut client = pb::rations_client::RationsClient::new(channel.clone());
    let mut admin = AdminClient::new(channel);
    let mut keys = Vec::new();
    let mut large = || {
        let i = keys.len();
        keys.push(format!("k{i}"));
        let mut hash = hash(&keys[i]);
        // Another one each time: equal values are kept once.
        hash.fields[0].value = format!("{i:050000}").into_bytes();
        hash
    };

    loop {
        let status = admin.cluster_status(pb::ClusterStatusRequest::default());
        let said = status.await.unwrap().into_inner().partitions.remove(0);
        assert!(!said.writes_refused);
        let data = said.memory_used_bytes - said.memory_log_bytes;
        if data * 100 > said.memory_guard_bytes * 80 {
            break;
        }
        client.hash_set(large()).await.unwrap();
    }
    wait_until("the metric", || *latest.lock() == [1.0]).await;
    let said = lines();
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("partition 2 is nearly full"), "{said:?}");
    assert!(said[0].contains("raise `partitions`"), "{said:?}");

    // It still takes data.
    client.hash_set(large()).await.unwrap();
    let refused = loop {
        if let Err(refused) = client.hash_set(large()).await {
            break refused;
        }
    };
    assert_eq!(refused.code(), Code::ResourceExhausted);
    wait_until("the line of the refusals", || lines().len() > 1).await;
    assert!(lines()[1].contains("is full and refuses new data"));

    client.delete_keys(pb::KeysRequest { keys }).await.unwrap();
    wait_until("the end of the warning", || {
        let last = lines().pop().unwrap();
        last.contains("no longer nearly full") && *latest.lock() == [0.0]
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pod_sends_its_metrics_to_a_collector() {
    // The first export is refused for good: it is not tried again.
    let (endpoint, bodies) = collector(&[400]);
    let mut server = Server::start(command(&endpoint)).await;
    server.set_a_hash().await;
    wait_until("both lines", || server.said().len() >= 2).await;
    let took = server.stop().await;
    assert!(took < Duration::from_secs(10), "{took:?}");
    let said = server.said();
    assert_eq!(said.len(), 2, "{said:?}");
    let failed = format!("rations-server: metrics do not reach {endpoint}: ");
    assert!(said[0].starts_with(&failed), "{said:?}");
    let works = format!("rations-server: metrics reach {endpoint} again");
    assert_eq!(said[1], works);

    // The last export is that of the stop.
    let [resource, metrics] = sent(&bodies.try_iter().last().unwrap());
    let version = env!("CARGO_PKG_VERSION");
    for (name, value) in [
        ("service.name", "rations-server"),
        ("service.version", version),
        ("service.instance.id", "pod-7"),
    ] {
        assert_eq!(resource[name], value, "{resource:?}");
    }
    let mut expected: BTreeMap<String, String> = rations_server::metrics::instruments()
        .into_iter()
        .map(|i| (i.name.to_owned(), i.unit.to_owned()))
        .collect();
    assert_eq!(expected["rations.partition.data.usage"], "By");
    assert_eq!(expected["rpc.server.call.duration"], "s");
    // It has no replica, no split, no bucket and no snapshot directory.
    for missing in [
        "rations.snapshot.last.timestamp",
        "rations.snapshot.failures",
        "rations.replication.lag",
        "rations.split.active",
        "rations.s3.upload.errors",
        "rations.s3.upload.lag",
    ] {
        expected.remove(missing).unwrap();
    }
    assert_eq!(metrics, expected);

    // The variables of OpenTelemetry win.
    let (endpoint, bodies) = collector(&[]);
    let mut command = command(&endpoint);
    command.env("OTEL_SERVICE_NAME", "shop").env(
        "OTEL_RESOURCE_ATTRIBUTES",
        "service.namespace=ns,service.name=x",
    );
    let _server = Server::start(command).await;
    let body = tokio::task::spawn_blocking(move || bodies.recv_timeout(LIMIT).unwrap());
    let [resource, _] = sent(&body.await.unwrap());
    assert_eq!(resource["service.name"], "shop");
    assert_eq!(resource["service.namespace"], "ns");
    assert_eq!(resource["service.instance.id"], "pod-7");
}

/// The real server counts what its database reports.
#[tokio::test(flavor = "multi_thread")]
async fn a_pod_sends_that_its_snapshots_fail() {
    // It leads to a directory whose parent is missing, so it cannot be made.
    let link = std::env::temp_dir().join(format!("rations-no-dir-{}", std::process::id()));
    let _ = std::fs::remove_file(&link);
    std::os::unix::fs::symlink(link.with_extension("missing").join("x"), &link).unwrap();
    let (endpoint, bodies) = collector(&[]);
    let mut command = command(&endpoint);
    command.args(["--snapshot-interval-secs", "1", "--snapshot-dir"]);
    command.arg(&link);
    let _server = Server::start(command).await;
    let mut last = Vec::new();
    wait_until("two failures", || {
        last = bodies.try_iter().last().unwrap_or_default();
        counter(&last, "rations.snapshot.failures")
            .iter()
            .any(|n| *n >= 2)
    })
    .await;
    assert!(gauge(&last, "rations.snapshot.last.timestamp").is_empty());
    std::fs::remove_file(&link).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_collector_that_is_away_holds_up_nothing() {
    // One that refuses connections, and one that takes them and never answers.
    let refusing = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let closed = refusing.local_addr().unwrap();
    drop(refusing);
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    for (addr, silent) in [(closed, false), (silent.local_addr().unwrap(), true)] {
        let since = Instant::now();
        let mut server = Server::start(command(&format!("http://{addr}/v1/metrics"))).await;
        let started = since.elapsed();
        assert!(started < Duration::from_secs(10), "{started:?}");
        // Several exports have failed after that; the silent one still waits for its first.
        let until = Instant::now() + Duration::from_secs(4);
        while Instant::now() < until {
            let since = Instant::now();
            server.set_a_hash().await;
            assert!(since.elapsed() < Duration::from_secs(1));
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let took = server.stop().await;
        // Two seconds for the last export, and some for a slow machine.
        assert!(took < Duration::from_secs(6), "{took:?}");
        let said = server.said();
        assert_eq!(said.len(), usize::from(!silent), "{said:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_endpoint_that_cannot_be_used_stops_the_start() {
    let output = command("otel-collector:4318").output().unwrap();
    assert!(!output.status.success());
    let said = String::from_utf8(output.stderr).unwrap();
    assert!(
        said.contains("--metrics-otlp-endpoint must be a full URL"),
        "{said}"
    );
    // An empty one is none.
    let server = Server::start(command("")).await;
    server.set_a_hash().await;
}
