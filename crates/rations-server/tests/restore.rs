//! Restoring a partition from S3 against the in-memory object store: every pod
//! is lost, fresh pods start, the elected master loads the newest valid snapshot and the
//! segments after it, and the replicas full-sync from it.

use std::collections::BTreeMap;
use std::fmt;
use std::net::SocketAddr;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::stream::BoxStream;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
};
use parking_lot::Mutex;
use rations::analyzer::Features;
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations};
use rations::query::{filter::Filter, Query};
use rations::schema::Schema;
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::replication_server::{Replication, ReplicationServer};
use rations_server::router::FORWARDED;
use rations_server::sink::{encode_segment, Layout};
use rations_server::{
    follow_master, follow_table, join_saved_cluster, partition_of, pb, restore_database,
    run_election, run_restore, run_sink, run_splits, serve, AckConfig, AckLevel, ElectionConfig,
    ElectionError, Holder, Intent, LeaderElector, LeaseState, MemoryElector, MemorySlotStore, Node,
    Router, RouterConfig, RouterError, SinkConfig, SlotStore, SlotTable, TableArchive,
};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::{Code, Request, Response, Status};

#[path = "support/dictionaries.rs"]
mod dictionaries;
use dictionaries::dictionaries;

const LEASE: Duration = Duration::from_millis(600);
const RENEW: Duration = Duration::from_millis(100);
/// How long a master whose replica is to take over goes on without renewing before it is killed: the
/// replica reports meanwhile, so its verdict names the last renewal. A master that dies before that
/// is not replaced (docs/SPEC.md, section 8.3).
const SETTLE: Duration = Duration::from_millis(300);

/// An in-memory store whose reads and listings fail while `failing` is set.
#[derive(Debug, Default)]
struct Flaky {
    inner: Arc<InMemory>,
    failing: Arc<AtomicBool>,
    /// Objects with this in their name cannot be written.
    refused: Mutex<Option<&'static str>>,
    /// The store after each change, once it is to be recorded.
    states: Mutex<Option<Vec<InMemory>>>,
}

impl fmt::Display for Flaky {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Flaky({})", self.inner)
    }
}

impl Flaky {
    fn record(&self) {
        if let Some(states) = &mut *self.states.lock() {
            states.push(self.inner.fork());
        }
    }

    fn check(&self) -> object_store::Result<()> {
        if self.failing.load(Ordering::Relaxed) {
            return Err(object_store::Error::Generic {
                store: "Flaky",
                source: "the store is down".into(),
            });
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl ObjectStore for Flaky {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let refused = *self.refused.lock();
        if refused.is_some_and(|part| location.as_ref().contains(part)) {
            return Err(object_store::Error::Generic {
                store: "Flaky",
                source: "the store takes no such object".into(),
            });
        }
        let put = self.inner.put_opts(location, payload, opts).await;
        self.record();
        put
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.check()?;
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[Range<u64>],
    ) -> object_store::Result<Vec<Bytes>> {
        self.check()?;
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.record();
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if let Err(e) = self.check() {
            return Box::pin(futures::stream::once(async move { Err(e) }));
        }
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.check()?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> object_store::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

fn sink_config() -> SinkConfig {
    SinkConfig {
        cluster: "c".into(),
        segment_interval: Duration::from_millis(30),
        segment_bytes: 2048,
        snapshot_interval: Duration::from_millis(200),
        snapshots_kept: 3,
        ..SinkConfig::default()
    }
}

fn database() -> Database {
    Database::new(Config {
        log_enabled: true,
        ..Config::default()
    })
}

fn schema() -> Schema {
    Schema::new().text("color").numeric("n")
}

fn put(db: &Database, range: Range<u32>) {
    let items = db.collection("items").unwrap();
    for i in range {
        items
            .insert(
                &format!("k{i}"),
                &[
                    ("color", b"red".as_slice()),
                    ("n", i.to_string().as_bytes()),
                ],
            )
            .unwrap();
    }
}

/// Asserts both databases hold the same records for `k0..keys`.
fn assert_same(a: &Database, b: &Database, keys: u32) {
    let (a, b) = (
        a.collection("items").unwrap(),
        b.collection("items").unwrap(),
    );
    assert_eq!(a.len(), b.len());
    for i in 0..keys {
        assert_eq!(a.get(&format!("k{i}")), b.get(&format!("k{i}")), "k{i}");
    }
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn acks_with_lag(replica_lag_max: Duration) -> AckConfig {
    AckConfig {
        default_acks: AckLevel::Leader,
        min_insync_replicas: 1,
        replica_lag_max,
        ack_timeout: Duration::from_secs(2),
    }
}

/// One pod: a server, its election, replication follower, restore driver and (optionally)
/// the S3 sink.
struct Pod {
    node: Arc<Node>,
    addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    tasks: Vec<JoinHandle<()>>,
}

impl Pod {
    async fn data(&self) -> DataClient<tonic::transport::Channel> {
        DataClient::connect(format!("http://{}", self.addr))
            .await
            .unwrap()
    }

    async fn status(&self) -> pb::PartitionStatus {
        AdminClient::connect(format!("http://{}", self.addr))
            .await
            .unwrap()
            .cluster_status(pb::ClusterStatusRequest::default())
            .await
            .unwrap()
            .into_inner()
            .partitions
            .remove(0)
    }

    /// Stops renewing the lease and waits until the replicas had time to learn of the last
    /// renewal, so that one that is in sync takes over once this pod is killed.
    async fn settle(&self) {
        // The election is the third task.
        self.tasks[2].abort();
        tokio::time::sleep(SETTLE).await;
    }

    /// Stops the pod for good: its tasks end and its server shuts down. Returns once the tasks
    /// have ended, so that nothing of the pod changes the store any more.
    async fn kill(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
    }
}

async fn start_pod(
    name: &str,
    lease: &Arc<MemoryElector>,
    store: &Arc<dyn ObjectStore>,
    sink: bool,
) -> Pod {
    start_pod_with(
        name,
        lease,
        store,
        sink,
        Duration::from_secs(3600),
        Duration::from_secs(5),
    )
    .await
}

/// As [`start_pod`], with the time after which a pod holding data may restore the partition
/// (`orphan_after`, T050) and how far behind a replica may be and still count as in sync.
async fn start_pod_with(
    name: &str,
    lease: &Arc<impl LeaderElector + 'static>,
    store: &Arc<dyn ObjectStore>,
    sink: bool,
    orphan_after: Duration,
    lag_max: Duration,
) -> Pod {
    let node = Node::elected(database(), name)
        .with_restore()
        .with_ack_config(acks_with_lag(lag_max))
        .with_playground_isolation();
    run_pod(node, lease, store, sink, orphan_after).await
}

/// Runs `node` as a pod: everything [`start_pod_with`] does once the node is made.
async fn run_pod(
    node: Node,
    lease: &Arc<impl LeaderElector + 'static>,
    store: &Arc<dyn ObjectStore>,
    sink: bool,
    orphan_after: Duration,
) -> Pod {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    run_pod_at(listener, node, lease, store, sink, orphan_after, 0).await
}

/// As [`run_pod`], for a pod of `partition` that listens already.
async fn run_pod_at(
    listener: TcpListener,
    node: Node,
    lease: &Arc<impl LeaderElector + 'static>,
    store: &Arc<dyn ObjectStore>,
    sink: bool,
    orphan_after: Duration,
    partition: u32,
) -> Pod {
    let config = SinkConfig {
        partition,
        ..sink_config()
    };
    let node = Arc::new(node);
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let serving = Arc::clone(&node);
    let mut tasks = vec![tokio::spawn(async move {
        let _ = serve(serving, listener, async {
            let _ = stopped.await;
        })
        .await;
    })];
    let me = Holder::new(node.name(), addr.to_string());
    tasks.push(tokio::spawn(run_restore(
        Arc::clone(&node),
        Arc::clone(store),
        config.clone(),
        Arc::clone(lease) as _,
        me.clone(),
    )));
    tasks.push(tokio::spawn(run_election(
        Arc::clone(&node),
        Arc::clone(lease) as _,
        me,
        ElectionConfig {
            lease_duration: LEASE,
            renew_interval: RENEW,
            orphan_restore_after: orphan_after,
        },
    )));
    tasks.push(tokio::spawn(follow_master(Arc::clone(&node))));
    if sink {
        tasks.push(tokio::spawn(run_sink(
            Arc::clone(&node),
            Arc::clone(store),
            config,
        )));
    }
    Pod {
        node,
        addr,
        stop: Some(stop),
        tasks,
    }
}

fn insert_request(key: &str) -> pb::InsertRequest {
    pb::InsertRequest {
        collection: "items".into(),
        key: key.into(),
        fields: vec![pb::Field {
            name: "color".into(),
            value: b"blue".to_vec(),
        }],
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fresh_pods_restore_the_partition_when_every_pod_is_lost() {
    let lease = MemoryElector::new(LEASE);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());

    // A first cluster runs a workload with the sink on. It starts against an empty store:
    // nothing to restore, no change of generation.
    let mut old: Vec<Pod> = Vec::new();
    for name in ["a", "b", "c"] {
        old.push(start_pod(name, &lease, &store, true).await);
    }
    // The first master finds the store empty: it serves at once, as generation 1.
    wait_until("a serving master", || {
        old.iter()
            .any(|p| p.node.is_master() && !p.node.is_restoring())
    })
    .await;
    let master = old.iter().find(|p| p.node.is_master()).unwrap();
    assert_eq!(master.node.generation(), 1);
    master
        .node
        .database()
        .create_collection("items", schema())
        .unwrap();
    for chunk in 0..10 {
        put(master.node.database(), chunk * 30..(chunk + 1) * 30);
        tokio::time::sleep(Duration::from_millis(40)).await;
    }
    let items = master.node.database().collection("items").unwrap();
    items.delete("k7");
    items
        .set_fields("k8", &[("color", b"green".as_slice())])
        .unwrap();
    // Everything is uploaded when the last uploaded LSN reaches the log's newest.
    wait_until("the uploads to catch up", || {
        let latest = master.node.database().latest_lsn();
        master.node.last_uploaded_lsn() == latest && latest > 300
    })
    .await;
    let last_uploaded = master.node.last_uploaded_lsn();
    let source = Database::new(Config::default());
    {
        let mut bytes = Vec::new();
        master.node.database().snapshot_to(&mut bytes).unwrap();
        source.restore(bytes.as_slice(), &[]).unwrap();
    }

    // Every pod is lost.
    for pod in &mut old {
        pod.kill().await;
    }
    let lost_at = Instant::now();

    // Fresh pods (no data) start against the same lease and store.
    let mut fresh: Vec<Pod> = Vec::new();
    for name in ["x", "y", "z"] {
        fresh.push(start_pod(name, &lease, &store, false).await);
    }
    wait_until("a restored master", || {
        fresh
            .iter()
            .any(|p| p.node.is_master() && !p.node.is_restoring() && p.node.generation() > 1)
    })
    .await;
    let took = lost_at.elapsed();
    let master = fresh.iter().find(|p| p.node.is_master()).unwrap();
    // The data equals the source at the last uploaded LSN.
    assert_same(&source, master.node.database(), 300);
    // The generation went up once, for the restore.
    assert_eq!(master.node.generation(), 2);
    assert_eq!(master.node.term(), 2);
    let status = master.status().await;
    assert_eq!(status.generation, 2);
    assert_eq!(status.last_change_reason, "restore");
    assert_eq!(status.last_change_lsn, last_uploaded);
    assert!(!status.restoring);
    assert_eq!(status.restore_note, "");
    // The replicas full-sync from it and report the same restore.
    for pod in fresh.iter().filter(|p| !p.node.is_master()) {
        wait_until("a replica to sync", || pod.node.is_synced()).await;
        assert_same(&source, pod.node.database(), 300);
        wait_until("the replica to see the restore", || {
            pod.node.generation() == 2
        })
        .await;
        let status = pod.status().await;
        assert_eq!(
            (status.last_change_reason.as_str(), status.last_change_lsn),
            ("restore", last_uploaded)
        );
    }
    // Responses carry the new generation.
    let reply = master
        .data()
        .await
        .insert(insert_request("after"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.generations[0].generation, 2);
    // Within a few lease periods, not minutes.
    assert!(took < LEASE * 20, "the restore took {took:?}");
    for pod in &mut fresh {
        pod.kill().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restoring_master_serves_nothing_and_reports_not_ready_until_it_is_done() {
    let lease = MemoryElector::new(LEASE);
    let inner = Arc::new(InMemory::new());
    let failing = Arc::new(AtomicBool::new(false));
    let store: Arc<dyn ObjectStore> = Arc::new(Flaky {
        inner: Arc::clone(&inner),
        failing: Arc::clone(&failing),
        ..Flaky::default()
    });
    let fixture = Fixture::build(inner.as_ref()).await;

    // The store is down: the first pod wins the (never held) lease and cannot restore.
    failing.store(true, Ordering::Relaxed);
    let mut pod = start_pod("m", &lease, &store, false).await;
    wait_until("the master to start restoring", || {
        pod.node.is_master() && pod.node.is_restoring()
    })
    .await;
    wait_until("the failure to be noted", || {
        pod.node.restore_note().contains("retrying")
    })
    .await;
    // Not ready: health says so, and requests are refused with UNAVAILABLE.
    let channel = tonic::transport::Channel::from_shared(format!("http://{}", pod.addr))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut health = tonic_health::pb::health_client::HealthClient::new(channel);
    let check = |service: &str| tonic_health::pb::HealthCheckRequest {
        service: service.to_owned(),
    };
    let mut tries = 0;
    loop {
        let reply = health.check(check("")).await.unwrap().into_inner();
        if reply.status == tonic_health::pb::health_check_response::ServingStatus::NotServing as i32
        {
            break;
        }
        tries += 1;
        assert!(tries < 500, "health never turned NOT_SERVING");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for service in ["rations.v1.Data", "rations.v1.Admin"] {
        let reply = health.check(check(service)).await.unwrap().into_inner();
        assert_eq!(
            reply.status,
            tonic_health::pb::health_check_response::ServingStatus::NotServing as i32,
            "{service}"
        );
    }
    let refused = pod
        .data()
        .await
        .insert(insert_request("early"))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Unavailable);
    let get = pod
        .data()
        .await
        .get(pb::GetRequest {
            collection: "items".into(),
            key: "k1".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(get.code(), Code::Unavailable);
    let listed = AdminClient::connect(format!("http://{}", pod.addr))
        .await
        .unwrap()
        .list_collections(pb::ListCollectionsRequest {})
        .await
        .unwrap_err();
    assert_eq!(listed.code(), Code::Unavailable);
    assert!(pod.status().await.restoring);

    // The store comes back: the restore finishes, and only then the node serves.
    failing.store(false, Ordering::Relaxed);
    wait_until("the restore to finish", || !pod.node.is_restoring()).await;
    let mut tries = 0;
    loop {
        let reply = health.check(check("")).await.unwrap().into_inner();
        if reply.status == tonic_health::pb::health_check_response::ServingStatus::Serving as i32 {
            break;
        }
        tries += 1;
        assert!(tries < 500, "health never turned SERVING");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_same(&fixture.source, pod.node.database(), 150);
    let reply = pod
        .data()
        .await
        .insert(insert_request("after"))
        .await
        .unwrap()
        .into_inner();
    // The first master found history in the store: that is a restore, generation 2.
    assert_eq!(reply.generations[0].generation, 2);
    let status = pod.status().await;
    assert_eq!(status.last_change_reason, "restore");
    assert_eq!(status.last_change_lsn, fixture.latest);
    assert_eq!(status.restore_note, "");
    pod.kill().await;
}

/// A source database and what it left in the store: two snapshots (at `a` and `b`) and
/// gapless segments from `a + 1` to `latest`.
struct Fixture {
    source: Database,
    layout: Layout,
    a: u64,
    b: u64,
    latest: u64,
    snapshot_a: Vec<u8>,
    segments: Vec<(u64, u64)>,
}

impl Fixture {
    async fn build(store: &dyn ObjectStore) -> Self {
        let layout = Layout::new(&sink_config());
        let source = database();
        source.create_collection("items", schema()).unwrap();
        put(&source, 0..50);
        let a = source.latest_lsn();
        let mut snapshot_a = Vec::new();
        source.snapshot_to(&mut snapshot_a).unwrap();
        store
            .put(&layout.snapshot(a), PutPayload::from(snapshot_a.clone()))
            .await
            .unwrap();
        put(&source, 50..100);
        let b = source.latest_lsn();
        let mut snapshot_b = Vec::new();
        source.snapshot_to(&mut snapshot_b).unwrap();
        store
            .put(&layout.snapshot(b), PutPayload::from(snapshot_b))
            .await
            .unwrap();
        put(&source, 100..150);
        let items = source.collection("items").unwrap();
        items.delete("k3");
        items
            .set_fields("k60", &[("color", b"green".as_slice())])
            .unwrap();
        let latest = source.latest_lsn();
        let mut segments = Vec::new();
        for chunk in source.log_from(a + 1).unwrap().chunks(40) {
            let (first, last) = (chunk[0].lsn, chunk[chunk.len() - 1].lsn);
            store
                .put(
                    &layout.segment(first, last),
                    PutPayload::from(encode_segment(chunk)),
                )
                .await
                .unwrap();
            segments.push((first, last));
        }
        Self {
            source,
            layout,
            a,
            b,
            latest,
            snapshot_a,
            segments,
        }
    }
}

fn blank() -> Arc<Node> {
    Arc::new(Node::new(database(), "restoring"))
}

async fn corrupt(store: &dyn ObjectStore, path: &Path) {
    let bytes = store.get(path).await.unwrap().bytes().await.unwrap();
    let mut damaged = bytes.to_vec();
    let middle = damaged.len() / 2;
    damaged[middle] ^= 0xff;
    store.put(path, PutPayload::from(damaged)).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_corrupt_newest_snapshot_falls_back_to_the_previous_one_plus_segments() {
    let store = InMemory::new();
    let fixture = Fixture::build(&store).await;
    corrupt(&store, &fixture.layout.snapshot(fixture.b)).await;

    let node = blank();
    let report = restore_database(&node, &store, &fixture.layout)
        .await
        .unwrap();
    assert!(report.restored);
    assert_eq!(report.snapshot_lsn, Some(fixture.a));
    assert_eq!(report.last_lsn, fixture.latest);
    assert_eq!(report.skipped_snapshots.len(), 1);
    assert_eq!(report.skipped_snapshots[0].0, fixture.b);
    assert_eq!(report.gap, None);
    assert!(report.note().contains(&format!("snapshot {}", fixture.b)));
    assert_same(&fixture.source, node.database(), 150);

    // With the older one corrupt too, no snapshot loads and the segments start after LSN 1:
    // nothing is restored and the database stays empty.
    corrupt(&store, &fixture.layout.snapshot(fixture.a)).await;
    let node = blank();
    let report = restore_database(&node, &store, &fixture.layout)
        .await
        .unwrap();
    assert!(!report.restored);
    assert_eq!(report.skipped_snapshots.len(), 2);
    assert_eq!(report.last_lsn, 0);
    assert!(node.database().list_collections().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_replay_stops_at_the_first_gap_and_reports_it() {
    let store = InMemory::new();
    let fixture = Fixture::build(&store).await;
    // With the newest snapshot damaged the replay starts at the older one, and loses the
    // second segment.
    corrupt(&store, &fixture.layout.snapshot(fixture.b)).await;
    let (first, last) = fixture.segments[1];
    store
        .delete(&fixture.layout.segment(first, last))
        .await
        .unwrap();
    let node = blank();
    let report = restore_database(&node, &store, &fixture.layout)
        .await
        .unwrap();
    assert!(report.restored);
    assert_eq!(report.snapshot_lsn, Some(fixture.a));
    let gap = report.gap.clone().expect("a gap after the snapshot");
    assert_eq!(gap.first_missing, report.last_lsn + 1);
    assert_eq!(gap.next_available, fixture.segments.get(2).map(|s| s.0));
    assert!(report.last_lsn < fixture.latest);
    assert!(report.note().contains("missing entries"));
    // The data is the source's state at the last LSN recovered.
    let expected = database();
    expected
        .restore(
            fixture.snapshot_a.as_slice(),
            &fixture.source.log_from(fixture.a + 1).unwrap()
                [..usize::try_from(report.last_lsn - fixture.a).unwrap()],
        )
        .unwrap();
    assert_same(&expected, node.database(), 150);

    // A damaged segment ends the replay the same way.
    store
        .put(
            &fixture.layout.segment(first, last),
            PutPayload::from(vec![0u8; 7]),
        )
        .await
        .unwrap();
    let node = blank();
    let report = restore_database(&node, &store, &fixture.layout)
        .await
        .unwrap();
    let gap = report.gap.as_ref().expect("a damaged segment is a gap");
    assert_eq!(gap.next_available, None);
    assert_eq!(gap.first_missing, report.last_lsn + 1);
    assert!(report.note().contains("damaged"));

    // Even with every segment gone, the newer damaged snapshot proves the tail is missing.
    for &(first, last) in &fixture.segments {
        store
            .delete(&fixture.layout.segment(first, last))
            .await
            .unwrap();
    }
    let report = restore_database(&blank(), &store, &fixture.layout)
        .await
        .unwrap();
    assert_eq!(report.last_lsn, fixture.a);
    assert_eq!(report.gap.unwrap().first_missing, fixture.a + 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreadable_store_is_an_error_and_an_empty_one_restores_nothing() {
    let inner = Arc::new(InMemory::new());
    let failing = Arc::new(AtomicBool::new(true));
    let store = Flaky {
        inner: Arc::clone(&inner),
        failing: Arc::clone(&failing),
        ..Flaky::default()
    };
    let layout = Layout::new(&sink_config());
    let node = blank();
    assert!(restore_database(&node, &store, &layout).await.is_err());
    failing.store(false, Ordering::Relaxed);
    let report = restore_database(&node, &store, &layout).await.unwrap();
    assert!(!report.restored);
    assert_eq!(report.note(), "");
    assert!(node.database().list_collections().is_empty());
}

/// A lease that only `first` can take while it lives: on a busy machine it may renew too late, and
/// another pod would lead in its place.
#[derive(Debug)]
struct FirstLeads {
    lease: Arc<MemoryElector>,
    first: &'static str,
    dead: AtomicBool,
}

#[tonic::async_trait]
impl LeaderElector for FirstLeads {
    async fn try_lead(&self, me: &Holder, intent: Intent) -> Result<LeaseState, ElectionError> {
        let may_lead = me.name == self.first || self.dead.load(Ordering::Acquire);
        let intent = if may_lead { intent } else { Intent::Observe };
        self.lease.try_lead(me, intent).await
    }

    async fn mark_restored(
        &self,
        me: &Holder,
        term: u64,
        lsn: u64,
    ) -> Result<LeaseState, ElectionError> {
        self.lease.mark_restored(me, term, lsn).await
    }

    async fn release(&self, me: &Holder, term: u64) -> Result<LeaseState, ElectionError> {
        self.lease.release(me, term).await
    }
}

/// A partition of three pods whose replicas hold records `0..100` but are out of sync, while
/// the master (`pods[0]`) has written `0..150` and then died. Returns the pods and a copy of the
/// master's database. With `sink` the master uploads to `store`.
async fn master_lost_while_out_of_sync(
    lease: &Arc<MemoryElector>,
    store: &Arc<dyn ObjectStore>,
    sink: bool,
    orphan_after: Duration,
) -> (Vec<Pod>, Database) {
    let lag = Duration::from_millis(400);
    let lease = &Arc::new(FirstLeads {
        lease: Arc::clone(lease),
        first: "a",
        dead: AtomicBool::new(false),
    });
    let first = start_pod_with("a", lease, store, sink, orphan_after, lag).await;
    wait_until("a serving master", || {
        first.node.is_master() && !first.node.is_restoring()
    })
    .await;
    let mut pods = vec![first];
    for name in ["b", "c"] {
        pods.push(start_pod_with(name, lease, store, false, orphan_after, lag).await);
    }
    pods[0]
        .node
        .database()
        .create_collection("items", schema())
        .unwrap();
    put(pods[0].node.database(), 0..100);
    for pod in &pods[1..] {
        wait_until("a replica to sync", || {
            pod.node.is_synced() && pod.node.database().latest_lsn() >= 101
        })
        .await;
    }
    // The replicas stop following (the follower is the fourth task): the master stops giving
    // them verdicts and they fall out of sync, holding the first 100 records.
    for pod in &mut pods[1..] {
        let follower = pod.tasks.remove(3);
        follower.abort();
        let _ = follower.await;
    }
    // A verdict that was on its way still counts, and would make a replica eligible again.
    tokio::time::sleep(lag).await;
    wait_until("the replicas to fall out of sync", || {
        pods[1..].iter().all(|p| !p.node.is_eligible())
    })
    .await;
    put(pods[0].node.database(), 100..150);
    if sink {
        wait_until("the uploads to catch up", || {
            let latest = pods[0].node.database().latest_lsn();
            pods[0].node.last_uploaded_lsn() == latest
        })
        .await;
    }
    let source = Database::new(Config::default());
    {
        let mut bytes = Vec::new();
        pods[0].node.database().snapshot_to(&mut bytes).unwrap();
        source.restore(bytes.as_slice(), &[]).unwrap();
    }
    pods[0].kill().await;
    lease.dead.store(true, Ordering::Release);
    (pods, source)
}

/// T050: the master dies while no replica is in sync. The replicas hold data but may not take
/// the lease; after the orphan timeout one of them restores the partition from S3, replacing
/// its own data, and the generation goes up with reason `restore`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_with_no_eligible_pod_restores_from_s3_after_the_timeout() {
    const ORPHAN: Duration = Duration::from_millis(2000);
    let lease = MemoryElector::new(LEASE);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (mut pods, source) = master_lost_while_out_of_sync(&lease, &store, true, ORPHAN).await;
    let lost_at = Instant::now();

    // The lease expires and nobody may take it: the replicas report that they wait.
    let deadline = Instant::now() + Duration::from_secs(30);
    while !pods[1].status().await.waiting_for_eligible_replica {
        assert!(Instant::now() < deadline, "no replica reported waiting");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        pods[1..].iter().all(|p| !p.node.is_master()),
        "no pod may lead before the timeout"
    );
    assert!(
        lost_at.elapsed() < ORPHAN,
        "the replicas waited too long to report it"
    );

    wait_until("a restored master", || {
        pods[1..]
            .iter()
            .any(|p| p.node.is_master() && !p.node.is_restoring())
    })
    .await;
    let took = lost_at.elapsed();
    assert!(took >= ORPHAN, "restored before the timeout: {took:?}");
    assert!(took < ORPHAN + LEASE * 20, "the restore took {took:?}");
    let winner = pods[1..].iter().find(|p| p.node.is_master()).unwrap();
    // Its own data (100 records) was replaced by the store's (150).
    assert_same(&source, winner.node.database(), 150);
    assert_eq!(winner.node.generation(), 2);
    let status = winner.status().await;
    assert_eq!(status.last_change_reason, "restore");
    assert!(!status.waiting_for_eligible_replica);
    let reply = winner
        .data()
        .await
        .insert(insert_request("after"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.generations[0].generation, 2);
    for pod in &mut pods {
        pod.kill().await;
    }
}

/// T050: when the store holds nothing, the pod that wins the lease keeps its own data instead
/// of dropping it for nothing, and the generation still goes up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_orphan_restore_from_an_empty_store_keeps_the_pods_data() {
    const ORPHAN: Duration = Duration::from_millis(1000);
    let lease = MemoryElector::new(LEASE);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let (mut pods, _source) = master_lost_while_out_of_sync(&lease, &store, false, ORPHAN).await;
    wait_until("a master", || {
        pods[1..]
            .iter()
            .any(|p| p.node.is_master() && !p.node.is_restoring())
    })
    .await;
    let winner = pods[1..].iter().find(|p| p.node.is_master()).unwrap();
    assert_eq!(
        winner.node.database().collection("items").unwrap().len(),
        100
    );
    assert_eq!(winner.node.generation(), 2);
    assert_eq!(winner.status().await.last_change_reason, "restore");
    for pod in &mut pods {
        pod.kill().await;
    }
}

/// The approved playground action keeps all three processes alive throughout the outage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn playground_isolation_restores_and_rejoins_the_old_master() {
    use pb::playground_isolation_client::PlaygroundIsolationClient;
    let orphan = Duration::from_secs(2);
    let lease = MemoryElector::new(LEASE);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut pods = Vec::new();
    for name in ["a", "b", "c"] {
        pods.push(
            start_pod_with(
                name,
                &lease,
                &store,
                true,
                orphan,
                Duration::from_millis(400),
            )
            .await,
        );
        if name == "a" {
            wait_until("initial master", || {
                pods[0].node.is_master() && !pods[0].node.is_restoring()
            })
            .await;
        }
    }
    let master = &pods[0];
    master
        .node
        .database()
        .create_collection("items", schema())
        .unwrap();
    put(master.node.database(), 0..100);
    wait_until("durable records and eligible replicas", || {
        master.node.last_uploaded_lsn() == 101
            && pods[1..]
                .iter()
                .all(|p| p.node.is_eligible() && p.node.applied_lsn() == 101)
    })
    .await;
    let term = master.node.term();
    let target = |p: &Pod| pb::IsolationTarget {
        node: p.node.name().into(),
        term,
    };
    let started = Instant::now();
    futures::future::join_all(pods[1..].iter().map(|p| async move {
        PlaygroundIsolationClient::connect(format!("http://{}", p.addr))
            .await
            .unwrap()
            .prepare_replica(target(p))
            .await
            .unwrap();
        assert!(!p.node.is_eligible());
    }))
    .await;
    put(master.node.database(), 100..150);
    wait_until("new rows in the store", || {
        master.node.last_uploaded_lsn() == 151
    })
    .await;
    let isolated = Instant::now();
    PlaygroundIsolationClient::connect(format!("http://{}", master.addr))
        .await
        .unwrap()
        .isolate_master(target(master))
        .await
        .unwrap();
    let deadline = isolated + LEASE * 4;
    while !pods[1].status().await.waiting_for_eligible_replica {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let waiting = Instant::now();
    wait_until("orphan recovery", || {
        pods[1..]
            .iter()
            .any(|p| p.node.is_master() && !p.node.is_restoring() && p.node.generation() == 2)
    })
    .await;
    assert!(isolated.elapsed() >= orphan);
    eprintln!(
        "replicas prepared in {:?}, waiting at {:?}, restored at {:?}",
        isolated - started,
        waiting - isolated,
        isolated.elapsed()
    );
    let winner = pods[1..].iter().find(|p| p.node.is_master()).unwrap();
    assert_eq!(winner.status().await.last_change_reason, "restore");
    wait_until("all pods to rejoin", || {
        pods.iter()
            .all(|p| p.node.term() == term + 1 && (p.node.is_master() || p.node.is_synced()))
    })
    .await;
    for p in &pods {
        assert_same(winner.node.database(), p.node.database(), 150);
        assert_eq!(p.node.database().collection("items").unwrap().len(), 150);
        assert!(p
            .node
            .database()
            .collection("items")
            .unwrap()
            .get("k149")
            .is_some());
    }
    for pod in &mut pods {
        pod.kill().await;
    }
}

/// Every object in the store, with its content.
async fn objects(store: &dyn ObjectStore) -> Vec<(Path, Bytes)> {
    let listed: Vec<ObjectMeta> = store.list(None).try_collect().await.unwrap();
    let mut objects = Vec::new();
    for meta in listed {
        let got = store.get(&meta.location).await.unwrap();
        objects.push((meta.location, got.bytes().await.unwrap()));
    }
    objects.sort();
    objects
}

/// A master that finds keys of other partitions in the store keeps restoring: it serves
/// nothing, feeds no replica and leaves the store as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_with_the_keys_of_other_partitions_is_refused_and_kept() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let source = database();
    source.create_collection("items", schema()).unwrap();
    put(&source, 0..100);
    let mut bytes = Vec::new();
    source.snapshot_to(&mut bytes).unwrap();
    let layout = Layout::new(&sink_config());
    store
        .put(&layout.snapshot(source.latest_lsn()), bytes.into())
        .await
        .unwrap();
    let before = objects(store.as_ref()).await;

    // 11 partitions do not divide the slots, so keys of an older version have moved.
    let peers = vec![vec!["127.0.0.1:1".to_owned()]; 11];
    let router = Router::new(RouterConfig::new(3, peers)).unwrap();
    let node = Node::elected(database(), "p3")
        .with_restore()
        .with_router(Arc::new(router));
    let lease = MemoryElector::new(LEASE);
    let mut pod = run_pod(node, &lease, &store, true, Duration::from_secs(3600)).await;
    wait_until("the refusal", || {
        pod.node.restore_note().contains("older version")
    })
    .await;
    // Time for more tries, and for a sink that ran to upload (it ticks every 30 ms).
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(pod.node.is_master() && pod.node.is_restoring());
    let note = pod.node.restore_note();
    assert!(note.contains("retrying") && note.contains("older version"));
    assert!(pod.node.database().list_collections().is_empty());

    let channel = tonic::transport::Channel::from_shared(format!("http://{}", pod.addr))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let health = tonic_health::pb::health_client::HealthClient::new(channel.clone())
        .check(tonic_health::pb::HealthCheckRequest::default())
        .await
        .unwrap()
        .into_inner();
    let not_serving = tonic_health::pb::health_check_response::ServingStatus::NotServing;
    assert_eq!(health.status, not_serving as i32);
    // As another pod forwards it, so this node answers itself.
    let key = (0..)
        .map(|i| format!("k{i}"))
        .find(|k| partition_of(k, 11) == 3)
        .unwrap();
    let mut read = tonic::Request::new(pb::GetRequest {
        collection: "items".into(),
        key,
        ..Default::default()
    });
    read.metadata_mut().insert(FORWARDED, "1".parse().unwrap());
    let read = pod.data().await.get(read).await.unwrap_err();
    assert_eq!(read.code(), Code::Unavailable);
    assert!(read.message().contains("restoring"), "{read}");
    // A pod of the older version that comes back must not sync from this empty master.
    let fed = pb::replication_client::ReplicationClient::new(channel)
        .stream(pb::ReplicationRequest {
            from_lsn: 1,
            full_sync: true,
            term: pod.node.term(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(fed.code(), Code::Unavailable);
    assert!(fed.message().contains("feeds no replicas"), "{fed}");

    assert_eq!(objects(store.as_ref()).await, before);
    pod.kill().await;
}

/// A master whose build lacks the analyzer of an index in the newest snapshot, or in the log after
/// it, keeps restoring: an older snapshot, or an empty partition, would lose what the store has.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_without_its_analyzer_is_not_skipped() {
    let config = |features| Config {
        log_enabled: true,
        features,
        ..Config::default()
    };
    // Whether the index is in the newest snapshot, or only in the log after the one there is.
    for in_snapshot in [true, false] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let layout = Layout::new(&sink_config());
        let source = Rations::over(Database::new(config(Features::default())));
        source.db().create_collection("items", schema()).unwrap();
        put(source.db(), 0..100);
        let older = source.db().latest_lsn();
        let mut bytes = Vec::new();
        source.db().snapshot_to(&mut bytes).unwrap();
        let object = layout.snapshot(older);
        store.put(&object, bytes.into()).await.unwrap();
        let field = IndexField::text("t").analyzer("chinese");
        let index = IndexDefinition::new("shop").prefix("shop:").field(field);
        source.create_index(&index).unwrap();
        let newest = source.db().latest_lsn();
        let (object, bytes) = if in_snapshot {
            let mut bytes = Vec::new();
            source.db().snapshot_to(&mut bytes).unwrap();
            (layout.snapshot(newest), bytes)
        } else {
            let entries = source.db().log_from(older + 1).unwrap();
            (layout.segment(older + 1, newest), encode_segment(&entries))
        };
        store.put(&object, bytes.into()).await.unwrap();
        let before = objects(store.as_ref()).await;
        assert_eq!(before.len(), 2);

        let node = Node::elected(Database::new(config(Features::none())), "without");
        let lease = MemoryElector::new(LEASE);
        let never = Duration::from_secs(3600);
        let mut pod = run_pod(node.with_restore(), &lease, &store, true, never).await;
        wait_until("the refusal", || !pod.node.restore_note().is_empty()).await;
        // Time for more tries, and for a sink that ran to upload (it ticks every 30 ms).
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert!(pod.node.is_master() && pod.node.is_restoring());
        let note = pod.node.restore_note();
        for part in ["retrying", "\"shop\"", "\"chinese\"", "not in this build"] {
            assert!(note.contains(part), "{part} is not in: {note}");
        }
        assert!(pod.node.database().list_collections().is_empty());
        assert_eq!(objects(store.as_ref()).await, before);
        pod.kill().await;

        // A pod that has it restores all of it.
        let node = Arc::new(Node::new(
            Database::new(config(Features::default())),
            "with",
        ));
        let report = restore_database(&node, store.as_ref(), &layout);
        assert_eq!(report.await.unwrap().last_lsn, newest);
        assert!(node.database().collection("shop").is_ok());
    }
}

/// Every pod is lost while the master alters an index: the store has the snapshot from before and a
/// log that ends somewhere in the alter, or the log alone.
#[tokio::test]
async fn a_log_that_ends_in_an_alter_keeps_the_records() {
    let layout = Layout::new(&sink_config());
    let source = Rations::over(database());
    let index = IndexDefinition::new("shop").field(IndexField::text("color"));
    source.create_index(&index).unwrap();
    let write = |n: u32| {
        let number = n.to_string();
        let fields = [("color", b"red".as_slice()), ("n", number.as_bytes())];
        source.hash_set(&format!("k{n}"), &fields).unwrap();
    };
    (0..15).for_each(write);
    let snapshot = source.db().latest_lsn();
    let mut bytes = Vec::new();
    source.db().snapshot_to(&mut bytes).unwrap();
    (15..20).for_each(write);
    let before = source.db().latest_lsn();
    source
        .alter_index("shop", &[IndexField::numeric("n")])
        .unwrap();
    let last = source.db().latest_lsn();
    let entries = source.db().log_from(1).unwrap();
    for (tip, with_snapshot) in (before..=last).flat_map(|tip| [(tip, true), (tip, false)]) {
        let store = InMemory::new();
        let first = if with_snapshot { snapshot + 1 } else { 1 };
        if with_snapshot {
            let object = layout.snapshot(snapshot);
            store.put(&object, bytes.clone().into()).await.unwrap();
        }
        let at = |lsn: u64| usize::try_from(lsn).unwrap();
        let segment = encode_segment(&entries[at(first) - 1..at(tip)]);
        let object = layout.segment(first, tip);
        store.put(&object, segment.into()).await.unwrap();

        let node = blank();
        let report = restore_database(&node, &store, &layout).await.unwrap();
        assert_eq!(report.last_lsn, tip);
        let engine_fields = rations::registry::definitions(node.database()).unwrap()[0]
            .attributes
            .len();
        assert_eq!(
            engine_fields,
            if tip == last { 2 } else { 1 },
            "up to {tip}"
        );
        let shop = node.database().collection("shop").unwrap();
        assert_eq!(shop.schema().len(), engine_fields);
        let found = shop
            .query(&Query::new().filter(Filter::eq("color", "red")))
            .unwrap();
        assert_eq!(found.total, 20, "up to {tip}, snapshot: {with_snapshot}");
        // A replica without data gets a snapshot of it, not the log that led here.
        let log = node.database().log_from(1);
        assert_eq!(log.is_none(), tip > before + 1 && tip < last);
    }
}

/// A database that finds its dictionaries in `dictionary_dir`.
fn with_dictionaries(dictionary_dir: Option<PathBuf>) -> Database {
    Database::new(Config {
        log_enabled: true,
        dictionary_dir,
        ..Config::default()
    })
}

/// An engine with a document in the index `shop`, whose analyzer is `japanese`.
fn japanese_shop(dictionary_dir: PathBuf) -> Rations {
    let engine = Rations::over(with_dictionaries(Some(dictionary_dir)));
    let field = IndexField::text("t").analyzer("japanese");
    let index = IndexDefinition::new("shop").prefix("shop:").field(field);
    engine.create_index(&index).unwrap();
    let text = "東京都に住んでいます".as_bytes();
    engine.hash_set("shop:1", &[("t", text)]).unwrap();
    engine
}

/// How many documents of the index `shop` hold the word Tokyo, by the terms of the collection.
fn in_tokyo(db: &Database) -> u64 {
    let word = Query::new().filter(Filter::eq("t", "東京"));
    let found = db.collection("shop").unwrap().query(&word).unwrap();
    found.total
}

/// As [`a_snapshot_without_its_analyzer_is_not_skipped`], for a dictionary that is a file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_without_its_dictionary_is_not_skipped() {
    let there = tokio::task::spawn_blocking(dictionaries).await.unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let layout = Layout::new(&sink_config());
    let older = database();
    older.create_collection("items", schema()).unwrap();
    let source = japanese_shop(there.clone());
    let newest = source.db().latest_lsn();
    for (db, lsn) in [(&older, 1), (source.db(), newest)] {
        let mut bytes = Vec::new();
        db.snapshot_to(&mut bytes).unwrap();
        store
            .put(&layout.snapshot(lsn), bytes.into())
            .await
            .unwrap();
    }
    let before = objects(store.as_ref()).await;
    assert_eq!(before.len(), 2);

    let node = Node::elected(with_dictionaries(Some("/no/such".into())), "without");
    let lease = MemoryElector::new(LEASE);
    let never = Duration::from_secs(3600);
    let mut pod = run_pod(node.with_restore(), &lease, &store, true, never).await;
    wait_until("the refusal", || !pod.node.restore_note().is_empty()).await;
    // Time for more tries, and for a sink that ran to upload (it ticks every 30 ms).
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(pod.node.is_master() && pod.node.is_restoring());
    let note = pod.node.restore_note();
    let path = "/no/such/lindera-ipadic";
    for part in ["retrying", "\"shop\"", "\"japanese\"", path] {
        assert!(note.contains(part), "{part} is not in: {note}");
    }
    assert!(pod.node.database().list_collections().is_empty());
    assert_eq!(objects(store.as_ref()).await, before);
    pod.kill().await;

    let node = Arc::new(Node::new(with_dictionaries(Some(there)), "with"));
    let report = restore_database(&node, store.as_ref(), &layout);
    assert_eq!(report.await.unwrap().last_lsn, newest);
    assert_eq!(in_tokyo(node.database()), 1);
}

/// The two databases that the server makes for itself use the dictionaries of the node: the one that
/// tries a snapshot before older ones are deleted, and the one that tries a restore before it
/// replaces data.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retention_and_restore_use_the_dictionary_directory() {
    let there = tokio::task::spawn_blocking(dictionaries).await.unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let layout = Layout::new(&sink_config());
    let source = japanese_shop(there.clone());
    let mut bytes = Vec::new();
    source.db().snapshot_to(&mut bytes).unwrap();
    let first = layout.snapshot(source.db().latest_lsn());
    store.put(&first, bytes.into()).await.unwrap();

    // The pod restores the index and uploads snapshots, more than it keeps.
    let lease = MemoryElector::new(LEASE);
    let never = Duration::from_secs(3600);
    let node = Node::elected(with_dictionaries(Some(there.clone())), "master");
    let mut pod = run_pod(node.with_restore(), &lease, &store, true, never).await;
    wait_until("the restore", || {
        pod.node.is_master() && !pod.node.is_restoring()
    })
    .await;
    let mut n = 0;
    let deadline = Instant::now() + Duration::from_secs(30);
    while store.head(&first).await.is_ok() {
        assert!(Instant::now() < deadline, "the old snapshot is still there");
        let shop = pod.node.database().collection("shop").unwrap();
        shop.insert(&format!("shop:n{n}"), &[("t", "京都".as_bytes())])
            .unwrap();
        n += 1;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    pod.kill().await;

    // The master is lost. A pod that holds other data, from which nobody may go on, takes its lease
    // after the timeout and replaces that data.
    let db = with_dictionaries(Some(there));
    db.create_collection("items", schema()).unwrap();
    put(&db, 0..10);
    let node = Node::elected(db, "late").with_restore();
    let soon = Duration::from_millis(500);
    let mut pod = run_pod(node, &lease, &store, false, soon).await;
    wait_until("the data to be replaced", || {
        pod.node.is_master() && !pod.node.is_restoring()
    })
    .await;
    assert!(pod.node.database().collection("items").is_err());
    assert_eq!(in_tokyo(pod.node.database()), 1);
    pod.kill().await;
}

// ------------------------------------------------------------------ partitions that were split

/// A cluster with one pod per partition that runs as the server's `main` runs one. Its slot table
/// and its leases are lost with it, unless `tables` is kept.
struct Cluster {
    tables: Arc<MemorySlotStore>,
    store: Arc<dyn ObjectStore>,
    pods: Vec<Pod>,
    /// The pods as Helm knows them.
    layout: Vec<Vec<String>>,
    /// The address of a second pod of partition 0, which is not one of `pods`.
    beside: Option<String>,
}

impl Cluster {
    async fn start(
        store: &Arc<dyn ObjectStore>,
        tables: Arc<MemorySlotStore>,
        partitions: u32,
    ) -> Result<Self, RouterError> {
        let mut cluster = Self {
            tables,
            store: Arc::clone(store),
            pods: Vec::new(),
            layout: Vec::new(),
            beside: None,
        };
        cluster.grow(partitions).await?;
        Ok(cluster)
    }

    /// Adds `count` partitions, as raising `partitions` does, and waits until all serve.
    async fn grow(&mut self, count: u32) -> Result<(), RouterError> {
        self.add_pods(count).await?;
        for pod in &self.pods {
            wait_until("every master to serve", || {
                pod.node.is_master() && !pod.node.is_restoring()
            })
            .await;
        }
        Ok(())
    }

    async fn add_pods(&mut self, count: u32) -> Result<(), RouterError> {
        let mut listeners = Vec::new();
        for _ in 0..count {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let beside = self.beside.clone().filter(|_| self.layout.is_empty());
            self.layout.push([addr].into_iter().chain(beside).collect());
            listeners.push(listener);
        }
        for listener in listeners {
            let pod = self.run(listener, self.pods.len() as u32).await?;
            self.pods.push(pod);
        }
        Ok(())
    }

    /// Runs the pod of `partition` that listens on `listener`, with an empty database.
    async fn run(&self, listener: TcpListener, partition: u32) -> Result<Pod, RouterError> {
        let tables = self.tables.as_ref();
        let table = join_saved_cluster(tables, &self.archive(), partition, &self.layout).await?;
        let router = Router::new(RouterConfig::of_table(partition, &table))?;
        let tables = Arc::clone(&self.tables) as Arc<dyn SlotStore>;
        let router = Arc::new(router.with_store(Arc::clone(&tables)));
        let node = Node::elected(database(), format!("p{partition}"))
            .with_restore()
            .with_router(Arc::clone(&router))
            .with_ack_config(acks_with_lag(Duration::from_secs(5)));
        let lease = MemoryElector::new(LEASE);
        let never = Duration::from_secs(3600);
        let mut pod = run_pod_at(listener, node, &lease, &self.store, true, never, partition).await;
        pod.tasks.push(tokio::spawn(follow_table(router, tables)));
        let splits = run_splits(Arc::clone(&pod.node));
        pod.tasks.push(tokio::spawn(splits));
        Ok(pod)
    }

    /// The pod of `partition` dies with its data, and an empty one at another address takes its
    /// place. Returns once that one serves.
    async fn replace_pod(&mut self, partition: usize) {
        self.pods[partition].kill().await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        self.layout[partition] = vec![listener.local_addr().unwrap().to_string()];
        self.pods[partition] = self.run(listener, partition as u32).await.unwrap();
        let node = Arc::clone(&self.pods[partition].node);
        wait_until("the new master to serve", || {
            node.is_master() && !node.is_restoring()
        })
        .await;
    }

    async fn table(&self) -> SlotTable {
        self.tables.read().await.unwrap().unwrap()
    }

    fn archive(&self) -> TableArchive {
        TableArchive::new(Arc::clone(&self.store), &sink_config())
    }

    /// Waits until the store has the table of the cluster.
    async fn table_is_saved(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let saved = self.archive().newest().await.unwrap();
            if let Some(saved) = saved {
                let table = saved.table(self.table().await.pods().to_vec());
                let held = self.table().await;
                if table.is_ok_and(|table| table.slots() == held.slots()) {
                    return;
                }
            }
            assert!(Instant::now() < deadline, "the table is not saved");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Waits until the partition `to` has slots.
    async fn has_moved(&self, to: u32) {
        let deadline = Instant::now() + Duration::from_secs(60);
        while !self.table().await.holders().contains(&to) {
            assert!(Instant::now() < deadline, "the slots do not move");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Waits until no partition has records of another one, and the store has everything.
    async fn is_settled(&self) {
        self.table_is_saved().await;
        let table = self.table().await;
        wait_until(
            "the moved records to go and the uploads to catch up",
            || {
                (0..).zip(&self.pods).all(|(partition, pod)| {
                    let db = pod.node.database();
                    numbers(db)
                        .keys()
                        .all(|k| table.partition_of(k) == partition)
                        && pod.node.last_uploaded_lsn() == db.latest_lsn()
                })
            },
        )
        .await;
    }

    /// Creates the collection and stores `k0` to `k<count>`, which hold their number.
    async fn fill(&self, count: u32) {
        let url = format!("http://{}", self.pods[0].addr);
        let create = pb::CreateCollectionRequest {
            name: "items".into(),
            ..Default::default()
        };
        let mut admin = AdminClient::connect(url).await.unwrap();
        admin.create_collection(create).await.unwrap();
        let mut data = self.pods[0].data().await;
        for n in 0..count {
            data.insert(numbered(&format!("k{n}"), n)).await.unwrap();
        }
    }

    /// Fails unless the cluster answers with `k0` to `k<count>` as [`fill`](Self::fill) stored them.
    async fn has_all(&self, count: u32) {
        let mut data = self.pods[0].data().await;
        for n in 0..count {
            let get = pb::GetRequest {
                collection: "items".into(),
                key: format!("k{n}"),
                ..Default::default()
            };
            let found = data.get(get).await.unwrap().into_inner();
            assert_eq!(found.fields, numbered("", n).fields, "k{n}");
        }
    }

    async fn kill(&mut self) {
        for pod in &mut self.pods {
            pod.kill().await;
        }
    }
}

fn numbered(key: &str, n: u32) -> pb::InsertRequest {
    pb::InsertRequest {
        fields: vec![pb::Field {
            name: "n".into(),
            value: n.to_string().into_bytes(),
        }],
        ..insert_request(key)
    }
}

/// The records that `db` holds, those that are to be deleted included, with their numbers.
fn numbers(db: &Database) -> BTreeMap<String, u32> {
    let mut found = BTreeMap::new();
    let Ok(items) = db.collection("items") else {
        return found;
    };
    let items = items.with_leaving();
    for shard in 0..items.shard_count() {
        let mut from = Some(Default::default());
        while let Some(at) = from {
            let (keys, next) = items.scan_keys(shard, at, 1000).unwrap();
            from = next;
            for key in keys {
                let Some(fields) = items.get(&key) else {
                    continue;
                };
                let n = std::str::from_utf8(&fields[0].1).unwrap().parse().unwrap();
                found.insert(key.to_string(), n);
            }
        }
    }
    found
}

/// What a new cluster finds in `state`, a store that a cluster of 2 or 3 partitions left.
async fn restorable(state: InMemory) -> BTreeMap<String, u32> {
    let store: Arc<dyn ObjectStore> = Arc::new(state);
    let archive = TableArchive::new(Arc::clone(&store), &sink_config());
    let saved = archive.newest().await.unwrap().expect("a saved table");
    let pods = vec![vec!["127.0.0.1:1".to_owned()]; saved.partitions() as usize];
    let table = saved.table(pods).unwrap();
    let mut found = BTreeMap::new();
    for partition in 0..table.partitions() {
        let router = Router::new(RouterConfig::of_table(partition, &table)).unwrap();
        let node = Arc::new(Node::new(database(), "new").with_router(Arc::new(router)));
        let layout = Layout::new(&SinkConfig {
            partition,
            ..sink_config()
        });
        // Not refused either, also where the partition has no slot yet.
        restore_database(&node, store.as_ref(), &layout)
            .await
            .unwrap();
        let held = numbers(node.database()).into_iter();
        found.extend(held.filter(|(key, _)| table.partition_of(key) == partition));
    }
    found
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_written_after_a_split_restores() {
    const KEYS: u32 = 300;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut old = Cluster::start(&store, Arc::default(), 2).await.unwrap();
    old.fill(KEYS).await;
    old.grow(1).await.unwrap();
    old.has_moved(2).await;
    old.is_settled().await;
    let slots = old.table().await.slots().to_vec();
    old.kill().await;

    let mut new = Cluster::start(&store, Arc::default(), 3).await.unwrap();
    assert_eq!(new.table().await.slots(), slots);
    new.has_all(KEYS).await;
    for pod in &new.pods {
        assert_eq!(pod.node.generation(), 2);
    }
    new.kill().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_refuses_another_number_of_partitions() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut old = Cluster::start(&store, Arc::default(), 2).await.unwrap();
    old.fill(50).await;
    old.grow(1).await.unwrap();
    old.has_moved(2).await;
    old.is_settled().await;
    old.kill().await;
    let before = objects(store.as_ref()).await;

    // The number from before the split, one that divides it, and one too many.
    let archive = TableArchive::new(Arc::clone(&store), &sink_config());
    for partitions in [1, 2, 4] {
        let tables = MemorySlotStore::default();
        let layout = vec![vec!["127.0.0.1:1".to_owned()]; partitions];
        for partition in 0..partitions as u32 {
            let joined = join_saved_cluster(&tables, &archive, partition, &layout).await;
            let why = joined.unwrap_err().to_string();
            assert!(why.contains("set `partitions` to 3"), "{why}");
        }
        // Nothing is left that the right number would have to undo.
        assert_eq!(tables.read().await.unwrap(), None);
    }
    assert_eq!(objects(store.as_ref()).await, before);
    let mut new = Cluster::start(&store, Arc::default(), 3).await.unwrap();
    new.has_all(50).await;
    new.kill().await;
}

/// Everything may be lost at any moment: whatever the store held then, a new cluster finds no less
/// than one that had started a moment before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_store_is_whole_at_every_step_of_a_split() {
    const KEYS: u32 = 200;
    let flaky = Arc::new(Flaky::default());
    let store: Arc<dyn ObjectStore> = Arc::clone(&flaky) as _;
    let mut cluster = Cluster::start(&store, Arc::default(), 2).await.unwrap();
    cluster.fill(KEYS).await;
    cluster.is_settled().await;
    *flaky.states.lock() = Some(Vec::new());

    // Writes go on all the time, to keys that move and to others.
    let writes = Arc::new(AtomicU32::new(0));
    let (mut data, count) = (cluster.pods[0].data().await, Arc::clone(&writes));
    let writer = tokio::spawn(async move {
        for n in 0..=u32::MAX {
            let key = format!("w{}", n % 40);
            data.insert(numbered(&key, n)).await.unwrap();
            count.store(n, Ordering::Relaxed);
            tokio::time::sleep(Duration::from_millis(3)).await;
        }
    });

    // The copy does not get into the store: the slots stay, and the writes go on.
    *flaky.refused.lock() = Some("/p2/");
    cluster.grow(1).await.unwrap();
    wait_until("a hand-over that waits for the store", || {
        cluster.pods[2].node.upload_errors() > 0
    })
    .await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(cluster.table().await.holders(), [0, 1]);
    // Counted only now, so writes that stopped at any time before are found. A busy machine
    // writes slowly, so there is no rate to keep.
    let written = writes.load(Ordering::Relaxed);
    wait_until("more writes while the hand-over is held up", || {
        writes.load(Ordering::Relaxed) > written + 50
    })
    .await;
    assert_eq!(cluster.table().await.holders(), [0, 1]);

    // The slots move, but the store does not take the new table: nothing is deleted, and what
    // the new partition writes does not count as uploaded.
    *flaky.refused.lock() = Some("/slots/");
    cluster.has_moved(2).await;
    let table = cluster.table().await;
    let from = cluster.pods[..2]
        .iter()
        .map(|pod| numbers(pod.node.database()));
    let kept = from.map(|held| {
        let moved = held.keys().filter(|key| table.partition_of(key) == 2);
        moved.count()
    });
    assert!(kept.sum::<usize>() > 0);
    let new = &cluster.pods[2].node;
    let uploaded = new.last_uploaded_lsn();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let latest = new.database().latest_lsn();
    assert!(new.last_uploaded_lsn() == uploaded && latest > uploaded);
    let gone = |partition: usize| {
        let held = numbers(cluster.pods[partition].node.database());
        !held.keys().any(|key| table.partition_of(key) == 2)
    };
    assert!(!(gone(0) && gone(1)), "deleted before the table was saved");

    *flaky.refused.lock() = None;
    cluster.table_is_saved().await;
    wait_until("the moved records to go", || gone(0) && gone(1)).await;
    writer.abort();
    let _ = writer.await;
    cluster.is_settled().await;
    cluster.kill().await;

    let states = flaky.states.lock().take().unwrap();
    assert!(states.len() > 20);
    let mut before = BTreeMap::new();
    for (at, state) in states.into_iter().enumerate() {
        let found = restorable(state).await;
        for n in 0..KEYS {
            assert_eq!(found.get(&format!("k{n}")), Some(&n), "k{n} at {at}");
        }
        for (key, n) in &before {
            assert!(found.get(key) >= Some(n), "{key} at {at}");
        }
        before = found;
    }
    assert!(before.len() == KEYS as usize + 40);
}

/// The master of the old partition (0) or of the new one (2) dies after the slots have moved, while the
/// store does not take the new table.
async fn a_master_dies_before_the_table_is_saved(partition: usize) {
    const KEYS: u32 = 200;
    let flaky = Arc::new(Flaky::default());
    let store: Arc<dyn ObjectStore> = Arc::clone(&flaky) as _;
    let mut cluster = Cluster::start(&store, Arc::default(), 2).await.unwrap();
    cluster.fill(KEYS).await;
    cluster.is_settled().await;
    *flaky.states.lock() = Some(Vec::new());
    *flaky.refused.lock() = Some("/slots/");
    cluster.grow(1).await.unwrap();
    cluster.has_moved(2).await;
    let table = cluster.table().await;
    let moved = |pod: &Pod| -> Vec<String> {
        let held = numbers(pod.node.database()).into_keys();
        held.filter(|key| table.partition_of(key) == 2).collect()
    };
    let all = (0..KEYS).map(|n| format!("k{n}"));
    let mut all: Vec<String> = all.filter(|key| table.partition_of(key) == 2).collect();
    all.sort();
    // As full as the other one, so the first is split.
    assert_eq!(moved(&cluster.pods[0]), all);

    cluster.replace_pod(partition).await;
    // The new master has them from its partition's own part of the store.
    assert_eq!(cluster.pods[partition].node.generation(), 2);
    assert_eq!(moved(&cluster.pods[partition]), all);
    // Time to delete, if anything would.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        moved(&cluster.pods[0]),
        all,
        "deleted before the table was saved"
    );
    assert_eq!(moved(&cluster.pods[2]), all);
    cluster.has_all(KEYS).await;

    *flaky.refused.lock() = None;
    // This includes that the moved records go.
    cluster.is_settled().await;
    assert!(moved(&cluster.pods[0]).is_empty());
    cluster.has_all(KEYS).await;
    cluster.kill().await;

    let states = flaky.states.lock().take().unwrap();
    for (at, state) in states.into_iter().enumerate() {
        let found = restorable(state).await;
        for n in 0..KEYS {
            assert_eq!(found.get(&format!("k{n}")), Some(&n), "k{n} at {at}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_old_master_dies_before_the_table_is_saved() {
    a_master_dies_before_the_table_is_saved(0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_new_master_dies_before_the_table_is_saved() {
    a_master_dies_before_the_table_is_saved(2).await;
}

/// A pod that only answers whether a split can begin, as a replica does whose version knows splits
/// but saves no slot table, until it is `upgraded`.
#[derive(Default)]
struct OldPod {
    upgraded: Arc<AtomicBool>,
    asked: Arc<AtomicU32>,
}

#[tonic::async_trait]
impl Replication for OldPod {
    type StreamStream = BoxStream<'static, Result<pb::ReplicationMessage, Status>>;
    type CopySlotsStream = Self::StreamStream;

    async fn split_check(
        &self,
        _: Request<pb::SplitCheckRequest>,
    ) -> Result<Response<pb::SplitCheckReply>, Status> {
        self.asked.fetch_add(1, Ordering::Relaxed);
        Ok(Response::new(pb::SplitCheckReply {
            ready: true,
            saves_table: self.upgraded.load(Ordering::Relaxed),
            ..Default::default()
        }))
    }

    async fn stream(
        &self,
        _: Request<pb::ReplicationRequest>,
    ) -> Result<Response<Self::StreamStream>, Status> {
        Err(Status::failed_precondition("a replica"))
    }

    async fn report_applied(
        &self,
        _: Request<pb::AppliedReport>,
    ) -> Result<Response<pb::AppliedAck>, Status> {
        Err(Status::failed_precondition("a replica"))
    }

    async fn copy_step(
        &self,
        _: Request<pb::CopyStepRequest>,
    ) -> Result<Response<pb::CopyStepReply>, Status> {
        Err(Status::failed_precondition("a replica"))
    }

    async fn copy_slots(
        &self,
        _: Request<pb::CopySlotsRequest>,
    ) -> Result<Response<Self::CopySlotsStream>, Status> {
        Err(Status::failed_precondition("a replica"))
    }
}

/// A rolling upgrade: while one pod may still lead and delete what it hands over at once, the store
/// gets no table, which could soon be a wrong one, and no split begins.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_pod_holds_back_the_first_saved_table_and_splits() {
    const KEYS: u32 = 100;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let old = OldPod::default();
    let (upgraded, asked) = (Arc::clone(&old.upgraded), Arc::clone(&old.asked));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let old_addr = listener.local_addr().unwrap().to_string();
    let server = tonic::transport::Server::builder().add_service(ReplicationServer::new(old));
    let serving = tokio::spawn(
        server.serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let mut cluster = Cluster {
        tables: Arc::default(),
        store: Arc::clone(&store),
        pods: Vec::new(),
        layout: Vec::new(),
        beside: Some(old_addr),
    };
    cluster.grow(2).await.unwrap();
    cluster.fill(KEYS).await;
    cluster.grow(1).await.unwrap();
    let before = asked.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert!(asked.load(Ordering::Relaxed) > before);
    assert_eq!(cluster.archive().newest().await.unwrap(), None);
    let table = cluster.table().await;
    assert!(table.split().is_none() && table.holders() == [0, 1]);

    upgraded.store(true, Ordering::Relaxed);
    cluster.has_moved(2).await;
    cluster.is_settled().await;
    cluster.has_all(KEYS).await;
    cluster.kill().await;
    serving.abort();
}

/// The slots have moved, but no version so far saved a table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_split_before_saves_its_table() {
    const KEYS: u32 = 100;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut old = Cluster::start(&store, Arc::default(), 2).await.unwrap();
    old.fill(KEYS).await;
    old.grow(1).await.unwrap();
    old.has_moved(2).await;
    old.is_settled().await;
    old.kill().await;
    for (path, _) in objects(store.as_ref()).await {
        if path.as_ref().contains("/slots/") {
            store.delete(&path).await.unwrap();
        }
    }
    let archive = old.archive();
    assert_eq!(archive.newest().await.unwrap(), None);

    // The upgrade keeps the table of the cluster. Its pods have new addresses here.
    let mut upgraded = Cluster::start(&store, Arc::clone(&old.tables), 3)
        .await
        .unwrap();
    upgraded.table_is_saved().await;
    upgraded.kill().await;
    let mut new = Cluster::start(&store, Arc::default(), 3).await.unwrap();
    new.has_all(KEYS).await;
    new.kill().await;
}

/// A store without a saved table, and a cluster with the wrong number of partitions: some of its
/// partitions refuse the data and the others start empty. The right number must still work later.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cluster_that_refuses_its_data_saves_no_table() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut old = Cluster::start(&store, Arc::default(), 2).await.unwrap();
    old.fill(50).await;
    old.is_settled().await;
    old.kill().await;
    for (path, _) in objects(store.as_ref()).await {
        if path.as_ref().contains("/slots/") {
            store.delete(&path).await.unwrap();
        }
    }
    let mut wrong = Cluster {
        tables: Arc::default(),
        store: Arc::clone(&store),
        pods: Vec::new(),
        layout: Vec::new(),
        beside: None,
    };
    wrong.add_pods(3).await.unwrap();
    // The last partition finds nothing in the store.
    let last = Arc::clone(&wrong.pods[2].node);
    wait_until("the last partition to serve", || {
        last.is_master() && !last.is_restoring()
    })
    .await;
    wait_until("the refusals", || {
        let mut pods = wrong.pods[..2].iter();
        pods.all(|pod| pod.node.restore_note().contains("keep the snapshots"))
    })
    .await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(wrong.archive().newest().await.unwrap(), None);
    wrong.kill().await;
    let mut new = Cluster::start(&store, Arc::default(), 2).await.unwrap();
    new.has_all(50).await;
    new.table_is_saved().await;
    new.kill().await;
}

/// Synonym groups that are set, replaced and deleted around the snapshot: a restore up to any
/// entry has the groups the source had there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_has_the_synonym_groups_of_every_point() {
    let layout = Layout::new(&sink_config());
    let source = Rations::over(database());
    let index = IndexDefinition::new("shop").field(IndexField::text("color"));
    source.create_index(&index).unwrap();
    source
        .hash_set("k", &[("color", b"crimson".as_slice())])
        .unwrap();
    source
        .set_synonym_group("shop", "zuerst", &["red", "crimson"])
        .unwrap();
    let snapshot = source.db().latest_lsn();
    let mut bytes = Vec::new();
    source.db().snapshot_to(&mut bytes).unwrap();

    let mut states = vec![(snapshot, source.synonym_groups("shop").unwrap())];
    let mut after = |source: &Rations| {
        let groups = source.synonym_groups("shop").unwrap();
        states.push((source.db().latest_lsn(), groups));
    };
    let words = ["grün", "green"];
    source.set_synonym_group("shop", "né", &words).unwrap();
    after(&source);
    source
        .alter_index("shop", &[IndexField::numeric("n")])
        .unwrap();
    after(&source);
    source
        .set_synonym_group("shop", "zuerst", &["red"])
        .unwrap();
    after(&source);
    source.delete_synonym_group("shop", "né").unwrap();
    after(&source);
    source.delete_synonym_group("shop", "zuerst").unwrap();
    after(&source);

    let entries = source.db().log_from(1).unwrap();
    for (tip, groups) in states {
        let store = InMemory::new();
        let object = layout.snapshot(snapshot);
        store.put(&object, bytes.clone().into()).await.unwrap();
        let at = |lsn: u64| usize::try_from(lsn).unwrap();
        if tip > snapshot {
            let segment = encode_segment(&entries[at(snapshot)..at(tip)]);
            let object = layout.segment(snapshot + 1, tip);
            store.put(&object, segment.into()).await.unwrap();
        }
        let node = blank();
        let report = restore_database(&node, &store, &layout).await.unwrap();
        assert_eq!(report.last_lsn, tip);
        let def = &rations::registry::definitions(node.database()).unwrap()[0];
        assert_eq!(def.synonyms.groups(), groups, "up to {tip}");
    }
}

/// A replica that joins after the log that made the groups is gone gets them by a full sync,
/// follows the next changes and has them when it takes over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_replica_gets_the_synonym_groups_by_a_full_sync() {
    let lease = MemoryElector::new(LEASE);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let small_log = |name: &str| {
        let db = Database::new(Config {
            log_enabled: true,
            log_buffer_bytes: 4096,
            ..Config::default()
        });
        Node::elected(db, name)
            .with_restore()
            .with_ack_config(acks_with_lag(Duration::from_secs(5)))
    };
    let orphan = Duration::from_secs(3600);
    let mut a = run_pod(small_log("a"), &lease, &store, false, orphan).await;
    wait_until("a serving master", || {
        a.node.is_master() && !a.node.is_restoring()
    })
    .await;
    use rations::registry::{delete_synonym_group, set_synonym_group};
    let db = a.node.database();
    let mut client = RationsClient::connect(format!("http://{}", a.addr))
        .await
        .unwrap();
    let field = pb::IndexField {
        name: "color".into(),
        r#type: pb::IndexFieldType::Text.into(),
        ..Default::default()
    };
    let definition = pb::CreateIndexRequest {
        name: "shop".into(),
        prefixes: vec!["k".into()],
        fields: vec![field],
        ..Default::default()
    };
    client.create_index(definition).await.unwrap();
    for i in 0..200 {
        let word = format!("w{i}");
        let words = vec![word, "crimson".to_owned()];
        set_synonym_group(db, "shop", &format!("g{}", i % 9), words).unwrap();
    }
    assert!(a.node.database().log_from(1).is_none(), "the log is whole");

    let b = run_pod(small_log("b"), &lease, &store, false, orphan).await;
    let groups = |node: &Node| {
        let defs = rations::registry::definitions(node.database()).unwrap();
        defs.first().map(|d| d.synonyms.groups().to_vec())
    };
    wait_until("the replica to sync", || {
        b.node.is_synced() && groups(&b.node) == groups(&a.node)
    })
    .await;
    delete_synonym_group(db, "shop", "g3").unwrap();
    let words = vec!["red".to_owned(), "crimson".to_owned()];
    set_synonym_group(db, "shop", "after", words).unwrap();
    wait_until("the replica to follow", || {
        b.node.is_eligible() && groups(&b.node) == groups(&a.node)
    })
    .await;
    let want = groups(&a.node);
    a.settle().await;
    a.kill().await;
    wait_until("the replica to lead", || {
        b.node.is_master() && !b.node.is_restoring()
    })
    .await;
    assert_eq!(groups(&b.node), want);
    assert_eq!(want.unwrap().len(), 9);
}
