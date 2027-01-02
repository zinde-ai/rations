//! Leader election and failover over real servers in one process, with the
//! in-memory lease. A pod is "killed" by stopping its election and its server; a pod is
//! "partitioned" by cutting it off from the lease only.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations};
use rations::schema::Schema;
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::{self, Acks};
use rations_server::{
    follow_master, run_election, serve, shutdown_master, AckConfig, AckLevel, ElectionConfig,
    ElectionError, Holder, Intent, LeaderElector, LeaseState, MemoryElector, Node, Router,
    RouterConfig, DRAIN_MAX,
};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::Code;

mod failover_pods;
mod second_restart;
mod support;

use support::typed_seed::{create_index, hash_set, numeric, tag, IndexSpec};

/// How long a lease lasts and how often pods renew it, in these tests.
const LEASE: Duration = Duration::from_millis(800);
const RENEW: Duration = Duration::from_millis(100);
/// Scheduling slack allowed on top of the bound the spec gives.
const SLACK: Duration = Duration::from_millis(500);
/// How long a master that is about to be killed goes on without renewing: its replicas report a
/// few times meanwhile, so their verdicts name its last renewal. A master that dies before that is
/// not replaced (docs/SPEC.md, section 8.3).
const SETTLE: Duration = Duration::from_millis(300);

/// One running pod: a server, its election and its replication follower.
struct Pod {
    name: String,
    holder: Holder,
    node: Arc<Node>,
    addr: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    server: Option<JoinHandle<()>>,
    election: JoinHandle<()>,
    follower: JoinHandle<()>,
    /// Set by [`Pod::kill`], for the [`stalling_link`] of the pod.
    killed: Arc<AtomicBool>,
}

impl Pod {
    async fn data(&self) -> DataClient<tonic::transport::Channel> {
        DataClient::connect(format!("http://{}", self.addr))
            .await
            .unwrap()
    }

    async fn admin(&self) -> AdminClient<tonic::transport::Channel> {
        AdminClient::connect(format!("http://{}", self.addr))
            .await
            .unwrap()
    }

    /// This pod as the typed seeding helpers take it.
    fn seeding(&self) -> support::Pod {
        support::Pod {
            node: Arc::clone(&self.node),
            grpc: self.addr,
        }
    }

    fn has(&self, key: &str) -> bool {
        self.node
            .database()
            .collection("a")
            .is_ok_and(|c| c.get(key).is_some())
    }

    /// Stops the pod for good: no more renewals, and its server shuts down in the
    /// background (it may still finish calls for a moment, but its lease runs out).
    fn kill(&mut self) {
        self.election.abort();
        if self.node.is_master() {
            std::thread::sleep(SETTLE);
        }
        self.follower.abort();
        // Before the server frees its port.
        self.killed.store(true, Ordering::SeqCst);
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(server) = self.server.take() {
            tokio::spawn(async move {
                let _ = tokio::time::timeout(Duration::from_secs(10), server).await;
            });
        }
    }
}

fn acks() -> AckConfig {
    AckConfig {
        default_acks: AckLevel::Leader,
        min_insync_replicas: 1,
        replica_lag_max: Duration::from_secs(5),
        ack_timeout: Duration::from_secs(2),
    }
}

async fn start_pod(name: &str, lease: &Arc<MemoryElector>) -> Pod {
    start_pod_with(name, lease, None, Duration::from_secs(3600)).await
}

/// A pod whose database lives in `snapshots` (opened from the newest snapshot there, T067),
/// and that takes over an orphaned partition after `orphan_after`.
async fn start_pod_with(
    name: &str,
    lease: &Arc<MemoryElector>,
    snapshots: Option<&std::path::Path>,
    orphan_after: Duration,
) -> Pod {
    start_pod_of(name, lease, snapshots, orphan_after, None, None).await
}

/// Forwards connections to `target`, but only the first `bytes` of what it answers on each:
/// then the connection stays open and silent. Once `killed` is set it closes new connections: the
/// port of the dead pod may by then be that of another test's pod.
async fn stalling_link(target: SocketAddr, bytes: u64, killed: Arc<AtomicBool>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            if killed.load(Ordering::SeqCst) {
                continue;
            }
            tokio::spawn(async move {
                let Ok(upstream) = TcpStream::connect(target).await else {
                    return;
                };
                let (mut from_client, mut to_client) = client.into_split();
                let (from_upstream, mut to_upstream) = upstream.into_split();
                let mut answer = from_upstream.take(bytes);
                let _ = tokio::join!(
                    tokio::io::copy(&mut from_client, &mut to_upstream),
                    tokio::io::copy(&mut answer, &mut to_client),
                );
            });
        }
    });
    addr
}

/// As [`start_pod_with`], for a pod that routes with `router`. With `stall_after`, the other
/// pods reach it through a [`stalling_link`] of that many bytes.
async fn start_pod_of(
    name: &str,
    lease: &Arc<MemoryElector>,
    snapshots: Option<&std::path::Path>,
    orphan_after: Duration,
    router: Option<Router>,
    stall_after: Option<u64>,
) -> Pod {
    let opened = open_pod(name, snapshots, router, stall_after).await;
    opened.join(lease, orphan_after)
}

/// A pod that serves what it loaded, and neither takes part in the election nor follows yet.
struct OpenPod {
    name: String,
    holder: Holder,
    node: Arc<Node>,
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    server: JoinHandle<()>,
    killed: Arc<AtomicBool>,
}

impl OpenPod {
    /// Starts the pod's election and its replication follower.
    fn join(self, lease: &Arc<MemoryElector>, orphan_after: Duration) -> Pod {
        let election = tokio::spawn(run_election(
            Arc::clone(&self.node),
            Arc::clone(lease) as _,
            self.holder.clone(),
            ElectionConfig {
                lease_duration: LEASE,
                renew_interval: RENEW,
                orphan_restore_after: orphan_after,
            },
        ));
        let follower = tokio::spawn(follow_master(Arc::clone(&self.node)));
        Pod {
            name: self.name,
            holder: self.holder,
            node: self.node,
            addr: self.addr,
            stop: Some(self.stop),
            server: Some(self.server),
            election,
            follower,
            killed: self.killed,
        }
    }
}

/// The first half of [`start_pod_of`]: [`OpenPod::join`] is the second.
async fn open_pod(
    name: &str,
    snapshots: Option<&std::path::Path>,
    router: Option<Router>,
    stall_after: Option<u64>,
) -> OpenPod {
    let history = rations_server::History::default();
    let config = Config {
        log_enabled: true,
        snapshot_dir: snapshots.map(std::path::Path::to_path_buf),
        snapshot_interval: None,
        snapshot_tag: Some(history.tag()),
        keep_due: true,
        ..Config::default()
    };
    let db = if snapshots.is_some() {
        Database::open(config).unwrap()
    } else {
        Database::new(config)
    };
    let node = Node::elected(db, name)
        .with_history(history)
        .with_ack_config(acks());
    let node = Arc::new(match router {
        Some(router) => node.with_router(Arc::new(router)),
        None => node,
    });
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
    let killed = Arc::new(AtomicBool::new(false));
    let advertised = match stall_after {
        Some(bytes) => stalling_link(addr, bytes, Arc::clone(&killed)).await,
        None => addr,
    };
    let holder = Holder::new(name, advertised.to_string());
    OpenPod {
        name: name.to_owned(),
        holder,
        node,
        addr,
        stop,
        server,
        killed,
    }
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn insert(key: &str, acks: Acks) -> pb::InsertRequest {
    pb::InsertRequest {
        collection: "a".into(),
        key: key.into(),
        fields: vec![pb::Field {
            name: "color".into(),
            value: b"red".to_vec(),
        }],
        acks: acks as i32,
        ..Default::default()
    }
}

fn unix_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

/// The pods that are masters now and whose lease is current.
fn masters(pods: &[&Pod]) -> Vec<String> {
    pods.iter()
        .filter(|p| p.node.is_master())
        .map(|p| p.name.clone())
        .collect()
}

/// Starts `a` (waiting until it is the master of term 1, with collection `a`), then `b`
/// and `c` (waiting until the master sees both in sync).
async fn cluster(lease: &Arc<MemoryElector>) -> (Pod, Pod, Pod) {
    let a = start_pod("a", lease).await;
    wait_until("a to become the master", || a.node.is_master()).await;
    a.node
        .database()
        .create_collection("a", Schema::new().text("color"))
        .unwrap();
    let b = start_pod("b", lease).await;
    let c = start_pod("c", lease).await;
    wait_for_replicas(&a, &[&b, &c]).await;
    (a, b, c)
}

// An ALL write requires the master to have received the replicas' progress reports.
async fn wait_for_replicas(master: &Pod, replicas: &[&Pod]) {
    let mut status = master.admin().await;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let reply = status
            .cluster_status(pb::ClusterStatusRequest::default())
            .await
            .unwrap()
            .into_inner();
        let in_sync = reply.partitions[0]
            .replicas
            .iter()
            .filter(|r| r.in_sync)
            .count();
        if in_sync == replicas.len() && replicas.iter().all(|pod| pod.node.is_eligible()) {
            break;
        }
        assert!(Instant::now() < deadline, "replicas never got in sync");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A client that writes `k0`, `k1`, ... with `acks=ALL`, trying every pod until one takes
/// the write, and remembers each acknowledged key with the generation in its response.
struct Workload {
    acked: Arc<Mutex<Vec<(String, u64)>>>,
    stop: Arc<AtomicBool>,
    task: JoinHandle<()>,
}

impl Workload {
    fn start(addrs: Vec<SocketAddr>) -> Self {
        let acked = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let (log, halt) = (Arc::clone(&acked), Arc::clone(&stop));
        let task = tokio::spawn(async move {
            let mut next = 0usize;
            'keys: for i in 0.. {
                let key = format!("k{i}");
                loop {
                    if halt.load(Ordering::Relaxed) {
                        break 'keys;
                    }
                    for offset in 0..addrs.len() {
                        let addr = addrs[(next + offset) % addrs.len()];
                        let attempt = async {
                            let mut client =
                                DataClient::connect(format!("http://{addr}")).await.ok()?;
                            client.insert(insert(&key, Acks::All)).await.ok()
                        };
                        if let Ok(Some(reply)) =
                            tokio::time::timeout(Duration::from_secs(3), attempt).await
                        {
                            let generation = reply.into_inner().generations[0].generation;
                            log.lock().push((key.clone(), generation));
                            next = (next + offset) % addrs.len();
                            continue 'keys;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        });
        Self { acked, stop, task }
    }

    fn count(&self) -> usize {
        self.acked.lock().len()
    }

    async fn finish(self) -> Vec<(String, u64)> {
        self.stop.store(true, Ordering::Relaxed);
        self.task.await.unwrap();
        let acked = self.acked.lock().clone();
        acked
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_takes_over_when_the_master_dies_and_no_acked_write_is_lost() {
    let lease = MemoryElector::new(LEASE);
    let (mut a, b, c) = cluster(&lease).await;
    assert_eq!((a.node.term(), a.node.generation()), (1, 1));

    let work = Workload::start(vec![a.addr, b.addr, c.addr]);
    wait_until("30 acked writes", || work.count() >= 30).await;

    // The master dies in the middle of the workload.
    let killed_at = Instant::now();
    let killed_ms = unix_ms();
    a.kill();
    let survivors = [&b, &c];
    wait_until("a replica to become the master", || {
        !masters(&survivors).is_empty()
    })
    .await;
    let took = killed_at.elapsed();
    assert!(
        took <= LEASE + RENEW + SLACK,
        "failover took {took:?}, more than lease {LEASE:?} + renew {RENEW:?}"
    );
    let new = survivors.iter().find(|p| p.node.is_master()).unwrap();
    let other = survivors.iter().find(|p| !p.node.is_master()).unwrap();
    assert_eq!(new.node.term(), 2);

    // The workload carries on against the new master, once the other replica has resynced
    // and `ALL` has two pods to wait for.
    let before = work.count();
    wait_until("writes to go through the new master", || {
        work.count() >= before + 30
    })
    .await;
    let acked = work.finish().await;

    // Every write that was acknowledged is on the new master, and in the end on the other
    // replica too.
    for (key, _) in &acked {
        assert!(new.has(key), "the new master lost acknowledged {key}");
    }
    wait_until("the other replica to catch up", || {
        other.node.is_synced() && acked.iter().all(|(key, _)| other.has(key))
    })
    .await;

    // Responses carry the new generation from the failover on.
    assert_eq!(acked.first().unwrap().1, 1);
    assert_eq!(acked.last().unwrap().1, 2);
    let reply = new
        .data()
        .await
        .insert(insert("after", Acks::Leader))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(reply.generations[0].generation, 2);

    // ClusterStatus names the failover and when it happened; the replica agrees.
    for pod in [new, other] {
        let status = pod
            .admin()
            .await
            .cluster_status(pb::ClusterStatusRequest::default())
            .await
            .unwrap()
            .into_inner();
        let partition = &status.partitions[0];
        assert_eq!(partition.generation, 2, "{}", pod.name);
        assert_eq!(partition.last_change_reason, "failover", "{}", pod.name);
        assert!(
            partition.last_change_unix_ms >= killed_ms
                && partition.last_change_unix_ms <= unix_ms(),
            "{}: failover time {} not in [{killed_ms}, now]",
            pod.name,
            partition.last_change_unix_ms
        );
        assert_eq!(partition.master, new.name, "{}", pod.name);
    }

    // One master per term.
    assert_eq!(
        lease.terms(),
        vec![(1, "a".to_owned()), (2, new.name.clone())]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_master_that_cannot_renew_stops_writing_and_rejoins_as_a_replica() {
    let lease = MemoryElector::new(LEASE);
    let (a, b, c) = cluster(&lease).await;
    let mut to_a = a.data().await;
    for i in 0..20 {
        to_a.insert(insert(&format!("k{i}"), Acks::All))
            .await
            .unwrap();
    }

    // a loses its connection to the lease (not to its clients or peers).
    let cut_at = Instant::now();
    lease.cut_off("a");
    let fenced = loop {
        match to_a.insert(insert("late", Acks::Leader)).await {
            Ok(_) => {
                assert!(cut_at.elapsed() <= LEASE + SLACK, "a kept writing");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(status) => break status,
        }
    };
    assert_eq!(fenced.code(), Code::Unavailable, "{fenced:?}");
    assert!(
        cut_at.elapsed() <= LEASE + SLACK,
        "a stopped writing after {:?}",
        cut_at.elapsed()
    );

    // Another pod takes the next term; a stays fenced, so two pods never take writes in
    // the same term.
    let others = [&b, &c];
    wait_until("another pod to become the master", || {
        !masters(&others).is_empty()
    })
    .await;
    let new = others.iter().find(|p| p.node.is_master()).unwrap();
    let other = others.iter().find(|p| !p.node.is_master()).unwrap();
    assert_eq!((a.node.term(), new.node.term()), (1, 2));
    let err = to_a.insert(insert("late", Acks::Leader)).await.unwrap_err();
    assert_eq!(err.code(), Code::Unavailable);
    new.data()
        .await
        .insert(insert("on-the-new-master", Acks::Leader))
        .await
        .unwrap();

    // An entry a took before it was fenced, which the new master never had.
    a.node
        .database()
        .collection("a")
        .unwrap()
        .insert("diverged", &[("color", b"red")])
        .unwrap();
    assert!(!new.has("diverged"));

    // a reaches the lease again: it sees the higher term, becomes a replica of the new
    // master and gets a full sync that discards what only it had.
    lease.restore("a");
    wait_until("a to rejoin as a replica", || {
        a.node.is_replica() && a.node.is_synced() && a.has("on-the-new-master")
    })
    .await;
    assert!(!a.has("diverged"), "the old term's entry survived");
    assert!(a.node.full_syncs() >= 1);
    for i in 0..20 {
        assert!(a.has(&format!("k{i}")));
    }
    let err = to_a
        .insert(insert("again", Acks::Leader))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);
    assert_eq!((a.node.term(), a.node.generation()), (2, 2));
    let status = a
        .admin()
        .await
        .cluster_status(pb::ClusterStatusRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(status.partitions[0].master, new.name);
    assert_eq!(status.partitions[0].last_change_reason, "failover");
    assert!(other.node.is_replica());

    // And a is now in sync with the new master, ready for ALL writes.
    wait_until("ALL writes to see two replicas", || a.node.is_eligible()).await;
    new.data()
        .await
        .insert(insert("all", Acks::All))
        .await
        .unwrap();
    assert!(a.has("all") && other.has("all"));
    assert_eq!(
        lease.terms(),
        vec![(1, "a".to_owned()), (2, new.name.clone())]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_master_refuses_streams_and_reports_of_another_term() {
    let lease = MemoryElector::new(LEASE);
    let (a, _b, _c) = cluster(&lease).await;
    assert_eq!(a.node.term(), 1);
    let mut client = rations_server::pb::replication_client::ReplicationClient::connect(format!(
        "http://{}",
        a.addr
    ))
    .await
    .unwrap();
    for term in [0, 2, 7] {
        let err = client
            .stream(pb::ReplicationRequest {
                from_lsn: 1,
                full_sync: false,
                term,
                data_term: term,
                epoch: 0,
                entries_between_shards: false,
                snapshot_reflects_lsn: 0,
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition, "stream term {term}");
        let err = client
            .report_applied(pb::AppliedReport {
                node: "x".into(),
                applied_lsn: 1,
                instance: 1,
                term,
                ..Default::default()
            })
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition, "report term {term}");
    }
    // The right term is served, and the master answers with its verdict and its term.
    let ack = client
        .report_applied(pb::AppliedReport {
            node: "x".into(),
            applied_lsn: 0,
            instance: 1,
            term: 1,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(ack.term, 1);
}

/// Waits until `pod` has applied everything up to `lsn` and is in sync.
async fn wait_applied(pod: &Pod, lsn: u64) {
    wait_until("a replica to apply the log", || {
        pod.node.applied_lsn() >= lsn && pod.node.is_synced()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_failover_an_in_sync_replica_resumes_without_a_full_sync() {
    let lease = MemoryElector::new(LEASE);
    let (mut a, b, c) = cluster(&lease).await;
    let mut to_a = a.data().await;
    for i in 0..20 {
        to_a.insert(insert(&format!("k{i}"), Acks::All))
            .await
            .unwrap();
    }
    let lsn = a.node.database().latest_lsn();
    wait_applied(&b, lsn).await;
    wait_applied(&c, lsn).await;
    let before = (b.node.full_syncs(), c.node.full_syncs());

    a.kill();
    let survivors = [&b, &c];
    wait_until("a replica to become the master", || {
        !masters(&survivors).is_empty()
    })
    .await;
    let new = survivors.iter().find(|p| p.node.is_master()).unwrap();
    let other = survivors.iter().find(|p| !p.node.is_master()).unwrap();
    assert_eq!(new.node.term(), 2);
    // The new master continues the numbering and the history of the old one.
    assert_eq!(new.node.database().latest_lsn(), lsn);
    assert_ne!(new.node.epoch(), 0);
    assert_eq!(new.node.epoch(), a.node.epoch(), "the history id changed");
    assert_eq!(other.node.epoch(), a.node.epoch());

    // The other replica follows the new master from where it was: more writes reach it
    // through the log, and it never loads a snapshot.
    wait_until("the other replica to see the new term", || {
        other.node.term() == 2
    })
    .await;
    wait_for_replicas(new, &[other]).await;
    for i in 20..30 {
        new.data()
            .await
            .insert(insert(&format!("k{i}"), Acks::All))
            .await
            .unwrap();
    }
    // A full sync would come before the new master's entries, so by now it has happened.
    wait_until("the other replica to get the new writes", || {
        other.has("k29")
    })
    .await;
    assert_eq!(
        (b.node.full_syncs(), c.node.full_syncs()),
        before,
        "a failover caused a full sync"
    );
    for i in 0..30 {
        let key = format!("k{i}");
        assert!(new.has(&key) && other.has(&key), "{key} is missing");
    }
    assert_eq!(other.node.applied_lsn(), new.node.database().latest_lsn());
}

/// The master dies while it alters an index, at the drop or with half of the records written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_master_that_dies_in_an_alter_takes_no_records_with_it() {
    let source = Rations::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    let index = IndexDefinition::new("shop").field(IndexField::tag("cat"));
    source.create_index(&index).unwrap();
    for i in 0..40 {
        let price = i.to_string();
        let fields = [("cat", b"home".as_slice()), ("price", price.as_bytes())];
        source.hash_set(&format!("k{i}"), &fields).unwrap();
    }
    let before = source.db().latest_lsn();
    source
        .alter_index("shop", &[IndexField::numeric("price")])
        .unwrap();
    let log = source.db().log_from(1).unwrap();
    for written in [2, 23] {
        let lease = MemoryElector::new(LEASE);
        let mut a = start_pod("a", &lease).await;
        wait_until("a to become the master", || a.node.is_master()).await;
        let (b, c) = (start_pod("b", &lease).await, start_pod("c", &lease).await);
        let write = |range: std::ops::Range<u64>| {
            for entry in log.iter().filter(|entry| range.contains(&entry.lsn)) {
                a.node.database().apply(entry).unwrap();
            }
        };
        write(1..before + 1);
        wait_for_replicas(&a, &[&b, &c]).await;
        let lsn = before + written;
        write(before + 1..lsn + 1);
        assert_eq!(a.node.database().latest_lsn(), lsn);
        wait_applied(&b, lsn).await;
        wait_applied(&c, lsn).await;
        let count = |pod: &Pod| {
            pod.node
                .database()
                .collection("shop")
                .map_or(0, |c| c.len())
        };
        assert!(count(&b) < 40 && count(&c) < 40);

        a.kill();
        let survivors = [&b, &c];
        wait_until("a replica to become the master", || {
            !masters(&survivors).is_empty()
        })
        .await;
        let new = survivors.iter().find(|p| p.node.is_master()).unwrap();
        let other = survivors.iter().find(|p| !p.node.is_master()).unwrap();
        assert_eq!(count(new), 40);
        assert_ne!(new.node.epoch(), a.node.epoch());
        // The other one had the same part of the alter, and gets the index as it is now.
        wait_for_replicas(new, &[other]).await;
        wait_until("the other replica to have them", || count(other) == 40).await;
        // Both take writes and the alter again.
        hash_set(&new.seeding(), "k0", &[("price", "7")]).await;
        let request = pb::AlterIndexRequest {
            name: "shop".into(),
            add_fields: vec![numeric("price")],
        };
        let mut client = support::typed(&new.seeding()).await;
        client.alter_index(request).await.unwrap();
        let latest = new.node.database().latest_lsn();
        wait_applied(other, latest).await;
        for pod in survivors {
            let shop = pod.node.database().collection("shop").unwrap();
            assert_eq!((shop.len(), shop.schema().len()), (40, 2));
        }
    }
}

/// Writes of both kinds arrive while the index is altered again and again: each one that was confirmed is
/// there afterwards, on the master and on its replicas.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_confirmed_write_is_lost_in_an_alter() {
    let lease = MemoryElector::new(LEASE);
    let a = start_pod("a", &lease).await;
    wait_until("a to become the master", || a.node.is_master()).await;
    let b = start_pod("b", &lease).await;
    wait_for_replicas(&a, &[&b]).await;
    let spec = IndexSpec {
        name: "a",
        prefixes: &["w"],
        fields: vec![tag("color")],
    };
    create_index(&a.seeding(), &spec).await;
    for i in 0..500 {
        hash_set(&a.seeding(), &format!("w{i}"), &[("color", "red")]).await;
    }
    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..4)
        .map(|writer| {
            let (stop, pod) = (Arc::clone(&stop), a.seeding());
            tokio::spawn(async move {
                let mut typed = support::typed(&pod).await;
                let mut data = DataClient::connect(format!("http://{}", pod.grpc))
                    .await
                    .unwrap();
                let mut last = std::collections::BTreeMap::new();
                for n in 0_u32.. {
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                    // Keys that are there and new ones, each of one writer only.
                    let key = format!("w{}", (n % 600) * 4 + writer);
                    let fields = vec![pb::Field {
                        name: "n".into(),
                        value: n.to_string().into_bytes(),
                    }];
                    if writer % 2 == 0 {
                        let mut request = insert(&key, Acks::Leader);
                        request.fields = fields;
                        data.insert(request).await.unwrap();
                    } else {
                        let request = pb::HashSetRequest {
                            key: key.clone(),
                            fields,
                        };
                        typed.hash_set(request).await.unwrap();
                    }
                    last.insert(key, n.to_string().into_bytes());
                }
                last
            })
        })
        .collect();
    let mut client = support::typed(&a.seeding()).await;
    for i in 0..30 {
        let request = pb::AlterIndexRequest {
            name: "a".into(),
            add_fields: vec![numeric(&format!("n{i}"))],
        };
        client.alter_index(request).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    stop.store(true, Ordering::Relaxed);
    let mut confirmed = Vec::new();
    for writer in writers {
        confirmed.extend(writer.await.unwrap());
    }
    assert!(confirmed.len() > 100, "{} writes", confirmed.len());
    wait_applied(&b, a.node.database().latest_lsn()).await;
    for pod in [&a, &b] {
        let index = pod.node.database().collection("a").unwrap();
        assert_eq!(index.schema().len(), 31);
        for (key, value) in &confirmed {
            let record = index.get(key).unwrap_or_default();
            let found = record.into_iter().find(|(name, _)| &**name == "n");
            let found = found.map(|(_, value)| value);
            assert_eq!(found.as_ref(), Some(value), "{key} on {}", pod.name);
        }
    }
}

/// The master before died right after it had announced an alter. The collection is then dropped on
/// purpose: whoever follows this log does not take that for the alter.
#[tokio::test]
async fn a_collection_dropped_after_an_announced_alter_stays_away() {
    let source = Rations::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    let index = IndexDefinition::new("shop").field(IndexField::tag("cat"));
    source.create_index(&index).unwrap();
    source.hash_set("k", &[("cat", b"home")]).unwrap();
    let announced = source.db().latest_lsn() + 1;
    source
        .alter_index("shop", &[IndexField::numeric("price")])
        .unwrap();
    let lease = MemoryElector::new(LEASE);
    let a = start_pod("a", &lease).await;
    wait_until("a to become the master", || a.node.is_master()).await;
    for entry in source.db().log_from(1).unwrap() {
        if entry.lsn <= announced {
            a.node.database().apply(&entry).unwrap();
        }
    }
    let request = pb::DropCollectionRequest {
        name: "shop".into(),
    };
    a.admin().await.drop_collection(request).await.unwrap();
    let replica = Database::new(Config::default());
    for entry in a.node.database().log_from(1).unwrap() {
        replica.apply(&entry).unwrap();
    }
    assert!(!rations::registry::undo_unfinished_alters(&replica));
    assert!(replica.collection("shop").is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_ahead_of_the_new_master_still_gets_a_full_sync() {
    let lease = MemoryElector::new(LEASE);
    let (mut a, b, c) = cluster(&lease).await;
    let mut to_a = a.data().await;
    for i in 0..5 {
        to_a.insert(insert(&format!("k{i}"), Acks::All))
            .await
            .unwrap();
    }
    wait_applied(&b, a.node.database().latest_lsn()).await;
    // b stops following and c cannot reach the lease: c gets entries only b never saw,
    // and only b can take over.
    b.follower.abort();
    lease.cut_off("c");
    for i in 5..10 {
        to_a.insert(insert(&format!("late{i}"), Acks::Leader))
            .await
            .unwrap();
    }
    wait_applied(&c, a.node.database().latest_lsn()).await;
    let c_syncs = c.node.full_syncs();

    a.kill();
    wait_until("b to become the master", || b.node.is_master()).await;
    assert!(!b.has("late5"));
    lease.restore("c");
    wait_until("c to resync from b", || {
        c.node.is_synced() && c.node.full_syncs() > c_syncs
    })
    .await;
    assert!(!c.has("late5"), "an entry only c had survived");
    for i in 0..5 {
        assert!(c.has(&format!("k{i}")));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_demoted_master_with_nothing_extra_resumes_and_a_second_failover_resumes_too() {
    let lease = MemoryElector::new(LEASE);
    let (a, mut b, mut c) = cluster(&lease).await;
    let mut to_a = a.data().await;
    for i in 0..10 {
        to_a.insert(insert(&format!("k{i}"), Acks::All))
            .await
            .unwrap();
    }
    let lsn = a.node.database().latest_lsn();
    wait_applied(&b, lsn).await;
    wait_applied(&c, lsn).await;

    // a loses the lease and rejoins having written nothing the others lack: it resumes,
    // from the log position it had as a master (exactly the new master's shared prefix).
    lease.cut_off("a");
    wait_until("another pod to become the master", || {
        b.node.is_master() || c.node.is_master()
    })
    .await;
    let new_is_b = b.node.is_master();
    let new_name = if new_is_b { "b" } else { "c" };
    {
        let new = if new_is_b { &b } else { &c };
        new.data()
            .await
            .insert(insert("k10", Acks::Leader))
            .await
            .unwrap();
    }
    lease.restore("a");
    wait_until("a to follow the new master", || {
        a.node.is_synced() && a.has("k10")
    })
    .await;
    assert_eq!(a.node.full_syncs(), 0, "the old master did a full sync");
    wait_until("every pod to be eligible", || {
        a.node.is_eligible() && b.node.is_eligible() && c.node.is_eligible()
    })
    .await;
    let syncs = (
        a.node.full_syncs(),
        b.node.full_syncs(),
        c.node.full_syncs(),
    );

    // A second failover: the new master dies, a pod that resumed in the first one takes
    // over, and the survivor resumes from it again.
    if new_is_b {
        b.kill();
    } else {
        c.kill();
    }
    let survivor = if new_is_b { &c } else { &b };
    let rest = [&a, survivor];
    wait_until("a third master", || !masters(&rest).is_empty()).await;
    let third = rest.iter().find(|p| p.node.is_master()).unwrap();
    let last = rest.iter().find(|p| !p.node.is_master()).unwrap();
    assert_eq!(third.node.term(), 3, "the dead master was {new_name}");
    third
        .data()
        .await
        .insert(insert("k11", Acks::Leader))
        .await
        .unwrap();
    wait_until("the last pod to get k11", || last.has("k11")).await;
    assert_eq!(
        (
            a.node.full_syncs(),
            b.node.full_syncs(),
            c.node.full_syncs()
        ),
        syncs,
        "the second failover caused a full sync"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_clean_shutdown_hands_the_lease_over_within_a_renew_interval() {
    let lease = MemoryElector::new(LEASE);
    let (mut a, b, c) = cluster(&lease).await;
    let mut to_a = a.data().await;
    for i in 0..20 {
        to_a.insert(insert(&format!("k{i}"), Acks::Leader))
            .await
            .unwrap();
    }

    // SIGTERM: the election loop stops, then the master drains and releases the lease.
    a.election.abort();
    let released_at = Instant::now();
    let released = shutdown_master(&a.node, lease.as_ref(), &a.holder, DRAIN_MAX).await;
    assert!(released, "the lease was not released");
    let survivors = [&b, &c];
    wait_until("a replica to take the released lease", || {
        !masters(&survivors).is_empty()
    })
    .await;
    let took = released_at.elapsed();
    assert!(
        took < LEASE,
        "the takeover took {took:?}, not within a renew interval ({RENEW:?}); a lease lasts {LEASE:?}"
    );
    let new = survivors.iter().find(|p| p.node.is_master()).unwrap();
    assert_eq!(new.node.term(), 2);

    // The old master takes no more writes, and nothing it acknowledged is lost, although
    // the writes were only `LEADER`-acknowledged: it drained before it let go.
    let err = to_a.insert(insert("late", Acks::Leader)).await.unwrap_err();
    assert_eq!(err.code(), Code::Unavailable, "{err:?}");
    for i in 0..20 {
        assert!(new.has(&format!("k{i}")), "k{i} was lost");
    }
    new.data()
        .await
        .insert(insert("after", Acks::Leader))
        .await
        .unwrap();
    assert_eq!(new.node.generation(), 2);
    assert_eq!(
        lease.terms(),
        vec![(1, "a".to_owned()), (2, new.name.clone())]
    );
    a.kill();
}

/// A lease whose answer to a release arrives late.
#[derive(Debug)]
struct SlowRelease {
    lease: Arc<MemoryElector>,
    /// When the lease was let go, in milliseconds since the Unix epoch.
    released: Mutex<Option<u64>>,
}

#[tonic::async_trait]
impl LeaderElector for SlowRelease {
    async fn try_lead(&self, me: &Holder, intent: Intent) -> Result<LeaseState, ElectionError> {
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
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        *self.released.lock() = Some(now.as_millis() as u64);
        let state = self.lease.release(me, term).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        state
    }
}

/// From the release on the next master may extend what falls due.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_master_that_shuts_down_keeps_what_falls_due_after_the_release() {
    let lease = MemoryElector::new(LEASE);
    let (mut a, _b, _c) = cluster(&lease).await;
    a.election.abort();
    let slow = SlowRelease {
        lease,
        released: Mutex::new(None),
    };
    assert!(shutdown_master(&a.node, &slow, &a.holder, DRAIN_MAX).await);
    let released = slow.released.lock().unwrap();
    // The time up to which this pod removes what is due.
    let (_, removes) = a.node.database().log_time();
    assert!(removes <= released, "{removes} is after {released}");
    a.kill();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_the_holder_can_release_the_lease() {
    let lease = MemoryElector::new(LEASE);
    let (a, b, _c) = cluster(&lease).await;
    // A pod that does not hold the lease, or holds another term, cannot release it.
    assert!(!shutdown_master(&b.node, lease.as_ref(), &b.holder, Duration::ZERO).await);
    assert!(
        rations_server::LeaderElector::release(lease.as_ref(), &b.holder, 1)
            .await
            .is_err()
    );
    assert!(
        rations_server::LeaderElector::release(lease.as_ref(), &a.holder, 7)
            .await
            .is_err()
    );
    assert!(a.node.is_master());
}

/// Creates the index `name` over the keys that start with `prefix`, with one tag field.
async fn create_tag_index(pod: &support::Pod, name: &str, prefix: &str, field: &str) {
    let spec = IndexSpec {
        name,
        prefixes: &[prefix],
        fields: vec![tag(field)],
    };
    create_index(pod, &spec).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn after_a_failover_the_new_master_uses_the_indexes_through_the_typed_calls() {
    let lease = MemoryElector::new(LEASE);
    let (mut a, b, c) = cluster(&lease).await;
    // Every pod answers the typed calls; the master takes them first.
    let on_a = a.seeding();
    create_tag_index(&on_a, "idx", "p:", "f").await;
    // The master reads the definitions with its first key calls (and caches them).
    hash_set(&on_a, "p:1", &[("f", "one")]).await;
    assert!(a.node.database().collection("idx").unwrap().exists("p:1"));
    wait_until("the replicas to hold the index and the hash", || {
        [&b, &c].iter().all(|p| {
            p.node
                .database()
                .collection("idx")
                .is_ok_and(|i| i.exists("p:1"))
        })
    })
    .await;

    a.kill();
    let survivors = [&b, &c];
    wait_until("a replica to become the master", || {
        !masters(&survivors).is_empty()
    })
    .await;
    let new = if b.node.is_master() { &b } else { &c };
    // The new master has never run a key call: it reads what its predecessor replicated,
    // stores hashes under the prefix in the index, and takes an index created after the
    // failover on the very next call.
    let on_new = new.seeding();
    hash_set(&on_new, "p:2", &[("f", "two")]).await;
    let index = new.node.database().collection("idx").unwrap();
    assert!(index.exists("p:1") && index.exists("p:2"));
    assert!(new
        .node
        .database()
        .collection("__rations_hashes")
        .is_ok_and(|h| !h.exists("p:2")));
    create_tag_index(&on_new, "idx2", "r:", "g").await;
    hash_set(&on_new, "r:1", &[("g", "x")]).await;
    assert!(new
        .node
        .database()
        .collection("idx2")
        .unwrap()
        .exists("r:1"));
}

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("rations-fo-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

async fn put(pod: &Pod, key: &str) {
    pod.data()
        .await
        .insert(insert(key, Acks::Leader))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_restarted_from_its_snapshot_resumes_without_a_full_sync() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("resume");
    let a = start_pod("a", &lease).await;
    wait_until("a to become the master", || a.node.is_master()).await;
    a.node
        .database()
        .create_collection("a", Schema::new().text("color"))
        .unwrap();
    let mut b = start_pod_with("b", &lease, Some(&dir), Duration::from_secs(3600)).await;
    wait_for_replicas(&a, &[&b]).await;
    for i in 0..20 {
        put(&a, &format!("early{i}")).await;
    }
    // Nothing moves b's position while the master is not written.
    let applied = a.node.database().latest_lsn();
    wait_applied(&b, applied).await;
    assert!(b.has("early19"));
    assert_eq!(b.node.full_syncs(), 1, "b's first sync is a full one");
    b.node.database().snapshot().unwrap();
    // b goes away; the master carries on without it.
    b.kill();
    let _ = (&mut b.follower).await;
    b.node.database().close();
    drop(b);
    for i in 0..10 {
        put(&a, &format!("late{i}")).await;
    }

    // It does not follow yet, so it stands where its snapshot left it.
    let b = open_pod("b", Some(&dir), None, None).await;
    assert_eq!(
        b.node.applied_lsn(),
        applied,
        "the restarted pod knows how far its snapshot reaches"
    );
    let early = b.node.database().collection("a").unwrap();
    assert!(
        early.get("early0").is_some(),
        "the snapshot's data is there at once"
    );
    let b = b.join(&lease, Duration::from_secs(3600));
    wait_until("b to catch up", || b.node.is_synced() && b.has("late9")).await;
    assert_eq!(
        b.node.full_syncs(),
        0,
        "it resumed from its snapshot, no full sync"
    );
    for i in 0..20 {
        assert!(b.has(&format!("early{i}")));
    }
    std::fs::remove_dir_all(dir).unwrap();
}

/// A pod that crashed has written no last snapshot: it stands where its old one was written, not
/// where it had come to, and gets everything after that again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_crashed_resumes_from_the_position_of_its_old_snapshot() {
    let lease = MemoryElector::new(LEASE);
    let (dir, old) = (scratch("crash"), scratch("crash-old"));
    let a = start_pod("a", &lease).await;
    wait_until("a to become the master", || a.node.is_master()).await;
    let on_a = a
        .node
        .database()
        .create_collection("a", Schema::new().text("color"))
        .unwrap();
    let mut b = start_pod_with("b", &lease, Some(&dir), Duration::from_secs(3600)).await;
    wait_for_replicas(&a, &[&b]).await;
    for i in 0..5 {
        put(&a, &format!("early{i}")).await;
    }
    let written_at = a.node.database().latest_lsn();
    wait_applied(&b, written_at).await;
    b.node.database().snapshot().unwrap();
    // What a crash leaves behind: closing a database would write a newer snapshot.
    std::fs::create_dir_all(&old).unwrap();
    for file in std::fs::read_dir(&dir).unwrap() {
        let file = file.unwrap();
        std::fs::copy(file.path(), old.join(file.file_name())).unwrap();
    }
    // b still applies these, and loses them.
    for i in 0..5 {
        put(&a, &format!("lost{i}")).await;
    }
    assert!(on_a.delete("early0"));
    let reached = a.node.database().latest_lsn();
    wait_applied(&b, reached).await;
    assert!(b.has("lost4") && !b.has("early0"));
    b.kill();
    let _ = (&mut b.follower).await;
    drop(b);

    let b = open_pod("b", Some(&old), None, None).await;
    assert!(written_at < reached);
    assert_eq!(b.node.applied_lsn(), written_at);
    let loaded = b.node.database().collection("a").unwrap();
    assert!(loaded.get("early0").is_some() && loaded.get("lost0").is_none());

    let b = b.join(&lease, Duration::from_secs(3600));
    wait_applied(&b, reached).await;
    assert_eq!(b.node.full_syncs(), 0);
    assert!(!b.has("early0"), "the delete came again");
    for i in 0..5 {
        assert!(b.has(&format!("lost{i}")));
    }
    for dir in [dir, old] {
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// A snapshot written under writes reflects entries past the LSN that it reaches. A pod that leads
/// from it alone has a history of its own: a replica at that LSN would never get those entries.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_does_not_resume_from_a_pod_that_leads_with_a_snapshot_written_under_writes() {
    let lease = MemoryElector::new(LEASE);
    let (dir_b, dir_c) = (scratch("straddle-b"), scratch("straddle-c"));
    let orphan = Duration::from_millis(1500);
    let mut a = start_pod("a", &lease).await;
    wait_until("a to become the master", || a.node.is_master()).await;
    for name in ["a", "z"] {
        a.node
            .database()
            .create_collection(name, Schema::new())
            .unwrap();
    }
    let mut b = start_pod_with("b", &lease, Some(&dir_b), orphan).await;
    let mut c = start_pod_with("c", &lease, Some(&dir_c), orphan).await;
    wait_for_replicas(&a, &[&b, &c]).await;
    put(&a, "early").await;
    wait_until("the replicas to hold it", || {
        b.has("early") && c.has("early")
    })
    .await;
    c.node.database().snapshot().unwrap();

    // b's snapshot: the write comes after its LSN, and before the shards of `z` are read.
    let mut bytes = Vec::new();
    let mut written = false;
    let db = b.node.database();
    db.snapshot_between_shards(&mut bytes, |_, _| {
        if !written {
            written = true;
            let z = a.node.database().collection("z").unwrap();
            z.insert("between", &[]).unwrap();
            let start = std::time::Instant::now();
            while !db.collection("z").unwrap().exists("between") {
                assert!(start.elapsed() < Duration::from_secs(20));
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        Ok(())
    })
    .unwrap();
    std::fs::create_dir_all(&dir_b).unwrap();
    std::fs::write(dir_b.join("snapshot-00000000000000000001.rsnap"), bytes).unwrap();

    for pod in [&mut a, &mut b, &mut c] {
        pod.kill();
    }
    // A crash: no final snapshot is written.
    std::mem::forget(a);
    std::mem::forget(b);
    std::mem::forget(c);

    let b = start_pod_with("b", &lease, Some(&dir_b), orphan).await;
    wait_until("b to take the partition over", || b.node.is_master()).await;
    let c = start_pod_with("c", &lease, Some(&dir_c), orphan).await;
    wait_until("c to follow", || c.node.is_synced()).await;
    assert_eq!(c.node.full_syncs(), 1, "c must not resume");
    let z = c.node.database().collection("z").unwrap();
    assert!(z.exists("between"));
    for dir in [dir_b, dir_c] {
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_whose_pods_were_all_lost_comes_back_from_their_snapshots() {
    let lease = MemoryElector::new(LEASE);
    let dirs: Vec<_> = ["a", "b", "c"].iter().map(|n| scratch(n)).collect();
    let orphan = Duration::from_millis(1500);
    let a = start_pod_with("a", &lease, Some(&dirs[0]), orphan).await;
    wait_until("a to become the master", || a.node.is_master()).await;
    a.node
        .database()
        .create_collection("a", Schema::new().text("color"))
        .unwrap();
    let b = start_pod_with("b", &lease, Some(&dirs[1]), orphan).await;
    let c = start_pod_with("c", &lease, Some(&dirs[2]), orphan).await;
    wait_for_replicas(&a, &[&b, &c]).await;
    for i in 0..20 {
        put(&a, &format!("kept{i}")).await;
    }
    wait_until("the replicas to hold the writes", || {
        b.has("kept19") && c.has("kept19")
    })
    .await;
    for pod in [&a, &b, &c] {
        pod.node.database().snapshot().unwrap();
    }
    // Written after the snapshots: gone with the pods.
    put(&a, "lost").await;
    let (mut a, mut b, mut c) = (a, b, c);
    for pod in [&mut a, &mut b, &mut c] {
        pod.kill();
    }
    // A crash: no final snapshot is written.
    std::mem::forget(a);
    std::mem::forget(b);
    std::mem::forget(c);

    let a = start_pod_with("a", &lease, Some(&dirs[0]), orphan).await;
    let b = start_pod_with("b", &lease, Some(&dirs[1]), orphan).await;
    let c = start_pod_with("c", &lease, Some(&dirs[2]), orphan).await;
    let pods = [&a, &b, &c];
    wait_until("a pod to take the partition over", || {
        !masters(&pods).is_empty()
    })
    .await;
    let master = pods.iter().find(|p| p.node.is_master()).unwrap();
    wait_until("the generation to go up", || master.node.generation() == 2).await;
    for pod in pods {
        wait_until("every pod to hold the snapshot's data", || {
            (0..20).all(|i| pod.has(&format!("kept{i}")))
        })
        .await;
        assert!(
            !pod.has("lost"),
            "{} kept a write after its snapshot",
            pod.name
        );
    }
    wait_until("the others to follow", || {
        pods.iter()
            .all(|p| p.node.is_master() || p.node.is_synced())
    })
    .await;
    let status = master
        .admin()
        .await
        .cluster_status(pb::ClusterStatusRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(status.partitions[0].generation, 2);
    assert_eq!(status.partitions[0].last_change_reason, "restore");
    // It takes writes again, and a replica gets them.
    put(master, "after").await;
    let other = pods.iter().find(|p| !p.node.is_master()).unwrap();
    wait_until("a replica to get the new write", || other.has("after")).await;
    for dir in dirs {
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// A lease that never answers when a recovery is to be marked in it.
#[derive(Debug)]
struct HangingMark(Arc<MemoryElector>);

#[tonic::async_trait]
impl LeaderElector for HangingMark {
    async fn try_lead(&self, me: &Holder, intent: Intent) -> Result<LeaseState, ElectionError> {
        self.0.try_lead(me, intent).await
    }

    async fn mark_restored(&self, _: &Holder, _: u64, _: u64) -> Result<LeaseState, ElectionError> {
        std::future::pending().await
    }

    async fn release(&self, me: &Holder, term: u64) -> Result<LeaseState, ElectionError> {
        self.0.release(me, term).await
    }
}

/// A Kubernetes API that takes `delay` for every call on the lease. Unless it `marks`, it never
/// answers when a recovery is to be marked.
#[derive(Debug)]
struct SlowApi {
    lease: Arc<MemoryElector>,
    delay: Duration,
    marks: bool,
}

#[tonic::async_trait]
impl LeaderElector for SlowApi {
    async fn try_lead(&self, me: &Holder, intent: Intent) -> Result<LeaseState, ElectionError> {
        tokio::time::sleep(self.delay).await;
        self.lease.try_lead(me, intent).await
    }

    async fn mark_restored(
        &self,
        me: &Holder,
        term: u64,
        lsn: u64,
    ) -> Result<LeaseState, ElectionError> {
        if !self.marks {
            return std::future::pending().await;
        }
        tokio::time::sleep(self.delay).await;
        self.lease.mark_restored(me, term, lsn).await
    }

    async fn release(&self, me: &Holder, term: u64) -> Result<LeaseState, ElectionError> {
        self.lease.release(me, term).await
    }
}

/// Lets a pod that restarted from its snapshot recover the partition over a [`SlowApi`], and
/// writes to it for three leases from when it leads. Returns the pod, with what it refused.
async fn recover_over_slow_api(
    name: &str,
    lease_duration: Duration,
    renew_interval: Duration,
    delay: Duration,
    marks: bool,
) -> (Pod, Vec<(Duration, String)>) {
    let lease = MemoryElector::new(lease_duration);
    let dir = scratch(name);
    let mut a = start_pod_with("a", &lease, Some(&dir), LEASE).await;
    wait_until("a to become the master", || a.node.is_master()).await;
    a.node
        .database()
        .create_collection("a", Schema::new().text("color"))
        .unwrap();
    put(&a, "kept").await;
    a.node.database().snapshot().unwrap();
    a.kill();
    drop(a);

    let mut a = start_pod_with("a", &lease, Some(&dir), LEASE).await;
    a.election.abort();
    a.election = tokio::spawn(run_election(
        Arc::clone(&a.node),
        Arc::new(SlowApi {
            lease: Arc::clone(&lease),
            delay,
            marks,
        }),
        a.holder.clone(),
        ElectionConfig {
            lease_duration,
            renew_interval,
            orphan_restore_after: lease_duration,
        },
    ));
    wait_until("a to lead with its snapshot", || a.node.is_master()).await;
    let led = Instant::now();
    let mut data = a.data().await;
    let mut writes = 0;
    let mut refused = Vec::new();
    while led.elapsed() < 3 * lease_duration {
        if let Err(e) = data
            .insert(insert(&format!("k{writes}"), Acks::Leader))
            .await
        {
            refused.push((led.elapsed(), e.message().to_owned()));
        }
        writes += 1;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(a.has("kept"));
    let _ = std::fs::remove_dir_all(dir);
    (a, refused)
}

/// An API this slow costs a master nothing otherwise: it renews every 1300 of 3200 ms. So the
/// time that the mark may take has to count what taking the lease and the next renewal need: half
/// of the lease without a renew interval, that interval and a call leave 500 ms.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovery_mark_with_a_slow_api_does_not_cost_the_lease() {
    let millis = Duration::from_millis;
    let (mut a, refused) =
        recover_over_slow_api("slow-mark", millis(3200), millis(400), millis(900), false).await;
    a.kill();
    assert!(
        refused.is_empty(),
        "{} writes were refused, first {:?}, last {:?}",
        refused.len(),
        refused.first(),
        refused.last()
    );
}

/// Also with a renew interval of half the lease, there is time for the mark.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovery_is_marked_when_the_lease_is_seldom_renewed() {
    let millis = Duration::from_millis;
    let (mut a, refused) = recover_over_slow_api(
        "seldom-renewed",
        millis(1600),
        millis(800),
        millis(20),
        true,
    )
    .await;
    let status = a
        .admin()
        .await
        .cluster_status(pb::ClusterStatusRequest::default())
        .await
        .unwrap()
        .into_inner();
    a.kill();
    assert_eq!(status.partitions[0].generation, 2);
    assert_eq!(status.partitions[0].last_change_reason, "restore");
    assert!(
        refused.is_empty(),
        "{} writes were refused, first {:?}, last {:?}",
        refused.len(),
        refused.first(),
        refused.last()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovery_mark_that_hangs_does_not_cost_the_lease() {
    let lease = MemoryElector::new(LEASE);
    let dir = scratch("hanging-mark");
    let mut a = start_pod_with("a", &lease, Some(&dir), LEASE).await;
    wait_until("a to become the master", || a.node.is_master()).await;
    a.node
        .database()
        .create_collection("a", Schema::new().text("color"))
        .unwrap();
    put(&a, "kept").await;
    a.node.database().snapshot().unwrap();
    a.kill();
    drop(a);

    let mut a = start_pod_with("a", &lease, Some(&dir), LEASE).await;
    // Long before it may recover the partition, its election goes on with the other lease.
    a.election.abort();
    a.election = tokio::spawn(run_election(
        Arc::clone(&a.node),
        Arc::new(HangingMark(Arc::clone(&lease))),
        a.holder.clone(),
        ElectionConfig {
            lease_duration: LEASE,
            renew_interval: RENEW,
            orphan_restore_after: LEASE,
        },
    ));
    wait_until("a to lead with its snapshot", || a.node.is_master()).await;
    let led = Instant::now();
    let term = a.node.term();
    let mut data = a.data().await;
    let mut writes = 0;
    while led.elapsed() < 3 * LEASE {
        let written = data
            .insert(insert(&format!("k{writes}"), Acks::Leader))
            .await;
        assert!(written.is_ok(), "after {:?}: {written:?}", led.elapsed());
        assert!(a.node.is_master());
        assert_eq!(a.node.term(), term);
        writes += 1;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(a.has("kept"));
    a.kill();
    let _ = std::fs::remove_dir_all(dir);
}

/// Keys have moved in a cluster of 11 partitions; a pod without a router stands for one of an
/// older version, which holds any key.
fn router_of_moved_keys() -> Router {
    let peers = vec![vec!["127.0.0.1:1".to_owned()]; 11];
    Router::new(RouterConfig::new(3, peers)).unwrap()
}

/// Fails if `pod` leads before the lease has run out and the partition has been an orphan for
/// long enough, twice over.
async fn never_leads(pod: &Pod, orphan: Duration) {
    let until = Instant::now() + (LEASE + orphan) * 2;
    while Instant::now() < until {
        assert!(!pod.node.is_master(), "{} leads", pod.name);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_refused_the_data_never_leads_with_its_empty_snapshot() {
    let lease = MemoryElector::new(LEASE);
    let (old_dir, new_dir) = (scratch("old"), scratch("refusing"));
    let orphan = LEASE;
    let router = || Some(router_of_moved_keys());
    let mut old = start_pod_with("old", &lease, Some(&old_dir), orphan).await;
    wait_until("the old pod to lead", || old.node.is_master()).await;
    old.node
        .database()
        .create_collection("a", Schema::new().text("color"))
        .unwrap();
    for i in 0..20 {
        put(&old, &format!("kept{i}")).await;
    }
    old.node.database().snapshot().unwrap();

    // The new pod holds something at first, so that the refusal is seen to empty it.
    let mut new = start_pod_of("new", &lease, Some(&new_dir), orphan, router(), None).await;
    let _ = new
        .node
        .database()
        .create_collection("before", Schema::new());
    let emptied = |pod: &Pod| {
        let db = pod.node.database();
        db.list_collections().is_empty() && db.latest_lsn() == 0
    };
    wait_until("the full sync to be refused", || emptied(&new)).await;
    new.follower.abort();
    wait_until("the refusal to be over", || emptied(&new)).await;
    new.node.database().snapshot().unwrap();
    for pod in [&mut old, &mut new] {
        pod.kill();
    }
    // A crash: no final snapshot is written.
    std::mem::forget(old);
    std::mem::forget(new);

    let new = start_pod_of("new", &lease, Some(&new_dir), orphan, router(), None).await;
    assert!(new.node.database().recovered().is_some());
    never_leads(&new, orphan).await;
    let old = start_pod_with("old", &lease, Some(&old_dir), orphan).await;
    wait_until("the pod with the data to lead", || old.node.is_master()).await;
    assert!((0..20).all(|i| old.has(&format!("kept{i}"))));
    assert!(!new.node.is_master());
    for dir in [old_dir, new_dir] {
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_half_loaded_replica_never_leads_after_a_crash() {
    const RECORDS: usize = 4000;
    let lease = MemoryElector::new(LEASE);
    let (full_dir, half_dir) = (scratch("full"), scratch("half"));
    let orphan = LEASE;
    // The data takes over 20 MB, and 15 MB of it reach the replica: more than one of the batches
    // it loads, and most of the shards however few there are.
    let stall = Some(15_000_000);
    let mut full = start_pod_of("full", &lease, Some(&full_dir), orphan, None, stall).await;
    wait_until("the first pod to lead", || full.node.is_master()).await;
    let records = full
        .node
        .database()
        .create_collection("a", Schema::new().text("color"))
        .unwrap();
    let filler = [b'x'; 5000];
    for i in 0..RECORDS {
        records
            .insert(&format!("k{i}"), &[("filler", filler.as_slice())])
            .unwrap();
    }
    full.node.database().snapshot().unwrap();

    let mut half = start_pod_with("half", &lease, Some(&half_dir), orphan).await;
    let held = |pod: &Pod| pod.node.database().collection("a").map_or(0, |c| c.len());
    wait_until("a part of the data to be loaded", || held(&half) > 0).await;
    half.node.database().snapshot().unwrap();
    let part = held(&half);
    assert!(0 < part && part < RECORDS, "{part} records are loaded");
    for pod in [&mut full, &mut half] {
        pod.kill();
    }
    // A crash: no final snapshot is written.
    std::mem::forget(full);
    std::mem::forget(half);

    let half = start_pod_with("half", &lease, Some(&half_dir), orphan).await;
    assert!(half.node.database().recovered().is_some());
    never_leads(&half, orphan).await;
    assert_eq!(held(&half), 0, "it keeps a part of the data");
    let full = start_pod_with("full", &lease, Some(&full_dir), orphan).await;
    wait_until("the pod with the data to lead", || full.node.is_master()).await;
    assert_eq!(held(&full), RECORDS);
    wait_until("the other pod to get it all", || half.node.is_synced()).await;
    assert_eq!(held(&half), RECORDS);
    assert!(!half.node.is_master());
    for dir in [full_dir, half_dir] {
        let _ = std::fs::remove_dir_all(dir);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pod_from_an_untagged_snapshot_still_leads() {
    let dir = scratch("untagged");
    // As an older version wrote it: without a tag.
    let old = Database::open(Config {
        log_enabled: true,
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        ..Config::default()
    })
    .unwrap();
    let records = old
        .create_collection("a", Schema::new().text("color"))
        .unwrap();
    for i in 0..20 {
        records
            .insert(&format!("kept{i}"), &[("color", b"red".as_slice())])
            .unwrap();
    }
    old.close();
    std::mem::forget(old);

    // The partition had a master, which is gone for good.
    let lease = MemoryElector::new(LEASE);
    let gone = Holder::new("gone", "");
    lease.try_lead(&gone, Intent::Initial).await.unwrap();

    // In its first life the pod never leads, so its next snapshot is of no known history either.
    let mut pod = start_pod_with("pod", &lease, Some(&dir), Duration::from_secs(3600)).await;
    assert!(pod.has("kept0"), "the untagged snapshot is loaded");
    pod.node.database().snapshot().unwrap();
    assert!(!pod.node.is_master());
    pod.kill();
    std::mem::forget(pod);

    let pod = start_pod_with("pod", &lease, Some(&dir), LEASE).await;
    let recovered = pod.node.database().recovered().unwrap();
    assert!(!recovered.tag.is_empty(), "it started from its own one");
    wait_until("the pod to lead", || pod.node.is_master()).await;
    assert!((0..20).all(|i| pod.has(&format!("kept{i}"))));
    let _ = std::fs::remove_dir_all(dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_refused_a_log_entry_does_not_lead() {
    let lease = MemoryElector::new(LEASE);
    let router = router_of_moved_keys();
    let key_of = |own: bool| {
        (0..)
            .map(|i| format!("k{i}"))
            .find(|key| (router.partition_of(key) == router.partition()) == own)
            .unwrap()
    };
    let (own, moved) = (key_of(true), key_of(false));
    let mut old = start_pod("old", &lease).await;
    wait_until("the old pod to lead", || old.node.is_master()).await;
    old.node
        .database()
        .create_collection("a", Schema::new().text("color"))
        .unwrap();
    let never = Duration::from_secs(3600);
    let new = start_pod_of("new", &lease, None, never, Some(router), None).await;
    wait_for_replicas(&old, &[&new]).await;
    put(&old, &own).await;
    wait_until("the replica to hold its key", || new.has(&own)).await;
    assert!(new.node.is_eligible(), "it could take over until now");

    put(&old, &moved).await;
    wait_until("the entry to be refused", || !new.node.is_synced()).await;
    // Before it asks for a full sync, which would empty it: the refusal alone must be enough.
    new.follower.abort();
    old.kill();
    never_leads(&new, LEASE).await;
    assert!(new.has(&own) && !new.has(&moved));
}

// ---- source scan below ----

/// Neither this file nor `cluster_failover.rs` builds a command: no word-command connection, no
/// line or word entry point, and no string that holds a command or option word.
#[test]
fn uses_no_command_words() {
    const MARK: &str = "// ---- source scan below ----";
    let (this_file, _) = include_str!("failover.rs").split_once(MARK).unwrap();
    scan("failover.rs", this_file);
    scan("cluster_failover.rs", include_str!("cluster_failover.rs"));
}

fn scan(file: &str, code: &str) {
    // Names and calls: the connection type and the two entry points that take words.
    let connection = ["C", "on"].concat();
    for token in code.split(|c: char| !(c.is_alphanumeric() || c == '_')) {
        assert_ne!(
            token, connection,
            "{file}: the word-command connection is used"
        );
    }
    for needle in [[".li", "ne("].concat(), [".ru", "n("].concat()] {
        assert!(!code.contains(&needle), "{file}: {needle} is called");
    }

    // Strings: no token of a string literal is a command or option word. Reducer names
    // (`COUNT`, `SUM`, `MAX`) are typed values, not words.
    const WORDS: [&str; 27] = [
        "ON",
        "HASH",
        "PREFIX",
        "SCHEMA",
        "ADD",
        "TAG",
        "TEXT",
        "NUMERIC",
        "SORTABLE",
        "NOCONTENT",
        "LIMIT",
        "SORTBY",
        "RETURN",
        "AS",
        "ASC",
        "DESC",
        "DIALECT",
        "GROUPBY",
        "REDUCE",
        "LOAD",
        "APPLY",
        "FILTER",
        "HSET",
        "HGET",
        "HGETALL",
        "DEL",
        "EXISTS",
    ];
    let mut literal = String::new();
    let mut in_string = false;
    let mut chars = code.chars().peekable();
    let mut literals = Vec::new();
    while let Some(c) = chars.next() {
        if in_string {
            match c {
                '\\' => {
                    chars.next();
                    literal.push(' ');
                }
                '"' => {
                    in_string = false;
                    literals.push(std::mem::take(&mut literal));
                }
                other => literal.push(other),
            }
        } else if c == '"' {
            in_string = true;
        } else if c == '/' && chars.peek() == Some(&'/') {
            for rest in chars.by_ref() {
                if rest == '\n' {
                    break;
                }
            }
        }
    }
    assert!(!literals.is_empty(), "{file}: no string was scanned");
    for literal in literals {
        for token in literal.split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '.')) {
            assert!(
                !WORDS.contains(&token) && !token.starts_with("FT."),
                "{file}: `{token}` is a command word, in \"{literal}\""
            );
        }
    }
}

/// The fields of a record by name, and whether it is to expire.
type Record = (Vec<(String, Vec<u8>)>, bool);

/// Every record of collection `a`.
fn records_of(pod: &Pod) -> std::collections::BTreeMap<String, Record> {
    let a = pod.node.database().collection("a").unwrap();
    let mut records = std::collections::BTreeMap::new();
    for shard in 0..a.shard_count() {
        for key in a
            .scan_keys(shard, Default::default(), usize::MAX)
            .unwrap()
            .0
        {
            let (Some(fields), Some(left)) = (a.get(&key), a.ttl(&key)) else {
                continue;
            };
            let mut fields: Vec<_> = fields
                .into_iter()
                .map(|(name, value)| (name.to_string(), value))
                .collect();
            fields.sort();
            records.insert(key, (fields, left.is_some()));
        }
    }
    records
}

/// A replica reads the log only after the first expiry times and then becomes the master; the
/// other replica, later still, follows it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_replica_that_becomes_the_master_has_the_renewed_records() {
    let lease = MemoryElector::new(LEASE);
    let (mut a, mut b, mut c) = cluster(&lease).await;
    let source = a.node.database().collection("a").unwrap();
    for i in 0..60 {
        let fields: [(&str, &[u8]); 2] = [("color", b"red"), ("n", b"1")];
        source.insert(&format!("k{i}"), &fields).unwrap();
    }
    a.node
        .database()
        .create_collection("first", Schema::new())
        .unwrap();
    let lsn = a.node.database().latest_lsn();
    wait_until("the replicas to have the records", || {
        b.node.applied_lsn() >= lsn && c.node.applied_lsn() >= lsn
    })
    .await;
    let syncs = b.node.full_syncs();
    b.follower.abort();
    c.follower.abort();
    let _ = (&mut b.follower).await;
    let _ = (&mut c.follower).await;

    let (short, long) = (Duration::from_millis(400), Duration::from_secs(600));
    for i in 0..60 {
        let key = format!("k{i}");
        assert!(source.expire(&key, short));
        match i % 6 {
            0 => assert!(source.expire(&key, long)),
            1 => assert!(source.persist(&key)),
            2 => {
                assert_eq!(source.remove_fields(&key, &["color"]), 1);
                assert!(source.expire(&key, long));
            }
            3 => {
                assert!(source.delete(&key));
                source.set_fields(&key, &[("n", b"2")]).unwrap();
            }
            4 => {
                source.set_fields(&key, &[("n", b"3")]).unwrap();
                assert!(source.persist(&key));
                source.set_fields(&key, &[("color", b"blue")]).unwrap();
            }
            // Expires.
            _ => {}
        }
    }
    tokio::time::sleep(short + Duration::from_millis(100)).await;
    let want = records_of(&a);
    assert_eq!(want.len(), 50);

    b.follower = tokio::spawn(follow_master(Arc::clone(&b.node)));
    wait_applied(&b, a.node.database().latest_lsn()).await;
    assert_eq!(records_of(&b), want);
    assert_eq!(b.node.full_syncs(), syncs, "it read the log");

    lease.cut_off("c");
    a.kill();
    wait_until("b to become the master", || b.node.is_master()).await;
    lease.restore("c");
    assert_eq!(records_of(&b), want);
    c.follower = tokio::spawn(follow_master(Arc::clone(&c.node)));
    wait_applied(&c, b.node.database().latest_lsn()).await;
    assert_eq!(records_of(&c), want);
}

/// Two replicas are behind when the first expiry passes, and get the change after it. It was
/// acknowledged with `ALL`, so the one that is promoted has the record, and so has the other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lagging_replica_keeps_what_was_extended() {
    let lease = MemoryElector::new(LEASE);
    let (mut a, mut b, mut c) = cluster(&lease).await;
    let mut to_a = a.data().await;
    to_a.insert(insert("k", Acks::All)).await.unwrap();
    let expire = |ttl_ms| pb::ExpireRequest {
        collection: "a".into(),
        key: "k".into(),
        ttl_ms,
        acks: Acks::All as i32,
    };
    let ttl = Duration::from_millis(800);
    to_a.expire(expire(800)).await.unwrap();
    let due = Instant::now() + ttl;
    for pod in [&mut b, &mut c] {
        pod.follower.abort();
        let _ = (&mut pod.follower).await;
    }
    let change = tokio::spawn(async move { to_a.expire(expire(600_000)).await });
    tokio::time::sleep_until((due + Duration::from_millis(100)).into()).await;
    assert!(a.has("k") && !b.has("k") && !c.has("k"));
    for pod in [&mut b, &mut c] {
        pod.follower = tokio::spawn(follow_master(Arc::clone(&pod.node)));
    }
    change.await.unwrap().unwrap();
    assert!(b.has("k") && c.has("k"));

    wait_for_replicas(&a, &[&b, &c]).await;
    a.kill();
    wait_until("another pod to become the master", || {
        !masters(&[&b, &c]).is_empty()
    })
    .await;
    assert!(b.has("k") && c.has("k"));
}

/// A master that cannot renew its lease does not know what the next one extends: it removes nothing
/// that is due after the end of its lease, so it has the record when it comes back and resumes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_master_without_its_lease_keeps_what_the_next_one_extends() {
    let lease = MemoryElector::new(LEASE);
    let (a, b, c) = cluster(&lease).await;
    lease.cut_off("c");
    let ttl = 4 * LEASE;
    let of_a = a.node.database().collection("a").unwrap();
    of_a.insert_with_ttl("k", &[("color", b"red")], ttl)
        .unwrap();
    let due = Instant::now() + ttl;
    a.node
        .database()
        .create_collection("last", Schema::new())
        .unwrap();
    wait_applied(&b, a.node.database().latest_lsn()).await;
    wait_for_replicas(&a, &[&b, &c]).await;

    lease.cut_off("a");
    wait_until("b to become the master", || b.node.is_master()).await;
    let of_b = b.node.database().collection("a").unwrap();
    assert!(of_b.expire("k", Duration::from_secs(600)));
    tokio::time::sleep_until((due + Duration::from_millis(300)).into()).await;
    assert!(!a.has("k") && a.node.is_master());
    lease.restore("a");
    wait_applied(&a, b.node.database().latest_lsn()).await;
    assert!(a.node.is_replica() && a.has("k"));
    assert_eq!(a.node.full_syncs(), 0);
}

/// Which of `keys` the database of `pod` still stores in collection `a`, also if they are due.
fn stored<'a>(pod: &Pod, keys: &[&'a str]) -> Vec<&'a str> {
    let mut snapshot = Vec::new();
    pod.node.database().snapshot_to(&mut snapshot).unwrap();
    let all = Database::new(Config {
        clock: Arc::new(rations::expiry::ManualClock::new(UNIX_EPOCH)),
        ..Config::default()
    });
    all.restore(&snapshot[..], &[]).unwrap();
    let a = all.collection("a").unwrap();
    keys.iter().copied().filter(|key| a.exists(key)).collect()
}

/// A replica that keeps due records takes over: no read shows them, a write to one finds no record,
/// and the memory of the others comes back on both pods, though nobody writes any more.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_is_promoted_with_due_records_treats_them_as_missing() {
    let keys = ["set", "expire", "delete", "idle"];
    let lease = MemoryElector::new(LEASE);
    let (mut a, mut b, mut c) = cluster(&lease).await;
    let of_a = a.node.database().collection("a").unwrap();
    let ttl = Duration::from_millis(1000);
    for key in keys {
        of_a.insert_with_ttl(key, &[("color", b"red")], ttl)
            .unwrap();
    }
    let due = Instant::now() + ttl;
    // A new collection makes the last entry one that both have applied.
    a.node
        .database()
        .create_collection("last", Schema::new())
        .unwrap();
    let lsn = a.node.database().latest_lsn();
    wait_applied(&b, lsn).await;
    wait_applied(&c, lsn).await;
    wait_for_replicas(&a, &[&b, &c]).await;
    // `b` gets a verdict that names the last renewal of `a`, which renews no more; neither sees
    // the lease run out before the test says so.
    lease.cut_off("b");
    lease.cut_off("c");
    a.election.abort();
    tokio::time::sleep(SETTLE).await;
    for pod in [&mut b, &mut c] {
        pod.follower.abort();
        let _ = (&mut pod.follower).await;
    }
    tokio::time::sleep_until((due + Duration::from_millis(200)).into()).await;
    assert_eq!(stored(&b, &keys), keys, "kept without a master's clock");
    assert!(keys.iter().all(|key| !b.has(key)));

    a.kill();
    lease.restore("b");
    wait_until("b to become the master", || b.node.is_master()).await;
    let of_b = b.node.database().collection("a").unwrap();
    assert_eq!(of_b.len(), 0);
    assert!(!of_b.expire("expire", Duration::from_secs(600)));
    assert!(!of_b.delete("delete"));
    of_b.set_fields("set", &[("n", b"2")]).unwrap();
    assert_eq!(of_b.get("set").unwrap().len(), 1);
    assert_eq!(of_b.ttl("set"), Some(None));
    wait_until("b to free the due records", || stored(&b, &keys) == ["set"]).await;

    lease.restore("c");
    c.follower = tokio::spawn(follow_master(Arc::clone(&c.node)));
    wait_applied(&c, b.node.database().latest_lsn()).await;
    assert_eq!(records_of(&c), records_of(&b));
    assert_eq!(records_of(&c).len(), 1);
    wait_until("c to free the due records", || stored(&c, &keys) == ["set"]).await;
}

/// A master that loses its lease, with nobody to take over, keeps what is due after the end of the
/// lease, and removes it when it has the lease again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_master_that_gets_its_lease_back_frees_what_was_due_meanwhile() {
    let lease = MemoryElector::new(LEASE);
    let (a, b, c) = cluster(&lease).await;
    let of_a = a.node.database().collection("a").unwrap();
    let ttl = 3 * LEASE;
    of_a.insert_with_ttl("k", &[("color", b"red")], ttl)
        .unwrap();
    let due = Instant::now() + ttl;
    for pod in ["a", "b", "c"] {
        lease.cut_off(pod);
    }
    tokio::time::sleep_until((due + Duration::from_millis(300)).into()).await;
    assert_eq!(stored(&a, &["k"]), ["k"]);
    assert!(!a.has("k") && !b.has("k") && !c.has("k"));
    lease.restore("a");
    wait_until("every pod to free the record", || {
        [&a, &b, &c]
            .iter()
            .all(|pod| stored(pod, &["k"]).is_empty())
    })
    .await;
    assert!(a.node.is_master());
}

/// A replica restarts from its snapshot after the first expiry times, resumes from the log, and
/// takes over: it has what was renewed while it was away, and nothing of what expired.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_restarted_late_from_its_snapshot_leads_with_the_renewed_records() {
    let dir = std::env::temp_dir().join(format!("rations-late-lead-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let hour = Duration::from_secs(3600);
    let lease = MemoryElector::new(LEASE);
    let mut a = start_pod("a", &lease).await;
    wait_until("a to become the master", || a.node.is_master()).await;
    let of_a = a
        .node
        .database()
        .create_collection("a", Schema::new().text("color"))
        .unwrap();
    let mut b = start_pod_with("b", &lease, Some(&dir), hour).await;
    wait_for_replicas(&a, &[&b]).await;
    let keys = ["extended", "persisted", "anew", "gone"];
    let ttl = Duration::from_millis(1500);
    for key in keys {
        of_a.insert_with_ttl(key, &[("color", b"red")], ttl)
            .unwrap();
    }
    let due = Instant::now() + ttl;
    wait_applied(&b, a.node.database().latest_lsn()).await;
    b.kill();
    let _ = (&mut b.follower).await;
    b.node.database().close();
    assert!(of_a.expire("extended", hour));
    assert!(of_a.persist("persisted"));
    tokio::time::sleep_until((due + Duration::from_millis(100)).into()).await;
    of_a.set_fields("anew", &[("n", b"1")]).unwrap();
    let want = records_of(&a);
    assert_eq!(want.len(), 3);

    let b = start_pod_with("b", &lease, Some(&dir), hour).await;
    wait_applied(&b, a.node.database().latest_lsn()).await;
    wait_for_replicas(&a, &[&b]).await;
    assert_eq!(b.node.full_syncs(), 0, "it resumed");
    assert_eq!(records_of(&b), want);
    a.kill();
    wait_until("b to become the master", || b.node.is_master()).await;
    assert_eq!(records_of(&b), want);
    wait_until("b to free what expired", || {
        stored(&b, &keys) == ["extended", "persisted", "anew"]
    })
    .await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A master that loses its lease while it sends a snapshot with entries between the shards ends
/// that stream with an error, not with the end of the snapshot, whether another pod has led since or not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_master_that_loses_its_lease_between_two_shards_ends_the_full_sync() {
    use rations_server::pb::replication_message::Message;

    for another_leads in [false, true] {
        let lease = MemoryElector::new(LEASE);
        let a = start_pod("a", &lease).await;
        wait_until("a to become the master", || a.node.is_master()).await;
        let db = a.node.database();
        let items = db.create_collection("a", Schema::new()).unwrap();
        let value = vec![b'v'; 10_000];
        for i in 0..4000 {
            items.insert(&format!("k{i}"), &[("v", &value)]).unwrap();
        }
        let mut client = rations_server::pb::replication_client::ReplicationClient::connect(
            format!("http://{}", a.addr),
        )
        .await
        .unwrap();
        let term = a.node.term();
        let mut stream = client
            .stream(pb::ReplicationRequest {
                full_sync: true,
                term,
                entries_between_shards: true,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        // Some shards, and entries between them.
        let mut written = 0;
        loop {
            let message = stream.message().await.unwrap().unwrap().message;
            match message {
                Some(Message::SnapshotChunk(_)) => {}
                Some(Message::Entries(_)) => break,
                other => panic!("no entries between the shards: {other:?}"),
            }
            written += 1;
            items.insert(&format!("new{written}"), &[]).unwrap();
        }
        lease.cut_off("a");
        // It is still called the master, but its lease has run out.
        tokio::time::sleep(LEASE + SLACK).await;
        if another_leads {
            let other = Holder::new("z", "127.0.0.1:1");
            lease.try_lead(&other, Intent::Campaign).await.unwrap();
            lease.restore("a");
            wait_until("a to follow", || a.node.is_replica()).await;
        }
        let error = loop {
            match stream.message().await {
                Ok(Some(message)) => {
                    assert_eq!(message.term, term);
                    let end = matches!(message.message, Some(Message::SnapshotEnd(_)));
                    assert!(
                        !end,
                        "the snapshot was ended, another leads: {another_leads}"
                    );
                }
                Ok(None) => panic!("ended without an error, another leads: {another_leads}"),
                Err(error) => break error,
            }
        };
        assert_eq!(error.code(), Code::Unavailable, "{error}");
    }
}

/// The second restart is from a snapshot that the replica wrote while it was still resuming.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_restart_while_resuming_holds_what_the_master_holds() {
    second_restart::a_new_master_holds_what_the_replica_holds("second", 3).await;
}
