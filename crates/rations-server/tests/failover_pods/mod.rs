//! Pods with an in-memory lease, one of which has a snapshot that was written while writes arrived:
//! it reflects entries past the LSN that it reaches.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::schema::Schema;
use rations_server::{
    follow_master, run_election, serve, AckConfig, AckLevel, ElectionConfig, History, Holder,
    MemoryElector, Node,
};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

/// How long a lease lasts and how often pods renew it.
pub const LEASE: Duration = Duration::from_millis(800);
const RENEW: Duration = Duration::from_millis(100);
/// How long after the last renewal every replica has seen it and has reported to the master since. A
/// master that dies before that is not replaced.
const SETTLE: Duration = Duration::from_millis(300);

/// Both collections of the tests. A snapshot reads the shards of the second one last.
const COLLECTIONS: [&str; 2] = ["a", "z"];

/// One running pod: a server, its election and its replication follower.
pub struct Pod {
    pub node: Arc<Node>,
    /// How many bytes of its answers a connection made from now on lets through.
    pub answer_limit: Arc<AtomicU64>,
    stop: Option<oneshot::Sender<()>>,
    election: JoinHandle<()>,
    pub follower: JoinHandle<()>,
}

impl Pod {
    /// Collection `z`, whose shards a snapshot reads late.
    pub fn z(&self) -> Collection {
        self.node.database().collection("z").unwrap()
    }

    pub fn last_lsn(&self) -> u64 {
        self.node.database().latest_lsn()
    }

    /// The first half of a master's death: it renews its lease no more, but still feeds its
    /// replicas. The lease is held by nobody else until it runs out and a replica that can reach
    /// it takes over.
    pub async fn stop_renewing(&self) {
        self.election.abort();
        tokio::time::sleep(SETTLE).await;
    }

    /// A crash: the pod renews, follows and serves no more, and writes no final snapshot.
    pub fn crash(mut self) {
        self.election.abort();
        self.follower.abort();
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        std::mem::forget(self);
    }
}

/// Starts a pod. With `snapshots` its database is opened from the newest snapshot there.
pub async fn start_pod(name: &str, lease: &Arc<MemoryElector>, snapshots: Option<&Path>) -> Pod {
    let history = History::default();
    let config = Config {
        log_enabled: true,
        snapshot_dir: snapshots.map(Path::to_path_buf),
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
        .with_ack_config(AckConfig {
            default_acks: AckLevel::Leader,
            min_insync_replicas: 1,
            // A test holds a replica back for a while, which must not cost it the takeover.
            replica_lag_max: Duration::from_secs(60),
            ack_timeout: Duration::from_secs(2),
        });
    let node = Arc::new(node);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let serving = Arc::clone(&node);
    tokio::spawn(async move {
        serve(serving, listener, async {
            let _ = stopped.await;
        })
        .await
        .unwrap();
    });
    let answer_limit = Arc::new(AtomicU64::new(u64::MAX));
    let advertised = limited_link(addr, Arc::clone(&answer_limit)).await;
    let election = tokio::spawn(run_election(
        Arc::clone(&node),
        Arc::clone(lease) as _,
        Holder::new(name, advertised.to_string()),
        ElectionConfig {
            lease_duration: LEASE,
            renew_interval: RENEW,
            orphan_restore_after: Duration::from_secs(3600),
        },
    ));
    let follower = tokio::spawn(follow_master(Arc::clone(&node)));
    Pod {
        node,
        answer_limit,
        stop: Some(stop),
        election,
        follower,
    }
}

/// Forwards connections to `target`, but only the first `limit` bytes of what it answers on each,
/// as the limit is when the connection is made: then the connection stays open and silent.
async fn limited_link(target: SocketAddr, limit: Arc<AtomicU64>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let limit = limit.load(Ordering::Acquire);
            tokio::spawn(async move {
                let Ok(upstream) = TcpStream::connect(target).await else {
                    return;
                };
                let (mut from_client, mut to_client) = client.into_split();
                let (from_upstream, mut to_upstream) = upstream.into_split();
                let mut answer = from_upstream.take(limit);
                let _ = tokio::join!(
                    tokio::io::copy(&mut from_client, &mut to_upstream),
                    tokio::io::copy(&mut answer, &mut to_client),
                );
            });
        }
    });
    addr
}

pub async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// As [`wait_until`], where nothing can be awaited.
pub fn block_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Waits until `replica` is in sync and has applied all that `master` has logged.
pub async fn wait_in_sync(replica: &Pod, master: &Pod) {
    wait_until("the replica to be in sync", || {
        replica.node.is_synced() && replica.node.applied_lsn() == master.last_lsn()
    })
    .await;
}

/// The master `a`, its replica `b` with a snapshot directory, and its replica `c`, all with the
/// same records. The first one leads in term 1.
pub async fn cluster(lease: &Arc<MemoryElector>, dir_b: &Path) -> (Pod, Pod, Pod) {
    let a = start_pod("a", lease, None).await;
    wait_until("a to become the master", || a.node.is_master()).await;
    for name in COLLECTIONS {
        let schema = Schema::new().text("color");
        let made = a.node.database().create_collection(name, schema).unwrap();
        for key in ["kept", "changed", "removed"] {
            made.insert(key, &[("color", b"early")]).unwrap();
        }
    }
    let b = start_pod("b", lease, Some(dir_b)).await;
    let c = start_pod("c", lease, None).await;
    for replica in [&b, &c] {
        wait_in_sync(replica, &a).await;
        wait_until("the replica to be able to take over", || {
            replica.node.is_eligible()
        })
        .await;
    }
    (a, b, c)
}

/// Writes a snapshot of `replica` into `dir` and calls `write` once while that goes on: after the
/// LSN that the snapshot reaches is fixed, and before any shard is read. `write` must wait until
/// `replica` has applied what it wrote. Returns the LSN that the snapshot reaches.
pub fn snapshot_under_writes(replica: &Pod, dir: &Path, write: impl FnOnce()) -> u64 {
    let reaches = replica.node.applied_lsn();
    let mut write = Some(write);
    let mut bytes = Vec::new();
    replica
        .node
        .database()
        .snapshot_between_shards(&mut bytes, |_, _| {
            if let Some(write) = write.take() {
                write();
            }
            Ok(())
        })
        .unwrap();
    assert!(replica.node.applied_lsn() > reaches, "nothing was written");
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join("snapshot-00000000000000000001.rsnap"), bytes).unwrap();
    reaches
}

/// The LSN that the snapshot reaches from which `pod` started.
pub fn started_at(pod: &Pod) -> u64 {
    pod.node.database().recovered().unwrap().base_lsn
}

/// Every record of both collections with its fields, by collection and key. Of a large value only
/// the length is kept, to be readable when a test fails.
pub fn records(pod: &Pod) -> BTreeMap<String, Vec<String>> {
    let mut records = BTreeMap::new();
    for name in COLLECTIONS {
        let collection = pod.node.database().collection(name).unwrap();
        for shard in 0..collection.shard_count() {
            let (keys, _) = collection
                .scan_keys(shard, Default::default(), usize::MAX)
                .unwrap();
            for key in keys {
                let mut fields: Vec<_> = collection
                    .get(&key)
                    .unwrap()
                    .into_iter()
                    .map(|(field, value)| match value.len() {
                        0..=100 => format!("{field}={}", String::from_utf8_lossy(&value)),
                        long => format!("{field}: {long} bytes"),
                    })
                    .collect();
                fields.sort();
                records.insert(format!("{name}/{key}"), fields);
            }
        }
    }
    records
}

/// A directory of its own for the snapshots of the test `name`. It does not exist yet.
pub fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rations-fp-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}
