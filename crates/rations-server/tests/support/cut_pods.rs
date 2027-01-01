//! Test support: pods with elections that can die, go silent, or lose only their replication. Each
//! pod is reached through links that the test cuts: one for the calls of clients and other pods,
//! one for the replicas that follow it. The client's tests use this file too.
#![allow(dead_code)] // each test file uses some of these

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::db::{Config, Database};
use rations_server::pb::data_client::DataClient;
use rations_server::pb::rations_client::RationsClient;
use rations_server::{
    follow_master, run_election, serve, AckConfig, AckLevel, ElectionConfig, ElectionError,
    History, Holder, Intent, LeaderElector, LeaseState, MemoryElector, Node, Router, RouterConfig,
};
use tokio::io::{copy, AsyncReadExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tonic::transport::Channel;

/// How often pods renew the lease or look at it.
pub const RENEW: Duration = Duration::from_millis(100);
/// How long a master that is about to be killed goes on without renewing, so that its replicas'
/// verdicts name its last renewal. Without that no replica may take over (docs/SPEC.md, 8.3).
const SETTLE: Duration = Duration::from_millis(300);
const LONG: Duration = Duration::from_secs(20);

pub async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + LONG;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

// ------------------------------------------------------------------ links

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Way {
    /// Bytes pass both ways.
    Open,
    /// Connections stay open, also new ones, and nothing passes: the process hangs.
    Silent,
    /// Every connection is closed and new ones are refused: the process is gone.
    Closed,
}

/// A way to a pod that the test can cut.
pub struct Link {
    pub addr: SocketAddr,
    way: watch::Sender<Way>,
    /// How many bytes of its answers a connection made from now on lets through before it stalls.
    limit: Arc<AtomicU64>,
}

impl Link {
    async fn to(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (way, seen) = watch::channel(Way::Open);
        let limit = Arc::new(AtomicU64::new(u64::MAX));
        tokio::spawn(listen(listener, target, seen, Arc::clone(&limit)));
        Self { addr, way, limit }
    }

    pub fn close(&self) {
        self.way.send_replace(Way::Closed);
    }

    /// The connections there are stay silent for good.
    pub fn silence(&self) {
        self.way.send_replace(Way::Silent);
    }

    /// Cuts the connections there are and takes new ones, also if the link is open already.
    pub fn open(&self) {
        self.way.send_replace(Way::Open);
    }

    /// Connections made from now on stall after `bytes` of answers. Those there are go on.
    pub fn stall_new_ones_after(&self, bytes: u64) {
        self.limit.store(bytes, Ordering::SeqCst);
    }
}

async fn listen(
    listener: TcpListener,
    target: SocketAddr,
    mut way: watch::Receiver<Way>,
    limit: Arc<AtomicU64>,
) {
    let addr = listener.local_addr().unwrap();
    let mut listener = Some(listener);
    loop {
        if *way.borrow_and_update() == Way::Closed {
            drop(listener.take());
            // Keeps the port, which would otherwise go to a pod of another test, and refuses
            // connections, because it does not listen.
            let port = TcpSocket::new_v4().unwrap();
            port.set_reuseaddr(true).unwrap();
            port.bind(addr).unwrap();
            if way.wait_for(|way| *way != Way::Closed).await.is_err() {
                return;
            }
            listener = Some(port.listen(1024).unwrap());
        }
        let Some(open) = &listener else { return };
        tokio::select! {
            changed = way.changed() => if changed.is_err() { return },
            accepted = open.accept() => {
                let Ok((client, _)) = accepted else { continue };
                tokio::spawn(carry(client, target, way.clone(), Arc::clone(&limit)));
            }
        }
    }
}

async fn carry(
    client: TcpStream,
    target: SocketAddr,
    mut way: watch::Receiver<Way>,
    limit: Arc<AtomicU64>,
) {
    let now = *way.borrow_and_update();
    // After the way: a connection that the last change did not cut has the limit set before that.
    let limit = limit.load(Ordering::SeqCst);
    if now == Way::Open {
        let Ok(server) = TcpStream::connect(target).await else {
            return;
        };
        let _ = (client.set_nodelay(true), server.set_nodelay(true));
        let (mut from_client, mut to_client) = client.into_split();
        let (from_server, mut to_server) = server.into_split();
        let mut answers = from_server.take(limit);
        let pass = async {
            let asks = copy(&mut from_client, &mut to_server);
            let answers = async {
                let copied = copy(&mut answers, &mut to_client).await;
                if copied.is_ok_and(|bytes| bytes == limit) {
                    // Stalled: the connection stays.
                    std::future::pending::<()>().await;
                }
            };
            // Either side that closes ends both.
            tokio::select! { _ = asks => {}, () = answers => {} }
        };
        tokio::select! {
            () = pass => return,
            _ = way.changed() => {}
        }
        if *way.borrow_and_update() == Way::Silent {
            let _ = way.changed().await;
        }
    } else if now == Way::Silent {
        // `client` is held meanwhile.
        let _ = way.changed().await;
        drop(client);
    }
}

// ------------------------------------------------------------------ the lease

/// The lease of a partition. While it is held back, its master renews it and nobody else gets it,
/// but everybody sees it as it is: so no replica may take over.
#[derive(Debug)]
pub struct Lease {
    lease: Arc<MemoryElector>,
    held_back: AtomicBool,
}

impl Lease {
    fn new(duration: Duration) -> Arc<Self> {
        Arc::new(Self {
            lease: MemoryElector::new(duration),
            held_back: AtomicBool::new(false),
        })
    }

    /// From now on no pod takes the lease over.
    pub fn hold_back(&self) {
        self.held_back.store(true, Ordering::SeqCst);
    }
}

#[tonic::async_trait]
impl LeaderElector for Lease {
    async fn try_lead(&self, me: &Holder, intent: Intent) -> Result<LeaseState, ElectionError> {
        if self.held_back.load(Ordering::SeqCst) {
            let state = self.lease.try_lead(me, Intent::Observe).await?;
            let mine = |holder: &Holder| holder.instance == me.instance;
            if !state.holder.as_ref().is_some_and(mine) {
                return Ok(state);
            }
        }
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

// ------------------------------------------------------------------ pods

/// A pod, which runs once it was started.
pub struct Pod {
    pub node: Arc<Node>,
    /// The way of clients and other pods to it.
    pub calls: Link,
    /// The way of its replicas to it.
    pub stream: Link,
    /// Its own port, which no link cuts.
    pub direct: SocketAddr,
    lease: Arc<Lease>,
    lasts: Duration,
    name: String,
    listener: Option<TcpListener>,
    server: Option<JoinHandle<()>>,
    election: Option<JoinHandle<()>>,
    follower: Option<JoinHandle<()>>,
}

impl Pod {
    pub fn addr(&self) -> SocketAddr {
        self.calls.addr
    }

    pub fn start(&mut self) {
        let listener = self.listener.take().expect("started twice");
        let node = Arc::clone(&self.node);
        self.server = Some(tokio::spawn(async move {
            let _ = serve(node, listener, std::future::pending()).await;
        }));
        self.election = Some(tokio::spawn(run_election(
            Arc::clone(&self.node),
            Arc::clone(&self.lease) as _,
            Holder::new(self.name.as_str(), self.stream.addr.to_string()),
            ElectionConfig {
                lease_duration: self.lasts,
                renew_interval: RENEW,
                orphan_restore_after: Duration::from_secs(3600),
            },
        )));
        self.follower = Some(tokio::spawn(follow_master(Arc::clone(&self.node))));
    }

    pub fn stop_renewing(&self) {
        if let Some(election) = &self.election {
            election.abort();
        }
    }

    /// The pod is gone at once: its connections break, in the middle of calls too.
    pub fn die(&self) {
        self.stop_renewing();
        self.calls.close();
        self.stream.close();
        for task in [&self.follower, &self.server].into_iter().flatten() {
            task.abort();
        }
    }

    /// The pod hangs: nothing it does goes on, and no connection to it is closed.
    pub fn go_silent(&self) {
        self.stop_renewing();
        self.calls.silence();
        self.stream.silence();
    }

    /// As [`die`](Self::die), in a way that lets a replica take over.
    pub async fn die_with_successor(&self) {
        self.stop_renewing();
        tokio::time::sleep(SETTLE).await;
        self.die();
    }

    /// Waits until this pod follows `master`, holds all it has and may take over from it.
    pub async fn in_sync_with(&self, master: &Pod) {
        wait_until("a replica to be in sync", || {
            self.node.term() == master.node.term()
                && self.node.is_synced()
                && self.node.is_eligible()
                && self.node.applied_lsn() == master.node.database().latest_lsn()
        })
        .await;
    }
}

/// How a [`Cluster`] is built.
pub struct Setup {
    /// How many pods partition 0 has.
    pub pods: usize,
    /// Whether there is a partition 1, with one pod.
    pub two_partitions: bool,
    pub lease: Duration,
    pub log_buffer_bytes: usize,
}

impl Setup {
    pub fn new(pods: usize, two_partitions: bool, lease: Duration) -> Self {
        Self {
            pods,
            two_partitions,
            lease,
            log_buffer_bytes: Config::default().log_buffer_bytes,
        }
    }
}

pub struct Cluster {
    /// The pods of partition 0.
    pub pods: Vec<Pod>,
    /// The pod of partition 1, if there is one.
    pub other: Option<Pod>,
    /// The lease of partition 0.
    pub lease: Arc<Lease>,
}

impl Cluster {
    /// The pods with their addresses. Only that of partition 1 runs.
    pub async fn prepare(setup: &Setup) -> Self {
        let count = setup.pods + usize::from(setup.two_partitions);
        let mut doors = Vec::new();
        for _ in 0..count {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let direct = listener.local_addr().unwrap();
            doors.push((listener, Link::to(direct).await, Link::to(direct).await));
        }
        let calls = doors.iter().map(|(_, calls, _)| calls.addr.to_string());
        let addresses: Vec<String> = calls.collect();
        let peers: Vec<Vec<String>> = addresses.chunks(setup.pods).map(<[_]>::to_vec).collect();
        let lease = Lease::new(setup.lease);
        let mut pods = Vec::new();
        for (at, (listener, calls, stream)) in doors.into_iter().enumerate() {
            let (partition, member) = (at / setup.pods, at % setup.pods);
            let name = format!("p{partition}-{member}");
            let config = RouterConfig {
                member: Some(member),
                ..RouterConfig::new(partition as u32, peers.clone())
            };
            let lease = match partition {
                0 => Arc::clone(&lease),
                _ => Lease::new(setup.lease),
            };
            pods.push(Pod {
                node: Arc::new(node(&name, config, setup.log_buffer_bytes)),
                direct: listener.local_addr().unwrap(),
                calls,
                stream,
                lease,
                lasts: setup.lease,
                name,
                listener: Some(listener),
                server: None,
                election: None,
                follower: None,
            });
        }
        let mut other = pods.split_off(setup.pods).pop();
        if let Some(other) = &mut other {
            other.start();
            wait_until("partition 1 to have a master", || other.node.is_master()).await;
        }
        Self { pods, other, lease }
    }

    /// A cluster whose pods all run. The first one of partition 0 leads, the others are in sync.
    pub async fn start(setup: &Setup) -> Self {
        let mut cluster = Self::prepare(setup).await;
        for at in 0..setup.pods {
            cluster.start_pod(at).await;
        }
        cluster
    }

    /// Starts the pod `at` of partition 0 and waits until it leads, as the first one, or is in sync.
    pub async fn start_pod(&mut self, at: usize) {
        self.pods[at].start();
        if at == 0 {
            wait_until("the first pod to lead", || self.pods[0].node.is_master()).await;
        } else {
            self.pods[at].in_sync_with(&self.pods[0]).await;
        }
    }

    /// Waits until every replica of the first pod holds all that it has.
    pub async fn replicated(&self) {
        for replica in &self.pods[1..] {
            replica.in_sync_with(&self.pods[0]).await;
        }
    }

    /// The position of the pod that leads partition 0 now, the first one left out.
    pub fn successor(&self) -> Option<usize> {
        (1..self.pods.len()).find(|&at| self.pods[at].node.is_master())
    }
}

fn node(name: &str, router: RouterConfig, log_buffer_bytes: usize) -> Node {
    let history = History::default();
    let db = Database::new(Config {
        log_enabled: true,
        log_buffer_bytes,
        snapshot_tag: Some(history.tag()),
        snapshot_interval: None,
        keep_due: true,
        ..Config::default()
    });
    Node::elected(db, name)
        .with_history(history)
        .with_router(Arc::new(Router::new(router).unwrap()))
        .with_ack_config(AckConfig {
            default_acks: AckLevel::Leader,
            min_insync_replicas: 1,
            replica_lag_max: Duration::from_secs(5),
            ack_timeout: Duration::from_secs(2),
        })
}

/// A new connection to the pod at `addr`.
pub async fn channel(addr: SocketAddr) -> Channel {
    let endpoint = Channel::from_shared(format!("http://{addr}")).unwrap();
    endpoint.connect().await.unwrap()
}

/// A new connection to the `Rations` service at `addr`.
pub async fn typed(addr: SocketAddr) -> RationsClient<Channel> {
    RationsClient::new(channel(addr).await)
}

/// A new connection to the `Data` service at `addr`.
pub async fn data(addr: SocketAddr) -> DataClient<Channel> {
    DataClient::new(channel(addr).await)
}
