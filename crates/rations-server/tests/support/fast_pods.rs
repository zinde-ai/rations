//! Test support: pods with the times that the server has without any settings, which elect their
//! master through [`kube_api`](crate::kube_api). A pod is reached through two ways, one for calls and
//! one for its replicas. They are those of `cut_pods.rs`, and can also fall silent like a node that is
//! gone: connections stay open, and new ones are neither taken nor refused.
#![allow(dead_code)] // each test file uses some of these

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use rations::db::{Config, Database};
use rations_server::config::ServerConfig;
use rations_server::{
    follow_master, run_election, serve, ElectionConfig, History, Holder, Node, Router, RouterConfig,
};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::kube_api::{Door, KubeApi};
use crate::writes::{channel, create_collection};

/// The times of the election that a server has without any settings.
pub fn default_times() -> ElectionConfig {
    let config = ServerConfig::parse_from(["rations-server"]);
    config.election_config().unwrap()
}

pub async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Way {
    /// Bytes pass both ways.
    Open,
    /// Connections stay open, also new ones, and nothing passes: the process hangs.
    Silent,
    /// Connections stay open, and nothing answers a new one: the node is gone.
    Dark,
    /// Every connection is closed and new ones are refused: the process is gone.
    Closed,
}

impl Way {
    fn keeps_connections(self) -> bool {
        matches!(self, Self::Silent | Self::Dark)
    }
}

/// A way to a pod that the test can change.
pub struct Link {
    pub addr: SocketAddr,
    way: watch::Sender<Way>,
}

impl Link {
    async fn to(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (way, seen) = watch::channel(Way::Open);
        tokio::spawn(listen(listener, target, seen));
        Self { addr, way }
    }

    /// Back to `Open`, the connections there are are cut.
    pub fn set(&self, way: Way) {
        self.way.send_replace(way);
    }
}

fn bound(addr: SocketAddr) -> TcpSocket {
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind(addr).unwrap();
    socket
}

async fn listen(listener: TcpListener, target: SocketAddr, mut way: watch::Receiver<Way>) {
    let addr = listener.local_addr().unwrap();
    let mut listener = Some(listener);
    loop {
        let now = *way.borrow_and_update();
        if matches!(now, Way::Dark | Way::Closed) {
            drop(listener.take());
            // Both keep the port from others. One that does not listen refuses connections, and one
            // whose queue is full leaves them without an answer.
            let port = bound(addr);
            let changed = if now == Way::Closed {
                let changed = way.changed().await;
                drop(port);
                changed
            } else {
                let full = port.listen(0).unwrap();
                let waiting = fill(addr).await;
                let changed = way.changed().await;
                drop((full, waiting));
                changed
            };
            if changed.is_err() {
                return;
            }
            continue;
        }
        let open = listener.get_or_insert_with(|| bound(addr).listen(1024).unwrap());
        tokio::select! {
            changed = way.changed() => if changed.is_err() { return },
            accepted = open.accept() => {
                let Ok((client, _)) = accepted else { continue };
                tokio::spawn(carry(client, target, way.clone()));
            }
        }
    }
}

/// Connects to `addr`, which accepts nobody, until a connection is not answered any more.
async fn fill(addr: SocketAddr) -> Vec<TcpStream> {
    let mut waiting = Vec::new();
    loop {
        let next = TcpStream::connect(addr);
        match tokio::time::timeout(Duration::from_millis(100), next).await {
            Ok(connected) => waiting.push(connected.unwrap()),
            Err(_) => return waiting,
        }
        assert!(waiting.len() < 64, "the queue of {addr} is never full");
    }
}

async fn carry(mut client: TcpStream, target: SocketAddr, mut way: watch::Receiver<Way>) {
    if *way.borrow_and_update() == Way::Open {
        let Ok(mut server) = TcpStream::connect(target).await else {
            return;
        };
        let _ = (client.set_nodelay(true), server.set_nodelay(true));
        tokio::select! {
            _ = copy_bidirectional(&mut client, &mut server) => return,
            _ = way.changed() => {}
        }
        // Both ends are held meanwhile.
        let _ = way.wait_for(|way| !way.keeps_connections()).await;
    } else {
        let _ = way.wait_for(|way| !way.keeps_connections()).await;
    }
}

pub struct Pod {
    pub node: Arc<Node>,
    /// The way of clients and other pods to it.
    pub calls: Link,
    /// The way of its replicas to it.
    pub stream: Link,
    /// Its way to the Kubernetes API.
    pub api: Door,
    name: String,
    listener: Option<TcpListener>,
    /// Its election comes first.
    tasks: Vec<JoinHandle<()>>,
}

impl Pod {
    fn start(&mut self) {
        let times = default_times();
        let listener = self.listener.take().expect("started twice");
        let node = Arc::clone(&self.node);
        let election = run_election(
            Arc::clone(&node),
            self.api.elector(times.lease_duration) as _,
            Holder::new(self.name.as_str(), self.stream.addr.to_string()),
            times,
        );
        self.tasks = vec![
            tokio::spawn(election),
            tokio::spawn(follow_master(Arc::clone(&node))),
            tokio::spawn(async move {
                let _ = serve(node, listener, std::future::pending()).await;
            }),
        ];
    }

    /// Waits until the pod leads, if it is the `first`, or else follows that one, has all it has and may
    /// take over from it.
    async fn is_ready(&self, first: &Self) {
        let (node, master) = (&self.node, &first.node);
        wait_until("a pod to lead or to be in sync", || {
            if Arc::ptr_eq(node, master) {
                return node.is_master();
            }
            node.term() == master.term()
                && node.is_synced()
                && node.is_eligible()
                && node.applied_lsn() == master.database().latest_lsn()
        })
        .await;
    }

    /// The pod is gone at once, and its lease is not released.
    pub fn die(&self) {
        self.tasks.iter().for_each(JoinHandle::abort);
        self.calls.set(Way::Closed);
        self.stream.set(Way::Closed);
    }

    /// The pod renews no lease and answers nobody, and closes no connection.
    pub fn go_silent(&self, way: Way) {
        self.tasks[0].abort();
        self.calls.set(way);
        self.stream.set(way);
    }
}

pub struct Cluster {
    pub api: KubeApi,
    /// The pods of partition 0. The first one leads at the start.
    pub pods: Vec<Pod>,
    /// The way to the one pod of partition 1.
    pub other: SocketAddr,
    /// How many partitions there are.
    pub partitions: u32,
}

impl Cluster {
    /// A cluster whose partition 0 has `count` pods, all in sync.
    pub async fn start(count: usize) -> Self {
        let api = KubeApi::default();
        let (mut pods, mut addresses) = (Vec::new(), Vec::new());
        let mut doors = Vec::new();
        for at in 0..count {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let direct = listener.local_addr().unwrap();
            let calls = Link::to(direct).await;
            addresses.push(calls.addr.to_string());
            doors.push((listener, calls, Link::to(direct).await, api.door(at).await));
        }
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other = listener.local_addr().unwrap();
        let peers = vec![addresses, vec![other.to_string()]];
        let router = |partition: u32, member: usize| {
            let config = RouterConfig {
                member: Some(member),
                ..RouterConfig::new(partition, peers.clone())
            };
            Arc::new(Router::new(config).unwrap())
        };
        for (at, (listener, calls, stream, api)) in doors.into_iter().enumerate() {
            let history = History::default();
            let node = Node::elected(database(&history), format!("p0-{at}"))
                .with_history(history)
                .with_router(router(0, at))
                .with_ack_config(ServerConfig::parse_from(["rations-server"]).ack_config());
            pods.push(Pod {
                node: Arc::new(node),
                calls,
                stream,
                api,
                name: format!("p0-{at}"),
                listener: Some(listener),
                tasks: Vec::new(),
            });
        }
        let history = History::default();
        let node = Node::new(database(&history), "p1-0")
            .with_history(history)
            .with_router(router(1, 0));
        tokio::spawn(serve(Arc::new(node), listener, std::future::pending()));

        for at in 0..count {
            pods[at].start();
            pods[at].is_ready(&pods[0]).await;
        }
        create_collection(channel(other)).await;
        for pod in &pods {
            pod.is_ready(&pods[0]).await;
        }
        Self {
            api,
            pods,
            other,
            partitions: 2,
        }
    }

    /// Waits for a moment at least `after` the last renewal of the first pod at which a replica may
    /// take over from it.
    pub async fn confirmed(&self, after: Duration) {
        self.api.confirmed(0, &self.pods[0].api, after).await;
    }
}

fn database(history: &History) -> Database {
    Database::new(Config {
        log_enabled: true,
        snapshot_tag: Some(history.tag()),
        snapshot_interval: None,
        keep_due: true,
        ..Config::default()
    })
}
