//! A master whose process is paused for longer than its lease, and goes on as if nothing had happened,
//! never leads beside the pod that took over. Real server processes with the default times elect their
//! master through a fake Kubernetes API, while clients write to each of them.
#![cfg(unix)] // for SIGSTOP and SIGCONT

#[path = "support/kube_api.rs"]
mod kube_api;
#[path = "support/writes.rs"]
mod writes;

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::stream::{self, StreamExt};
use kube_api::{Door, KubeApi, LEASE_NAME};
use rations_server::pb;
use rations_server::pb::admin_client::AdminClient;
use tokio::net::TcpSocket;
use tonic::transport::Channel;
use tonic::Code;
use writes::{channel, create_collection, has, By, Write, Writes};

const PODS: usize = 3;
const ROUNDS: u32 = 5;
const LEASE: Duration = Duration::from_secs(2);

/// A server process, which is killed at the end. What it logged is shown if the test fails.
struct Server {
    name: String,
    addr: SocketAddr,
    door: Door,
    channel: Channel,
    child: Child,
    log: Arc<Mutex<Vec<String>>>,
    kubeconfig: std::path::PathBuf,
    /// Keeps the port from others until the server listens on it.
    _port: TcpSocket,
}

impl Drop for Server {
    fn drop(&mut self) {
        // This also ends a paused process.
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_file(&self.kubeconfig);
        if std::thread::panicking() {
            let log = self.log.lock().unwrap();
            eprintln!("--- {}:\n{}", self.name, log.join("\n"));
        }
    }
}

impl Server {
    fn start(at: usize, door: Door, port: TcpSocket, peers: &str) -> Self {
        let name = format!("pod-{at}");
        let addr = port.local_addr().unwrap();
        let file = format!("rations-paused-{}-{at}.yaml", std::process::id());
        let kubeconfig = std::env::temp_dir().join(file);
        std::fs::write(&kubeconfig, door.kubeconfig()).unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_rations-server"));
        // The client of the Kubernetes API refuses to start with a proxy.
        for proxy in ["HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY"] {
            command.env_remove(proxy);
            command.env_remove(proxy.to_lowercase());
        }
        let mut child = command
            .args(["--election", "kubernetes", "--lease-name", LEASE_NAME])
            .args(["--node-name", &name])
            .args(["--listen", &addr.to_string()])
            .args(["--advertise-addr", &addr.to_string()])
            .args(["--partition-peers", peers])
            .env("KUBECONFIG", &kubeconfig)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn rations-server");
        let stderr = child.stderr.take().unwrap();
        let log = Arc::new(Mutex::new(Vec::new()));
        let lines = Arc::clone(&log);
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                lines.lock().unwrap().push(line);
            }
        });
        Self {
            channel: channel(addr),
            name,
            addr,
            door,
            child,
            log,
            kubeconfig,
            _port: port,
        }
    }

    fn signal(&self, signal: &str) {
        let pid = self.child.id().to_string();
        let sent = Command::new("kill").args([signal, &pid]).status().unwrap();
        assert!(sent.success(), "kill {signal} {pid}");
    }

    /// How this pod sees the partition; `None` if it does not answer.
    async fn status(&self) -> Option<pb::PartitionStatus> {
        let mut admin = AdminClient::new(self.channel.clone());
        let status = admin.cluster_status(pb::ClusterStatusRequest::default());
        let mut status = status.await.ok()?.into_inner();
        Some(status.partitions.remove(0))
    }
}

/// Asks again until `done` gives something.
async fn until<T>(what: &str, within: Duration, mut done: impl AsyncFnMut() -> Option<T>) -> T {
    let start = Instant::now();
    loop {
        if let Some(found) = done().await {
            return found;
        }
        assert!(start.elapsed() < within, "{what}: not within {within:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

struct Cluster {
    api: KubeApi,
    servers: Vec<Server>,
}

impl Cluster {
    async fn start() -> Self {
        let api = KubeApi::default();
        let ports: Vec<TcpSocket> = (0..PODS)
            .map(|_| {
                let port = TcpSocket::new_v4().unwrap();
                port.set_reuseaddr(true).unwrap();
                port.bind("127.0.0.1:0".parse().unwrap()).unwrap();
                port
            })
            .collect();
        let addresses: Vec<String> = ports
            .iter()
            .map(|port| port.local_addr().unwrap().to_string())
            .collect();
        let peers = addresses.join(",");
        let mut servers = Vec::new();
        for (at, port) in ports.into_iter().enumerate() {
            servers.push(Server::start(at, api.door(at).await, port, &peers));
        }
        Self { api, servers }
    }

    /// The pod that the lease names.
    fn leader(&self) -> Option<usize> {
        let (holder, _) = self.api.holder()?;
        self.servers.iter().position(|s| s.name == holder)
    }

    /// Waits until the pod `leader` has every other one in sync, as its replicas.
    async fn all_follow(&self, leader: usize) {
        let master = &self.servers[leader];
        until(
            "the others to follow",
            Duration::from_secs(30),
            async || {
                let status = master.status().await?;
                let in_sync = status.replicas.iter().filter(|r| r.in_sync).count();
                (status.master == master.name && in_sync == PODS - 1).then_some(())
            },
        )
        .await;
    }

    /// Pauses the master at least `after` its last renewal, at a moment when a replica may take over.
    async fn pause(&self, master: usize, after: Duration) -> Instant {
        let server = &self.servers[master];
        loop {
            let renewal = self.api.confirmed(master, &server.door, after).await;
            server.signal("-STOP");
            let paused = Instant::now();
            // It may have sent one more renewal until then, which no replica can have confirmed.
            tokio::time::sleep(Duration::from_millis(50)).await;
            if self.api.last_write().unwrap().at == renewal.at {
                return paused;
            }
            server.signal("-CONT");
        }
    }
}

fn confirmed_by_all(write: &Write) -> bool {
    write.acks == pb::Acks::All && write.taken()
}

/// Waits until the pod itself has each of `keys`.
async fn holds(server: &Server, keys: &[String]) {
    let what = format!("{} to have every confirmed write", server.name);
    until(&what, Duration::from_secs(15), async || {
        let missing = stream::iter(keys)
            .map(|key| async move { !has(server.channel.clone(), key).await })
            .buffer_unordered(64)
            .filter(|missing| std::future::ready(*missing))
            .count()
            .await;
        (missing == 0).then_some(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_master_never_leads_beside_the_new_one() {
    let cluster = Cluster::start().await;
    let servers = &cluster.servers;
    let start = Duration::from_secs(30);
    let mut old = until("a first master", start, async || cluster.leader()).await;
    cluster.all_follow(old).await;
    create_collection(servers[old].channel.clone()).await;
    // Each pod gets writes that it has to take or to refuse itself.
    let writes: Vec<Writes> = servers
        .iter()
        .map(|server| {
            let acks = &[pb::Acks::All, pb::Acks::Leader];
            Writes::start(server.addr, By::ItSelf, acks, 1, Duration::from_millis(15))
        })
        .collect();

    for round in 0..ROUNDS {
        let begin = Instant::now();
        writes[old]
            .are_back("the master", begin, Duration::from_secs(3))
            .await;
        let paused = cluster.pause(old, Duration::from_millis(100) * round).await;
        // The signal takes a moment to arrive.
        let surely_paused = paused + Duration::from_millis(50);

        let what = format!("round {round}: another pod to lead");
        let new = until(&what, Duration::from_secs(3), async || {
            cluster.leader().filter(|&leader| leader != old)
        })
        .await;
        let left = Duration::from_secs(3).saturating_sub(paused.elapsed());
        let now = Instant::now();
        writes[new].are_back("the new master", now, left).await;
        // Writes wait at the paused master meanwhile.
        tokio::time::sleep(Duration::from_millis(150) * (round + 1)).await;
        assert!(paused.elapsed() > LEASE, "the pause was too short");

        servers[old].signal("-CONT");
        let resumed = Instant::now();
        cluster.all_follow(new).await;
        tokio::time::sleep(Duration::from_millis(500)).await;

        // Neither those that waited nor those that came after the pause were taken.
        let late = writes[old].since(surely_paused);
        assert!(late.iter().any(|w| w.started < resumed));
        assert!(late.iter().any(|w| w.started > resumed));
        for write in late {
            assert!(
                !write.taken(),
                "round {round}: the old master took a write {:?} after it was paused, and was \
                 resumed after {:?}",
                write.started - paused,
                resumed - paused
            );
        }
        // It is a replica, and says so.
        let refused = writes[old].since(resumed);
        let mut codes = refused.iter().filter_map(|w| w.answer.as_ref());
        let last = codes.next_back().unwrap().1.as_ref().unwrap_err();
        assert_eq!(last.code(), Code::FailedPrecondition, "round {round}");

        let keys: Vec<String> = writes
            .iter()
            .flat_map(|w| w.since(begin))
            .filter(confirmed_by_all)
            .map(|w| w.key)
            .collect();
        assert!(!keys.is_empty());
        holds(&servers[new], &keys).await;
        holds(&servers[old], &keys).await;
        old = new;
    }

    for writes in &writes {
        writes.stop();
    }
    let answered = async || {
        let mut all = writes.iter().flat_map(Writes::all);
        all.all(|w| w.answer.is_some()).then_some(())
    };
    until(
        "every write to be answered",
        Duration::from_secs(40),
        answered,
    )
    .await;

    // Who took writes in which generation, and when the first of them was answered and the last one
    // that it took had started.
    let mut generations: BTreeMap<u64, (usize, Instant, Instant)> = BTreeMap::new();
    for (pod, write) in (0..).zip(&writes).flat_map(|(pod, w)| {
        let all = w.all().into_iter();
        all.map(move |write| (pod, write))
    }) {
        let Some((at, Ok(generation))) = write.answer else {
            continue;
        };
        let entry = generations
            .entry(generation)
            .or_insert((pod, at, write.started));
        assert_eq!(entry.0, pod, "two pods took writes in {generation}");
        entry.1 = entry.1.min(at);
        entry.2 = entry.2.max(write.started);
    }
    let all: Vec<_> = generations.values().collect();
    assert_eq!(all.len(), ROUNDS as usize + 1, "{generations:?}");
    for pair in all.windows(2) {
        let (before, next) = (pair[0], pair[1]);
        assert_ne!(before.0, next.0, "the lease changed hands");
        assert!(
            before.2 < next.1,
            "{} still took a write after {} had taken one",
            servers[before.0].name,
            servers[next.0].name
        );
    }

    // Nothing that was confirmed was lost later on either.
    let confirmed = writes.iter().flat_map(Writes::all).filter(confirmed_by_all);
    let keys: Vec<String> = confirmed.map(|w| w.key).collect();
    for server in servers {
        holds(server, &keys).await;
    }
}
