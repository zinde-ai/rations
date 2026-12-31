//! A cluster of pods on random ports, and proxies in front of them that can fail on purpose.
#![allow(dead_code)] // each test file uses some of these

use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use rations::db::{Config, Database};
use rations_server::{serve, Node, Router, RouterConfig};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

/// A cluster of `partitions` pods, one per partition; the addresses of the pods.
pub async fn cluster(partitions: u32) -> Vec<SocketAddr> {
    let nodes = nodes(partitions, |node| node).await;
    nodes.into_iter().map(|(addr, _)| addr).collect()
}

/// The pods of [`cluster`], each its address and its node, which `build` finishes.
pub async fn nodes(partitions: u32, build: impl Fn(Node) -> Node) -> Vec<(SocketAddr, Arc<Node>)> {
    let mut listeners = Vec::new();
    for _ in 0..partitions {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let peers: Vec<Vec<String>> = listeners
        .iter()
        .map(|l| vec![l.local_addr().unwrap().to_string()])
        .collect();
    let mut pods = Vec::new();
    for (partition, listener) in listeners.into_iter().enumerate() {
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        let router = Router::new(RouterConfig::new(partition as u32, peers.clone())).unwrap();
        let addr = listener.local_addr().unwrap();
        let node = Node::new(db, format!("p{partition}")).with_router(Arc::new(router));
        let node = Arc::new(build(node));
        tokio::spawn(serve(Arc::clone(&node), listener, std::future::pending()));
        pods.push((addr, node));
    }
    pods
}

/// What a proxy does with the connections it accepts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Passes the bytes both ways.
    Forward,
    /// Reads and drops what the client sends and closes the connection after 300 ms: the
    /// request left, and no answer comes.
    Swallow,
}

/// A TCP proxy in front of a pod.
pub struct Proxy {
    pub addr: SocketAddr,
    /// How many connections it accepted.
    pub accepted: Arc<AtomicUsize>,
    kill: watch::Sender<bool>,
}

impl Proxy {
    /// Stops accepting and closes every connection (the pod went away).
    pub fn kill(&self) {
        let _ = self.kill.send(true);
    }

    pub fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }
}

/// A proxy for `backend`.
pub async fn proxy(backend: SocketAddr, mode: Mode) -> Proxy {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepted = Arc::new(AtomicUsize::new(0));
    let (kill, killed) = watch::channel(false);
    let count = Arc::clone(&accepted);
    tokio::spawn(async move {
        let mut stop = killed.clone();
        loop {
            tokio::select! {
                _ = stop.wait_for(|k| *k) => return,
                accept = listener.accept() => {
                    let Ok((client, _)) = accept else { return };
                    count.fetch_add(1, Ordering::SeqCst);
                    let mut stop = killed.clone();
                    tokio::spawn(async move {
                        tokio::select! {
                            _ = stop.wait_for(|k| *k) => {}
                            () = pipe(client, backend, mode) => {}
                        }
                    });
                }
            }
        }
    });
    Proxy {
        addr,
        accepted,
        kill,
    }
}

async fn pipe(mut client: TcpStream, backend: SocketAddr, mode: Mode) {
    match mode {
        Mode::Forward => {
            let Ok(mut server) = TcpStream::connect(backend).await else {
                return;
            };
            let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
        }
        Mode::Swallow => {
            let mut buf = [0u8; 4096];
            let _ = tokio::time::timeout(Duration::from_millis(300), async {
                while client.read(&mut buf).await.is_ok_and(|n| n > 0) {}
            })
            .await;
        }
    }
}
