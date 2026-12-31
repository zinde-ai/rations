//! Test support: a cluster of pods on random ports, and a typed client of a pod.
#![allow(dead_code)] // each test file uses some of these

use std::net::SocketAddr;
use std::sync::Arc;

use rations::db::{Config, Database};
use rations_server::pb::rations_client::RationsClient;
use rations_server::{serve, Node, Router, RouterConfig};
use tokio::net::TcpListener;
use tonic::transport::Channel;

pub mod error_words;
pub mod growing;
pub mod held;
pub mod one_pod;
pub mod raw;
pub mod recorder;
pub mod typed_seed;

/// One pod of a test cluster.
pub struct Pod {
    pub node: Arc<Node>,
    pub grpc: SocketAddr,
}

/// A cluster of `partitions` pods, one per partition, each with a write log.
pub async fn cluster(partitions: u32) -> Vec<Pod> {
    cluster_known(partitions, false).await
}

/// A cluster as [`cluster`]; with `known`, each pod knows its position among its partition's
/// pods, so a cursor id names the pod.
pub async fn cluster_known(partitions: u32, known: bool) -> Vec<Pod> {
    cluster_with(partitions, known, |_, node| node).await
}

/// A cluster as [`cluster_known`] whose nodes `build` finishes: it gets each partition's number
/// and node.
pub async fn cluster_with(
    partitions: u32,
    known: bool,
    build: impl Fn(usize, Node) -> Node,
) -> Vec<Pod> {
    let listeners = listeners(partitions).await;
    let peers = addresses(&listeners);
    pods_on(listeners, peers, known, build)
}

/// `count` listeners on random ports.
async fn listeners(count: u32) -> Vec<TcpListener> {
    let mut listeners = Vec::new();
    for _ in 0..count {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    listeners
}

/// The addresses of partitions with one pod each.
fn addresses(listeners: &[TcpListener]) -> Vec<Vec<String>> {
    listeners
        .iter()
        .map(|l| vec![l.local_addr().unwrap().to_string()])
        .collect()
}

/// Starts the pod of each partition on its listener; the pods reach each other at `peers`, and
/// `build` finishes each node.
fn pods_on(
    listeners: Vec<TcpListener>,
    peers: Vec<Vec<String>>,
    known: bool,
    build: impl Fn(usize, Node) -> Node,
) -> Vec<Pod> {
    let mut pods = Vec::new();
    for (partition, listener) in listeners.into_iter().enumerate() {
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        let config = RouterConfig {
            member: known.then_some(0),
            ..RouterConfig::new(partition as u32, peers.clone())
        };
        let router = Router::new(config).unwrap();
        let grpc = listener.local_addr().unwrap();
        let node = Node::new(db, format!("p{partition}")).with_router(Arc::new(router));
        let node = Arc::new(build(partition, node));
        tokio::spawn(serve(Arc::clone(&node), listener, std::future::pending()));
        pods.push(Pod { node, grpc });
    }
    pods
}

/// A cluster as [`cluster`] whose pods reach each other through the recorder, which keeps what a
/// pod asks of another and what it gets. A pod asks itself nothing this way.
pub async fn cluster_recorded(partitions: u32) -> (Vec<Pod>, recorder::Recorder) {
    let (real, between) = (listeners(partitions).await, listeners(partitions).await);
    let peers = addresses(&between);
    let recorder = recorder::Recorder::default();
    for (listener, pod) in between.into_iter().zip(&real) {
        recorder.stand_before(pod.local_addr().unwrap(), listener);
    }
    (pods_on(real, peers, false, |_, node| node), recorder)
}

/// A typed gRPC client of the pod `pod`: the calls of the `Rations` service.
pub async fn typed(pod: &Pod) -> RationsClient<Channel> {
    let channel = Channel::from_shared(format!("http://{}", pod.grpc))
        .unwrap()
        .connect()
        .await
        .unwrap();
    RationsClient::new(channel).max_decoding_message_size(256 << 20)
}

/// How many places for records the tables of `collection` have: the highest record id of each shard
/// and those below it. Falls only when unused memory is freed or the last records go.
pub fn places(collection: &rations::collection::Collection) -> u64 {
    let of_shard = |shard| {
        // No record has this id or a higher one; whether the ids below hold one is not known yet.
        let (mut low, mut high) = (0_u32, 1 << 24);
        while low < high {
            let middle = low + (high - low) / 2;
            // From `middle` on, whether or not the read sees the record.
            let from = rations::collection::KeyPosition::at_record(middle);
            let (keys, next) = collection.scan_keys(shard, from, 1).expect("never refused");
            if keys.is_empty() && next.is_none() {
                high = middle;
            } else {
                low = middle + 1;
            }
        }
        u64::from(high)
    };
    (0..collection.shard_count()).map(of_shard).sum()
}
