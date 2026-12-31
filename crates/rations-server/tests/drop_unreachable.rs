//! `DropIndex` with a partition other than 0 out of reach: it drops the index nowhere.

#[path = "support/one_partition.rs"]
mod one_partition;
mod support;

use std::sync::Arc;
use std::time::Duration;

use one_partition::{drop_index, holders, index_names};
use rations::db::{Config, Database};
use rations_server::{serve, Node, Router, RouterConfig};
use support::typed_seed::{create_index, hash_set, tag, IndexSpec};
use support::{typed, Pod};
use tokio::net::{TcpListener, TcpSocket};
use tokio::sync::oneshot;
use tonic::Code;

/// The partition that goes away.
const GONE: usize = 2;

/// The pods of partitions 0 and 1 of a cluster of three with the index `goods` over some hashes,
/// after the pod of the third has stopped. The socket keeps its address, without listening: calls
/// to it are refused, and no other test gets the port.
async fn without_the_last() -> (Vec<Pod>, TcpSocket) {
    let mut listeners = Vec::new();
    for _ in 0..=GONE {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addresses: Vec<_> = listeners.iter().map(|l| l.local_addr().unwrap()).collect();
    let peers: Vec<_> = addresses.iter().map(|a| vec![a.to_string()]).collect();
    let (stop, stopped) = oneshot::channel::<()>();
    let mut stopped = Some(stopped);
    let mut last = None;
    let mut pods = Vec::new();
    for ((partition, listener), grpc) in (0..).zip(listeners).zip(&addresses) {
        let config = RouterConfig {
            retry_delay: Duration::from_millis(20),
            ..RouterConfig::new(partition, peers.clone())
        };
        let db = Database::new(Config {
            log_enabled: true,
            ..Config::default()
        });
        let router = Arc::new(Router::new(config).unwrap());
        let node = Arc::new(Node::new(db, format!("p{partition}")).with_router(router));
        let stopped = stopped.take_if(|_| partition as usize == GONE);
        let shutdown = async {
            match stopped {
                Some(stopped) => drop(stopped.await),
                None => std::future::pending().await,
            }
        };
        last = Some(tokio::spawn(serve(Arc::clone(&node), listener, shutdown)));
        pods.push(Pod { node, grpc: *grpc });
    }
    let goods = IndexSpec {
        name: "goods",
        prefixes: &["g:"],
        fields: vec![tag("brand")],
    };
    create_index(&pods[0], &goods).await;
    for i in 0..30 {
        hash_set(&pods[0], &format!("g:{i}"), &[("brand", "acme")]).await;
    }

    stop.send(()).unwrap();
    last.unwrap().await.unwrap().unwrap();
    pods.truncate(GONE);
    let socket = TcpSocket::new_v4().unwrap();
    socket.set_reuseaddr(true).unwrap();
    socket.bind(addresses[GONE]).unwrap();
    (pods, socket)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_without_a_partition_drops_the_index_nowhere() {
    let (pods, _gone) = without_the_last().await;
    let records = || -> Vec<usize> {
        let goods = |pod: &Pod| pod.node.database().collection("goods").unwrap().len();
        pods.iter().map(goods).collect()
    };
    let before = records();
    assert!(before.iter().all(|&n| n > 0), "{before:?}");
    for asked in &pods {
        let mut client = typed(asked).await;
        for delete_documents in [false, true] {
            let dropped = drop_index(&mut client, "goods", delete_documents).await;
            let error = dropped.unwrap_err();
            assert_eq!(error.code(), Code::Unavailable, "{error}");
            assert!(!error.message().contains("TRYAGAIN"), "{error}");
            assert_eq!(holders(&pods, "goods"), [0, 1]);
            assert_eq!(index_names(&mut client).await, ["goods"]);
            assert_eq!(records(), before);
        }
    }
}

/// The partition that is gone might be the one that holds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn whether_an_index_is_missing_is_not_known_without_a_partition() {
    let (pods, _gone) = without_the_last().await;
    for asked in &pods {
        let dropped = drop_index(&mut typed(asked).await, "nope", false).await;
        let error = dropped.unwrap_err();
        assert_eq!(error.code(), Code::Unavailable, "{error}");
    }
}
