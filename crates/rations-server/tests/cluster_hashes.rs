//! Writing many hashes in one call (`HashSetMany`) on a cluster: entries of every partition in
//! one request, through any pod, with refused entries, long requests and a partition that is down.

mod support;

use std::sync::Arc;
use std::time::Duration;

use rations::db::{Config, Database};
use rations_server::pb::rations_client::RationsClient;
use rations_server::reserved::HASHES;
use rations_server::{
    follow_master, partition_of, pb, serve, AckConfig, AckLevel, Node, Router, RouterConfig,
};
use support::typed_seed::{create_index, hash_get, hash_get_all, numeric_sortable, tag, IndexSpec};
use support::{cluster, typed, Pod};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tonic::transport::Channel;
use tonic::{Code, Status};

const PARTITIONS: u32 = 3;

fn entry(key: &str, fields: &[(&str, &str)]) -> pb::HashEntry {
    pb::HashEntry {
        key: key.to_owned(),
        fields: fields
            .iter()
            .map(|(name, value)| pb::Field {
                name: (*name).to_owned(),
                value: value.as_bytes().to_vec(),
            })
            .collect(),
    }
}

async fn set_many(
    client: &mut RationsClient<Channel>,
    entries: Vec<pb::HashEntry>,
) -> Result<pb::HashSetManyResponse, Status> {
    let reply = client
        .hash_set_many(pb::HashSetManyRequest { entries })
        .await?;
    Ok(reply.into_inner())
}

/// The numbers of documents `query` finds in the index `ix`, through `pod`.
async fn total(pod: &Pod, query: &str) -> u64 {
    let request = pb::SearchRequest {
        index: "ix".into(),
        query: query.into(),
        ..Default::default()
    };
    let reply = typed(pod).await.search(request).await.unwrap();
    reply.into_inner().total
}

async fn index(pod: &Pod) {
    let spec = IndexSpec {
        name: "ix",
        prefixes: &["d:"],
        fields: vec![tag("cat"), numeric_sortable("price")],
    };
    create_index(pod, &spec).await;
}

/// `count` entries under `d:`, every third in the category `red`.
fn docs(count: usize) -> Vec<pb::HashEntry> {
    (0..count)
        .map(|i| {
            let cat = if i % 3 == 0 { "red" } else { "blue" };
            entry(
                &format!("d:{i}"),
                &[("cat", cat), ("price", &i.to_string())],
            )
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_set_many_reaches_every_partition() {
    let pods = cluster(PARTITIONS).await;
    index(&pods[0]).await;
    let mut entries = docs(60);
    entries.extend((0..30).map(|i| entry(&format!("plain:{i}"), &[("n", &i.to_string())])));
    for p in 0..PARTITIONS {
        let here = |e: &pb::HashEntry| partition_of(&e.key, PARTITIONS) == p;
        assert!(entries.iter().any(here), "partition {p} has no key");
    }
    let mut client = typed(&pods[1]).await;
    let reply = set_many(&mut client, entries.clone()).await.unwrap();
    assert_eq!((reply.written, reply.new_fields), (90, 150));
    assert!(reply.rejected.is_empty());

    for pod in &pods {
        assert_eq!(total(pod, "*").await, 60);
        assert_eq!(total(pod, "@cat:{red} @price:[0 29]").await, 10);
        assert_eq!(hash_get(pod, "plain:7", "n").await, Some(b"7".to_vec()));
    }
    // Each hash is on its own partition only.
    for (p, pod) in pods.iter().enumerate() {
        let plain = pod.node.database().collection(HASHES).unwrap();
        for i in 0..30 {
            let key = format!("plain:{i}");
            let here = partition_of(&key, PARTITIONS) as usize == p;
            assert_eq!(plain.exists(&key), here, "{key} on partition {p}");
        }
    }

    // The same call again writes the same values, and none of the fields is new.
    let reply = set_many(&mut client, entries).await.unwrap();
    assert_eq!((reply.written, reply.new_fields), (90, 0));
    assert_eq!(total(&pods[2], "*").await, 60);

    let nothing = set_many(&mut client, Vec::new()).await.unwrap();
    assert_eq!(nothing, pb::HashSetManyResponse::default());
}

/// More entries for a partition than one write round takes; a key's entries stay in order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_set_many_takes_long_requests_in_order() {
    let pods = cluster(PARTITIONS).await;
    index(&pods[0]).await;
    let mut entries = vec![entry("d:0", &[("cat", "first"), ("old", "1")])];
    entries.extend(docs(9_000));
    entries.push(entry("d:0", &[("cat", "last")]));
    entries.push(entry("d:1", &[("price", "wrong")]));
    let mut client = typed(&pods[0]).await;
    let reply = set_many(&mut client, entries).await.unwrap();
    assert_eq!((reply.written, reply.new_fields), (9_002, 18_001));
    let rejected: Vec<&str> = reply.rejected.iter().map(|r| r.key.as_str()).collect();
    assert_eq!(rejected, ["d:1"]);
    assert_eq!(total(&pods[1], "*").await, 9_000);
    assert_eq!(
        hash_get_all(&pods[2], "d:0").await,
        [
            ("cat".to_owned(), b"last".to_vec()),
            ("old".to_owned(), b"1".to_vec()),
            ("price".to_owned(), b"0".to_vec()),
        ]
    );
    assert_eq!(
        hash_get(&pods[2], "d:1", "price").await,
        Some(b"1".to_vec())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_set_many_reports_rejected_entries() {
    let pods = cluster(PARTITIONS).await;
    index(&pods[0]).await;
    for pod in &pods {
        let mut client = typed(pod).await;
        client
            .suggest_add(pb::SuggestAddRequest {
                dict: "dict".into(),
                text: "hello".into(),
                score: 1.0,
                ..Default::default()
            })
            .await
            .unwrap();
        let mut entries = vec![entry("dict", &[("f", "x")]), entry("none", &[])];
        for i in 0..12 {
            // Every other one does not fit the index.
            let price = if i % 2 == 0 { "cheap" } else { "5" };
            entries.push(entry(&format!("d:{i}"), &[("price", price)]));
        }
        let reply = set_many(&mut client, entries).await.unwrap();
        assert_eq!(reply.written, 6);
        // In the order of the request, whatever partition each is on.
        let rejected: Vec<&str> = reply.rejected.iter().map(|r| r.key.as_str()).collect();
        assert_eq!(
            rejected,
            ["dict", "none", "d:0", "d:2", "d:4", "d:6", "d:8", "d:10"]
        );
        // The reason is the one the call for a single hash gives.
        for refused in &reply.rejected {
            let fields = match refused.key.as_str() {
                "dict" => entry("", &[("f", "x")]).fields,
                "none" => Vec::new(),
                _ => entry("", &[("price", "cheap")]).fields,
            };
            let alone = client
                .hash_set(pb::HashSetRequest {
                    key: refused.key.clone(),
                    fields,
                })
                .await
                .unwrap_err();
            assert_eq!(refused.message, alone.message(), "{}", refused.key);
        }
        assert_eq!(total(pod, "*").await, 6);
        assert_eq!(hash_get(pod, "d:0", "price").await, None);
    }
}

/// A pod of the partition `partition` of `peers`: its master, or a replica of `master`.
async fn pod(
    partition: u32,
    listener: TcpListener,
    peers: &[Vec<String>],
    master: Option<String>,
) -> Pod {
    let db = Database::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    let config = RouterConfig {
        request_timeout: Duration::from_secs(3),
        ..RouterConfig::new(partition, peers.to_vec())
    };
    let router = Arc::new(Router::new(config).unwrap());
    let node = match master {
        Some(master) => Node::replica(db, "replica", master),
        None => Node::new(db, format!("master-{partition}")),
    };
    // Each write waits for the replicas in sync.
    let acks = AckConfig {
        default_acks: AckLevel::All,
        min_insync_replicas: 0,
        ..AckConfig::default()
    };
    let node = Arc::new(node.with_router(router).with_ack_config(acks));
    let grpc = listener.local_addr().unwrap();
    tokio::spawn(serve(Arc::clone(&node), listener, std::future::pending()));
    if node.is_replica() {
        tokio::spawn(follow_master(Arc::clone(&node)));
    }
    Pod { node, grpc }
}

async fn listener() -> (TcpListener, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    (listener, address)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_set_many_through_a_replica_pod() {
    let (first, first_at) = listener().await;
    let (second, second_at) = listener().await;
    let (copy, copy_at) = listener().await;
    let peers = vec![vec![first_at.clone(), copy_at], vec![second_at]];
    let first = pod(0, first, &peers, None).await;
    let second = pod(1, second, &peers, None).await;
    let replica = pod(0, copy, &peers, Some(first_at)).await;
    index(&first).await;

    let mut client = typed(&replica).await;
    let reply = set_many(&mut client, docs(100)).await.unwrap();
    assert_eq!((reply.written, reply.new_fields), (100, 200));
    for pod in [&first, &second, &replica] {
        assert_eq!(total(pod, "*").await, 100);
    }
    // The replica gets the hashes of its partition from its master's log.
    let own = (0..100)
        .filter(|i| partition_of(&format!("d:{i}"), 2) == 0)
        .count();
    let copied = || {
        let copy = replica.node.database().collection("ix");
        copy.map_or(0, |ix| ix.len())
    };
    for _ in 0..500 {
        if copied() == own {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(copied(), own);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_set_many_fails_when_a_partition_is_down_and_keeps_the_rest() {
    let (up, up_at) = listener().await;
    let (down, down_at) = listener().await;
    drop(down);
    let peers = vec![vec![up_at], vec![down_at]];
    let up = pod(0, up, &peers, None).await;
    let mut client = typed(&up).await;
    let entries: Vec<_> = (0..20)
        .map(|i| entry(&format!("plain:{i}"), &[("n", "1")]))
        .collect();
    let failed = set_many(&mut client, entries).await.unwrap_err();
    assert_eq!(failed.code(), Code::Unavailable, "{failed}");
    let own = (0..20)
        .map(|i| format!("plain:{i}"))
        .find(|key| partition_of(key, 2) == 0)
        .unwrap();
    assert_eq!(hash_get(&up, &own, "n").await, Some(b"1".to_vec()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hash_set_many_over_the_message_size_stores_nothing() {
    let pods = cluster(PARTITIONS).await;
    let mut client = typed(&pods[0]).await;
    let value = "x".repeat(1 << 20);
    let entries = |count: usize| -> Vec<_> {
        (0..count)
            .map(|i| entry(&format!("big:{i}"), &[("v", &value)]))
            .collect()
    };
    let failed = set_many(&mut client, entries(5)).await.unwrap_err();
    assert_eq!(failed.code(), Code::OutOfRange, "{failed}");
    assert_eq!(hash_get(&pods[0], "big:0", "v").await, None);
    let reply = set_many(&mut client, entries(3)).await.unwrap();
    assert_eq!(reply.written, 3);

    // The largest request a pod takes also reaches another pod, where it is a little larger.
    let largest = "x".repeat((4 << 20) - 24);
    for i in 0..6 {
        let key = format!("g:{i}");
        let sent = vec![entry(&key, &[("v", &largest)])];
        let reply = set_many(&mut client, sent).await.unwrap();
        assert_eq!(reply.written, 1, "{key}");
    }
}

/// A way to the pod at `master` that drops the connection when `marker` is to pass, so that the
/// call that holds it is never answered.
async fn breaks_at(master: String, marker: &'static [u8]) -> String {
    let (front, address) = listener().await;
    tokio::spawn(async move {
        while let Ok((caller, _)) = front.accept().await {
            let master = master.clone();
            tokio::spawn(async move {
                let (mut from_caller, mut to_caller) = caller.into_split();
                let (mut from_master, mut to_master) =
                    TcpStream::connect(master).await.unwrap().into_split();
                let requests = async {
                    let mut bytes = vec![0; 1 << 16];
                    while let Ok(read @ 1..) = from_caller.read(&mut bytes).await {
                        let sent = &bytes[..read];
                        if sent.windows(marker.len()).any(|part| part == marker)
                            || to_master.write_all(sent).await.is_err()
                        {
                            break;
                        }
                    }
                };
                // Either way ending closes both.
                tokio::select! {
                    () = requests => {}
                    _ = tokio::io::copy(&mut from_master, &mut to_caller) => {}
                }
            });
        }
    });
    address
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_whose_master_dies_is_unavailable() {
    let (up, up_at) = listener().await;
    let (master, master_at) = listener().await;
    let way = breaks_at(master_at, b"lost:").await;
    let peers = vec![vec![up_at], vec![way]];
    let up = pod(0, up, &peers, None).await;
    let _master = pod(1, master, &peers, None).await;
    let key = (0..20)
        .map(|i| format!("lost:{i}"))
        .find(|key| partition_of(key, 2) == 1)
        .unwrap();
    let mut client = typed(&up).await;

    let set = pb::HashSetRequest {
        key: key.clone(),
        fields: entry("", &[("n", "1")]).fields,
    };
    let failed = client.hash_set(set).await.unwrap_err();
    assert_eq!(failed.code(), Code::Unavailable, "{failed}");
    let failed = set_many(&mut client, vec![entry(&key, &[("n", "1")])])
        .await
        .unwrap_err();
    assert_eq!(failed.code(), Code::Unavailable, "{failed}");
}
