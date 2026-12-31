//! The limit of the calls at once on a pod: what it refuses and what it never does, and that a
//! connection whose client is gone is closed, so that its calls free their places.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::db::{Config, Database};
use rations_server::pb::{self, admin_client::AdminClient, data_client::DataClient};
use rations_server::{follow_master, partition_of, Node};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::{Code, Status};
use tonic_health::pb::{health_client::HealthClient, HealthCheckRequest};

mod support;

use support::held::Held;
use support::{
    cluster_with,
    raw::{self, channel},
    typed, Pod,
};

const LIMIT: Duration = Duration::from_secs(60);

/// The only pod of a cluster, which `build` finishes.
async fn one_pod(build: impl Fn(Node) -> Node) -> Pod {
    cluster_with(1, false, |_, node| build(node))
        .await
        .remove(0)
}

fn hash(key: &str) -> pb::HashSetRequest {
    pb::HashSetRequest {
        key: key.to_owned(),
        fields: vec![pb::Field {
            name: "f".to_owned(),
            value: b"v".to_vec(),
        }],
    }
}

/// Sets a hash through `pod`.
async fn set(pod: &Pod, key: &str) -> Result<(), Status> {
    let mut client = typed(pod).await;
    client.hash_set(hash(key)).await.map(|_| ())
}

fn assert_refused(reply: Result<(), Status>, max: u32) {
    let status = reply.unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted, "{status}");
    let text = format!(
        "too many calls at once on this pod (at most {max}); nothing was done, retry later"
    );
    assert_eq!(status.message(), text);
}

/// Waits until `pod` takes a call again.
async fn until_taken(pod: &Pod, key: &str) {
    let deadline = Instant::now() + LIMIT;
    while let Err(status) = set(pod, key).await {
        assert_eq!(status.code(), Code::ResourceExhausted, "{status}");
        assert!(Instant::now() < deadline, "no place became free");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_above_the_limit_are_refused() {
    let pod = one_pod(|node| node.with_max_calls(2)).await;
    // The connections do not matter: one has a call of its own, the other two calls.
    let shared = channel(pod.grpc).await;
    let first = Held::start(&pod, shared.clone(), "a").await;
    let second = Held::start(&pod, channel(pod.grpc).await, "b").await;
    let before = pod.node.database().latest_lsn();
    assert_refused(set(&pod, "h").await, 2);
    let mut client = typed(&pod).await;
    let key = |key: &str| pb::HashKeyRequest {
        key: key.to_owned(),
    };
    let read = client.hash_get_all(key("h")).await;
    assert_refused(read.map(|_| ()), 2);
    assert_eq!(pod.node.database().latest_lsn(), before, "it wrote");

    // One ends: the next call is taken at once, and its place is free again after it.
    first.finish().await;
    let empty = client.hash_get_all(key("h")).await.unwrap().into_inner();
    assert!(empty.fields.is_empty(), "{empty:?}");
    for _ in 0..20 {
        set(&pod, "h").await.unwrap();
    }
    // A call that fails frees its place too.
    for _ in 0..3 {
        let nothing = pb::HashSetRequest {
            fields: Vec::new(),
            ..hash("h")
        };
        let bad = client.hash_set(nothing).await.unwrap_err();
        assert_eq!(bad.code(), Code::InvalidArgument, "{bad}");
    }

    // The client gives a call up; its connection stays.
    let third = Held::start(&pod, shared, "c").await;
    assert_refused(set(&pod, "h").await, 2);
    third.give_up().await;
    until_taken(&pod, "h").await;
    second.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_reply_that_is_not_read_keeps_its_place() {
    let pod = one_pod(|node| node.with_max_calls(1)).await;
    // More than the buffers of a connection hold; the most that one call can bring is 4 MiB.
    let mut client = typed(&pod).await;
    for name in ["a", "b", "c", "d"] {
        let field = pb::Field {
            name: name.to_owned(),
            value: vec![b'x'; 3 << 20],
        };
        let large = pb::HashSetRequest {
            key: "large".to_owned(),
            fields: vec![field],
        };
        client.hash_set(large).await.unwrap();
    }
    let connection = channel(pod.grpc).await;
    // A `HashKeyRequest`: the key is field 1.
    let request = [&[0x0a, 5][..], b"large"].concat();
    let open = || {
        let path = "/rations.v1.Rations/HashGetAll";
        raw::open(connection.clone(), path, request.clone())
    };
    for reads_on in [true, false] {
        let mut reply = open().await.unwrap();
        // Long enough for the pod to hand over all that it can.
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert_refused(set(&pod, "h").await, 1);
        }
        if reads_on {
            assert!(reply.message().await.unwrap().is_some());
            assert!(reply.message().await.unwrap().is_none());
            set(&pod, "h").await.unwrap();
        } else {
            drop(reply);
            until_taken(&pod, "h").await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_is_no_limit() {
    let pod = one_pod(|node| node.with_max_calls(0)).await;
    let mut held = Vec::new();
    for i in 0..8 {
        held.push(Held::start(&pod, channel(pod.grpc).await, &format!("k{i}")).await);
    }
    set(&pod, "h").await.unwrap();
    for call in held {
        assert!(call.runs());
        call.finish().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pods_and_probes_are_never_refused() {
    let pods = cluster_with(2, false, |partition, node| match partition {
        1 => node.with_max_calls(1),
        _ => node,
    })
    .await;
    let (free, busy) = (&pods[0], &pods[1]);
    let mut keys = (0..).map(|i| format!("k{i}"));
    let mut key = || keys.find(|key| partition_of(key, 2) == 1).unwrap();
    let collection = pb::CreateCollectionRequest {
        name: "c".to_owned(),
        ..Default::default()
    };
    let mut admin = AdminClient::new(channel(busy.grpc).await);
    let held = Held::start(busy, channel(busy.grpc).await, &key()).await;

    // The busy pod is asked for its keys by the other one, with the call itself (`Data`) and with an
    // internal one (`Rations`).
    let at = key();
    set(free, &at).await.unwrap();
    assert_refused(set(busy, &at).await, 1);
    admin.create_collection(collection).await.unwrap();
    let record = pb::InsertRequest {
        collection: "c".to_owned(),
        key: at,
        ..Default::default()
    };
    let mut data = DataClient::new(channel(free.grpc).await);
    data.insert(record.clone()).await.unwrap();
    let mut data = DataClient::new(channel(busy.grpc).await);
    assert_refused(data.insert(record).await.map(|_| ()), 1);

    // An operator, a probe and a replica.
    let status = admin.cluster_status(pb::ClusterStatusRequest::default());
    assert_eq!(status.await.unwrap().into_inner().partitions.len(), 2);
    let mut health = HealthClient::new(channel(busy.grpc).await);
    health.check(HealthCheckRequest::default()).await.unwrap();
    let db = Database::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    let replica = Node::replica(db, "replica", busy.grpc.to_string()).with_partition(1);
    let replica = Arc::new(replica);
    let following = tokio::spawn(follow_master(Arc::clone(&replica)));
    let deadline = Instant::now() + LIMIT;
    while !replica.is_synced() {
        assert!(Instant::now() < deadline, "{}", replica.replication_note());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    following.abort();
    assert_refused(set(busy, "h").await, 1);
    assert!(held.runs());
    held.finish().await;
}

/// Holds a write session, which keeps writes and the reads of what it wrote waiting, until the
/// result is dropped or sent to.
fn stall(pod: &Pod) -> std::sync::mpsc::Sender<()> {
    let node = Arc::clone(&pod.node);
    let (release, released) = std::sync::mpsc::channel();
    let (holds, held) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        rations::lock::write_session(|| {
            let db = node.database();
            let names = db.list_collections();
            for name in names {
                // A touch of the key's shard is enough.
                let _ = db.collection(&name).map(|c| c.delete("slow"));
            }
            holds.send(()).unwrap();
            let _ = released.recv_timeout(LIMIT);
        })
    });
    held.recv().unwrap();
    release
}

/// Starts `call` on a limit of 1, gives it up while its work waits, and checks that it counts until
/// `release` lets that work end.
async fn give_up_while_it_works(
    pod: &Pod,
    call: JoinHandle<()>,
    release: std::sync::mpsc::Sender<()>,
) {
    // A call that is taken fails at once without waiting for anything.
    let probe = || async {
        let nothing = pb::HashSetRequest {
            fields: Vec::new(),
            ..hash("probe")
        };
        typed(pod).await.hash_set(nothing).await.unwrap_err()
    };
    // Long enough for the work to reach the blocking pool.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!call.is_finished());
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(probe().await.code(), Code::ResourceExhausted);
    }
    release.send(()).unwrap();
    let deadline = Instant::now() + LIMIT;
    while probe().await.code() == Code::ResourceExhausted {
        assert!(Instant::now() < deadline, "no place became free");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn work_whose_client_gave_up_is_counted() {
    let pod = one_pod(|node| node.with_max_calls(1)).await;
    set(&pod, "slow").await.unwrap();
    let release = stall(&pod);
    let mut client = typed(&pod).await;
    let read = tokio::spawn(async move {
        let key = "slow".to_owned();
        let _ = client.hash_get_all(pb::HashKeyRequest { key }).await;
    });
    give_up_while_it_works(&pod, read, release).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_was_given_up_is_whole() {
    let pod = one_pod(|node| node.with_max_calls(1)).await;
    set(&pod, "other").await.unwrap();
    let keys: Vec<String> = (0..100).map(|i| format!("w{i}")).collect();
    let release = stall(&pod);
    let entries = keys.iter().map(|key| pb::HashEntry {
        key: key.clone(),
        fields: hash(key).fields,
    });
    let entries = entries.collect();
    let mut client = typed(&pod).await;
    let write = tokio::spawn(async move {
        let many = pb::HashSetManyRequest { entries };
        let _ = client.hash_set_many(many).await;
    });
    give_up_while_it_works(&pod, write, release).await;

    let mut client = typed(&pod).await;
    let mut written = 0;
    for key in &keys {
        let key = pb::HashKeyRequest { key: key.clone() };
        let reply = client.hash_get_all(key).await.unwrap().into_inner();
        written += usize::from(!reply.fields.is_empty());
    }
    // It was queued when its client gave up, so it is applied: all of it.
    assert_eq!(written, keys.len());
}

/// A `HashSetMany` of more entries than one write round takes (1,024), given up while its first
/// round waits, is applied whole or not at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_of_several_rounds_that_was_given_up_is_whole() {
    let pod = one_pod(|node| node.with_max_calls(1)).await;
    set(&pod, "other").await.unwrap();
    let keys: Vec<String> = (0..3000).map(|i| format!("w{i}")).collect();
    let release = stall(&pod);
    let entries = keys.iter().map(|key| pb::HashEntry {
        key: key.clone(),
        fields: hash(key).fields,
    });
    let entries = entries.collect();
    let mut client = typed(&pod).await;
    let write = tokio::spawn(async move {
        let many = pb::HashSetManyRequest { entries };
        let _ = client.hash_set_many(many).await;
    });
    give_up_while_it_works(&pod, write, release).await;
    // Long enough for any round that is still to come.
    tokio::time::sleep(Duration::from_secs(1)).await;

    let mut client = typed(&pod).await;
    let mut written = 0;
    for key in &keys {
        let key = pb::HashKeyRequest { key: key.clone() };
        let reply = client.hash_get_all(key).await.unwrap().into_inner();
        written += usize::from(!reply.fields.is_empty());
    }
    assert!(
        written == 0 || written == keys.len(),
        "{written} of {} entries were written",
        keys.len()
    );
}

/// A call whose deadline passes while its work runs counts until that work has ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn work_whose_deadline_passed_is_counted() {
    let pod = one_pod(|node| node.with_max_calls(1)).await;
    set(&pod, "slow").await.unwrap();
    let release = stall(&pod);
    let mut client = typed(&pod).await;
    let mut read = tonic::Request::new(pb::HashKeyRequest {
        key: "slow".to_owned(),
    });
    read.set_timeout(Duration::from_millis(200));
    let failed = client.hash_get_all(read).await.unwrap_err();
    assert_ne!(failed.code(), Code::ResourceExhausted, "{failed}");
    // Long enough for the pod to see the deadline too.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_refused(set(&pod, "h").await, 1);
    release.send(()).unwrap();
    until_taken(&pod, "h").await;
}

/// Calls given up one after another fill the limit, and every place comes back, once each.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_place_of_given_up_work_comes_back_once() {
    let pod = one_pod(|node| node.with_max_calls(3)).await;
    set(&pod, "slow").await.unwrap();
    let release = stall(&pod);
    let mut calls = Vec::new();
    for write in [false, true, false] {
        let mut client = typed(&pod).await;
        calls.push(tokio::spawn(async move {
            let key = "slow".to_owned();
            if write {
                let _ = client.hash_set(hash(&key)).await;
            } else {
                let _ = client.hash_get_all(pb::HashKeyRequest { key }).await;
            }
        }));
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    for call in calls {
        assert!(!call.is_finished());
        call.abort();
        assert!(call.await.unwrap_err().is_cancelled());
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_refused(set(&pod, "h").await, 3);
    release.send(()).unwrap();
    until_taken(&pod, "h").await;

    // All three are free again, and no more than three.
    let mut held = Vec::new();
    for key in ["a", "b", "c"] {
        let deadline = Instant::now() + LIMIT;
        while set(&pod, key).await.is_err() {
            assert!(Instant::now() < deadline, "no place became free");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        held.push(Held::start(&pod, channel(pod.grpc).await, key).await);
    }
    assert_refused(set(&pod, "h").await, 3);
    for call in held {
        call.finish().await;
    }
}

/// Two partitions, one pod each; the first, which the calls of the test ask, has a limit of 1.
async fn two_partitions() -> Vec<Pod> {
    cluster_with(2, false, |partition, node| match partition {
        0 => node.with_max_calls(1),
        _ => node,
    })
    .await
}

/// A `WriteBatch` message is written on one partition after another: given up while the first one
/// waits, it still reaches the second.
#[test]
fn a_batch_over_partitions_that_was_given_up_is_whole() {
    // One blocking thread, so that the test can make the writes wait in the queue for it.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let pods = two_partitions().await;
        let collection = pb::CreateCollectionRequest {
            name: "c".to_owned(),
            ..Default::default()
        };
        let mut admin = AdminClient::new(channel(pods[0].grpc).await);
        admin.create_collection(collection).await.unwrap();
        let keys: Vec<String> = (0..100).map(|i| format!("w{i}")).collect();
        let records = keys.iter().map(|key| pb::BatchRecord {
            key: key.clone(),
            ..Default::default()
        });
        let message = pb::WriteBatchRequest {
            collection: "c".to_owned(),
            records: records.collect(),
            ..Default::default()
        };
        let (release, released) = std::sync::mpsc::channel();
        let (holds, held) = oneshot::channel();
        tokio::task::spawn_blocking(move || {
            holds.send(()).unwrap();
            let _ = released.recv_timeout(LIMIT);
        });
        held.await.unwrap();
        let mut data = DataClient::new(channel(pods[0].grpc).await);
        let write = tokio::spawn(async move {
            let _ = data.write_batch(tokio_stream::iter([message])).await;
        });
        give_up_while_it_works(&pods[0], write, release).await;

        let held = |partition: usize| pods[partition].node.database().collection("c").unwrap();
        for key in &keys {
            let partition = partition_of(key, 2) as usize;
            assert!(held(partition).exists(key), "{key} of {partition}");
        }
    });
}

/// An index change checks every partition before it applies anything: given up while the first one
/// is at it, it still ends with the index on both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_change_that_was_given_up_reaches_every_partition() {
    let pods = two_partitions().await;
    let create = |name: &str| pb::CreateIndexRequest {
        name: name.to_owned(),
        prefixes: vec!["w".to_owned()],
        fields: vec![pb::IndexField {
            name: "f".to_owned(),
            r#type: pb::IndexFieldType::Tag.into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    // There are hashes and an index on both partitions before.
    let mut client = typed(&pods[0]).await;
    for i in 0..200 {
        client.hash_set(hash(&format!("w{i}"))).await.unwrap();
    }
    client.create_index(create("first")).await.unwrap();
    let release = stall(&pods[0]);
    let request = create("second");
    let change = tokio::spawn(async move {
        let _ = client.create_index(request).await;
    });
    give_up_while_it_works(&pods[0], change, release).await;

    for pod in &pods {
        let mut client = typed(pod).await;
        let name = "second".to_owned();
        let found = client.get_index(pb::GetIndexRequest { name }).await;
        assert!(found.is_ok(), "{found:?}");
    }
}

/// A proxy for one connection to `pod` that passes nothing on any more once it is told, but keeps
/// both ends open; then it gives the pod's end back.
async fn freezing_proxy(
    pod: SocketAddr,
) -> (SocketAddr, oneshot::Sender<()>, JoinHandle<[TcpStream; 2]>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (freeze, frozen) = oneshot::channel();
    let ends = tokio::spawn(async move {
        let (mut client, _) = listener.accept().await.unwrap();
        let mut server = TcpStream::connect(pod).await.unwrap();
        tokio::select! {
            _ = tokio::io::copy_bidirectional(&mut client, &mut server) => {}
            _ = frozen => {}
        }
        [client, server]
    });
    (addr, freeze, ends)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dead_connection_is_closed() {
    let (interval, timeout) = (Duration::from_millis(200), Duration::from_secs(1));
    let pod = one_pod(|node| node.with_max_calls(2).with_keep_alive(interval, timeout)).await;
    let live = Held::start(&pod, channel(pod.grpc).await, "live").await;
    let (proxy, freeze, ends) = freezing_proxy(pod.grpc).await;
    let dead = Held::start(&pod, channel(proxy).await, "dead").await;
    assert_refused(set(&pod, "h").await, 2);

    freeze.send(()).unwrap();
    // Both stay open: only the pod can end the connection.
    let [_client, mut server] = ends.await.unwrap();
    until_taken(&pod, "h").await;
    // What the pod sent until it closed the connection, and then the end or a reset.
    let mut sent = Vec::new();
    let closed = tokio::time::timeout(LIMIT, server.read_to_end(&mut sent)).await;
    assert!(closed.is_ok(), "the connection is still open");
    assert!(dead.runs(), "its client got an answer");

    // A client that is only quiet answers the pings, and keeps its connection.
    tokio::time::sleep(3 * (interval + timeout)).await;
    assert!(live.runs());
    live.finish().await;
}
