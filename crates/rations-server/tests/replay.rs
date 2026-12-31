//! A replica that is behind applies the changes of different shards side by side: what it ends up
//! with, what a snapshot taken meanwhile holds, and how far it says it is.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::log::{LogEntry, LogOp};
use rations::schema::Schema;
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::replication_client::ReplicationClient;
use rations_server::pb::replication_message::Message;
use rations_server::pb::replication_server::{Replication, ReplicationServer};
use rations_server::pb::{self, IndexFieldType as Type};
use rations_server::{follow_master, serve, Node};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tokio_stream::StreamExt;
use tonic::transport::Channel;
use tonic::{Request, Response, Status};

const HOUR: Duration = Duration::from_secs(3600);
const KEYS: u64 = 600;

fn database() -> Database {
    Database::new(Config {
        log_enabled: true,
        // More shards than one would have CPUs, also on a small machine.
        shards_per_collection: std::num::NonZeroUsize::new(8).unwrap(),
        ..Config::default()
    })
}

async fn start(node: Arc<Node>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve(node, listener, std::future::pending()));
    addr
}

async fn master() -> (Arc<Node>, RationsClient<Channel>, SocketAddr) {
    let node = Arc::new(Node::new(database(), "master"));
    let addr = start(Arc::clone(&node)).await;
    let channel = Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    (node, RationsClient::new(channel), addr)
}

fn follow(master: SocketAddr) -> Arc<Node> {
    let node = Arc::new(Node::replica(database(), "replica", master.to_string()));
    tokio::spawn(follow_master(Arc::clone(&node)));
    node
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

async fn caught_up(master: &Node, replica: &Node) {
    let last = master.database().latest_lsn();
    wait_until("caught up", || replica.applied_lsn() == last).await;
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

async fn create_index(pod: &mut RationsClient<Channel>, name: &str, prefix: &str) {
    let field = |name: &str, kind: Type| pb::IndexField {
        name: name.to_owned(),
        r#type: kind as i32,
        ..Default::default()
    };
    pod.create_index(pb::CreateIndexRequest {
        name: name.to_owned(),
        prefixes: vec![prefix.to_owned()],
        fields: vec![field("title", Type::Text), field("price", Type::Numeric)],
        ..Default::default()
    })
    .await
    .unwrap();
}

async fn hashes(pod: &mut RationsClient<Channel>, rng: &mut Rng, prefix: &str, count: u64) {
    let entries = (0..count)
        .map(|_| {
            let field = |name: &str, value: String| pb::Field {
                name: name.to_owned(),
                value: value.into_bytes(),
            };
            pb::HashEntry {
                key: format!("{prefix}{}", rng.below(KEYS)),
                fields: vec![
                    field("title", format!("red lamp {}", rng.below(9))),
                    field("price", rng.below(1000).to_string()),
                ],
            }
        })
        .collect();
    pod.hash_set_many(pb::HashSetManyRequest { entries })
        .await
        .unwrap();
}

/// Random writes and deletes on a collection of its own, `short` also with expiries that pass
/// while the log is applied.
fn writes(db: &Database, rng: &mut Rng, ops: usize, short: bool) {
    let items = db.collection("items").unwrap();
    for _ in 0..ops {
        let key = format!("k{}", rng.below(KEYS));
        let price = rng.below(1000).to_string();
        let fields: [(&str, &[u8]); 2] = [("color", b"red"), ("price", price.as_bytes())];
        match rng.below(9) {
            0 | 1 => items.insert(&key, &fields).unwrap(),
            2 => items.set_fields(&key, &fields[1..]).unwrap(),
            3 => {
                items.remove_fields(&key, &["color"]);
            }
            4 => {
                items.delete(&key);
            }
            5 => {
                items.expire(&key, HOUR);
            }
            6 => {
                items.persist(&key);
            }
            7 if short => items
                .insert_with_ttl(&key, &fields, Duration::from_millis(20))
                .unwrap(),
            _ => items.insert_with_ttl(&key, &fields, HOUR).unwrap(),
        }
    }
}

fn create_items(db: &Database) {
    let schema = Schema::new().text("color").numeric("price");
    db.create_collection("items", schema).unwrap();
}

/// The fields of a record, and whether it expires.
type Record = (Vec<(String, Vec<u8>)>, bool);

/// The records of `collection`, with the fields in name order, and whether each expires.
fn records(collection: &Collection) -> BTreeMap<String, Record> {
    let mut found = BTreeMap::new();
    for shard in 0..collection.shard_count() {
        for key in collection.matching_keys(shard, |_| true) {
            let (Some(fields), Some(ttl)) = (collection.get(&key), collection.ttl(&key)) else {
                continue;
            };
            let mut fields: Vec<_> = fields
                .into_iter()
                .map(|(name, value)| (name.to_string(), value))
                .collect();
            fields.sort();
            found.insert(key, (fields, ttl.is_some()));
        }
    }
    found
}

fn assert_same_records(master: &Database, other: &Database) {
    assert_eq!(master.list_collections(), other.list_collections());
    for name in master.list_collections() {
        assert_eq!(
            records(&master.collection(&name).unwrap()),
            records(&other.collection(&name).unwrap()),
            "collection {name}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_parallel_replay_equals_the_master() {
    let (node, mut pod, addr) = master().await;
    create_items(node.database());
    create_index(&mut pod, "shop", "item:").await;
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    // One replica follows all along, one only when everything is written.
    let early = follow(addr);
    for round in 0..30 {
        writes(node.database(), &mut rng, 200, true);
        hashes(&mut pod, &mut rng, "item:", 150).await;
        hashes(&mut pod, &mut rng, "plain:", 80).await;
        let keys: Vec<String> = (0..20)
            .map(|_| format!("item:{}", rng.below(KEYS)))
            .collect();
        pod.delete_keys(pb::KeysRequest { keys }).await.unwrap();
        for _ in 0..10 {
            let key = format!("item:{}", rng.below(KEYS));
            let seconds = 3600;
            pod.expire_key(pb::ExpireKeyRequest { key, seconds })
                .await
                .unwrap();
            let key = format!("item:{}", rng.below(KEYS));
            pod.persist_key(pb::HashKeyRequest { key }).await.unwrap();
        }
        match round {
            5 => {
                node.database()
                    .create_collection("tmp", Schema::new())
                    .unwrap();
            }
            8 => create_index(&mut pod, "second", "plain:").await,
            12 => {
                pod.alter_index(pb::AlterIndexRequest {
                    name: "shop".into(),
                    add_fields: vec![pb::IndexField {
                        name: "color".into(),
                        r#type: Type::Tag as i32,
                        ..Default::default()
                    }],
                })
                .await
                .unwrap();
            }
            18 => node.database().drop_collection("tmp").unwrap(),
            22 => {
                pod.drop_index(pb::DropIndexRequest {
                    name: "second".into(),
                    delete_documents: false,
                })
                .await
                .unwrap();
            }
            _ => {}
        }
    }
    let late = follow(addr);
    // Past the short expiries.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let log = node.database().log_from(1).unwrap();
    for replica in [&early, &late] {
        caught_up(&node, replica).await;
        let own = replica.database().log_from(1).unwrap();
        assert_eq!(own.len(), log.len());
        for (own, master) in own.iter().zip(&log) {
            assert_eq!(own.encode(), master.encode());
        }
        assert_same_records(node.database(), replica.database());
        assert_eq!(replica.full_syncs(), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_during_a_replay_loses_nothing() {
    let (node, mut pod, addr) = master().await;
    create_items(node.database());
    create_index(&mut pod, "shop", "item:").await;
    let mut rng = Rng(7);
    for _ in 0..60 {
        writes(node.database(), &mut rng, 500, false);
        hashes(&mut pod, &mut rng, "item:", 300).await;
    }
    let log = node.database().log_from(1).unwrap();

    let replica = follow(addr);
    let done = Arc::new(AtomicBool::new(false));
    let taking = {
        let (replica, done) = (Arc::clone(&replica), Arc::clone(&done));
        std::thread::spawn(move || {
            // Some of them, spread over the replay: each with how far the replica was.
            let mut taken: Vec<(u64, Vec<u8>)> = Vec::new();
            while !done.load(Ordering::Acquire) {
                let at = replica.applied_lsn();
                if at == 0 || taken.last().is_some_and(|(last, _)| at < last + 1500) {
                    std::thread::yield_now();
                    continue;
                }
                let mut bytes = Vec::new();
                replica.database().snapshot_to(&mut bytes).unwrap();
                taken.push((at, bytes));
            }
            taken
        })
    };
    caught_up(&node, &replica).await;
    done.store(true, Ordering::Release);
    let taken = taking.join().unwrap();
    assert!(!taken.is_empty());

    for (at, bytes) in taken {
        let restarted = database();
        // A shard that the snapshot takes for newer than it is lacks a record that a later
        // change wants, or keeps an old one.
        let refusing = restarted.refuse_missing();
        restarted
            .restore(bytes.as_slice(), &log)
            .unwrap_or_else(|e| panic!("snapshot taken at {at}: {e}"));
        drop(refusing);
        assert_same_records(node.database(), &restarted);
    }
}

/// A master whose entry `bad` the replica cannot apply. Only the first stream begins: the
/// replica then stays as the failure left it.
#[derive(Clone)]
struct Spoiled {
    master: ReplicationClient<Channel>,
    bad: u64,
    streams: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl Replication for Spoiled {
    type StreamStream = ReceiverStream<Result<pb::ReplicationMessage, Status>>;

    async fn stream(
        &self,
        request: Request<pb::ReplicationRequest>,
    ) -> Result<Response<Self::StreamStream>, Status> {
        if self.streams.fetch_add(1, Ordering::SeqCst) > 0 {
            std::future::pending::<()>().await;
        }
        let mut from = self.master.clone().stream(request).await?.into_inner();
        let (to, stream) = mpsc::channel(1);
        let bad = self.bad;
        tokio::spawn(async move {
            while let Some(mut message) = from.next().await {
                if let Ok(pb::ReplicationMessage {
                    message: Some(Message::Entries(batch)),
                    ..
                }) = &mut message
                {
                    for bytes in &mut batch.entries {
                        let mut entry = LogEntry::decode(bytes).unwrap();
                        if entry.lsn == bad {
                            entry.op = LogOp::SetFields {
                                collection: "items".into(),
                                key: "spoiled".into(),
                                fields: vec![("price".into(), b"1".to_vec())],
                            };
                            *bytes = entry.encode();
                        }
                    }
                }
                if to.send(message).await.is_err() {
                    return;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(stream)))
    }

    async fn report_applied(
        &self,
        request: Request<pb::AppliedReport>,
    ) -> Result<Response<pb::AppliedAck>, Status> {
        self.master.clone().report_applied(request).await
    }

    async fn split_check(
        &self,
        _: Request<pb::SplitCheckRequest>,
    ) -> Result<Response<pb::SplitCheckReply>, Status> {
        Err(Status::unimplemented("not relayed"))
    }

    async fn copy_step(
        &self,
        _: Request<pb::CopyStepRequest>,
    ) -> Result<Response<pb::CopyStepReply>, Status> {
        Err(Status::unimplemented("not relayed"))
    }

    type CopySlotsStream = Self::StreamStream;

    async fn copy_slots(
        &self,
        _: Request<pb::CopySlotsRequest>,
    ) -> Result<Response<Self::CopySlotsStream>, Status> {
        Err(Status::unimplemented("not relayed"))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn applied_lsn_never_runs_ahead() {
    const RECORDS: u64 = 20_000;
    const BAD: u64 = 12_345;
    let (node, _, addr) = master().await;
    create_items(node.database());
    let items = node.database().collection("items").unwrap();
    for i in 0..RECORDS {
        items.insert(&format!("k{i}"), &[("price", b"1")]).unwrap();
    }
    // Entry 1 creates the collection, so entry `lsn` puts the record `lsn - 2`.
    let spoiled = Spoiled {
        master: ReplicationClient::connect(format!("http://{addr}"))
            .await
            .unwrap(),
        bad: BAD,
        streams: Arc::default(),
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay = listener.local_addr().unwrap();
    let streams = Arc::clone(&spoiled.streams);
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ReplicationServer::new(spoiled))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );

    let replica = follow(relay);
    let done = Arc::new(AtomicBool::new(false));
    let reading = {
        let (replica, done) = (Arc::clone(&replica), Arc::clone(&done));
        std::thread::spawn(move || {
            let mut rng = Rng(3);
            while !done.load(Ordering::Acquire) {
                let applied = replica.applied_lsn();
                if applied < 2 {
                    continue;
                }
                let items = replica.database().collection("items").unwrap();
                for lsn in [applied, 2 + rng.below(applied - 1)] {
                    let key = format!("k{}", lsn - 2);
                    assert!(items.exists(&key), "{key} is missing at {applied}");
                }
            }
        })
    };
    // The replica asks for a stream again once it has given up on the first one.
    wait_until("the failure", || streams.load(Ordering::SeqCst) > 1).await;
    done.store(true, Ordering::Release);
    reading.join().unwrap();

    assert_eq!(replica.applied_lsn(), BAD - 1);
    assert_eq!(replica.database().latest_lsn(), BAD - 1);
    let mut log = node.database().log_from(1).unwrap();
    log.truncate((BAD - 1) as usize);
    assert_eq!(replica.database().log_from(1).unwrap(), log);
    let items = replica.database().collection("items").unwrap();
    for lsn in 2..BAD {
        assert!(items.exists(&format!("k{}", lsn - 2)));
    }
}

async fn client(addr: SocketAddr) -> RationsClient<Channel> {
    let channel = Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    RationsClient::new(channel)
}

/// Searches, snapshots and changes of indexes, aliases and collections while the replica applies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn searches_and_snapshots_do_not_stop_a_replay() {
    let (node, mut pod, addr) = master().await;
    create_items(node.database());
    create_index(&mut pod, "shop", "item:").await;
    let replica = follow(addr);
    let mut reader = client(start(Arc::clone(&replica)).await).await;
    let done = Arc::new(AtomicBool::new(false));
    let searching = {
        let done = Arc::clone(&done);
        tokio::spawn(async move {
            while !done.load(Ordering::Acquire) {
                for query in ["*", "lamp", "@price:[10 500]"] {
                    let request = pb::SearchRequest {
                        index: "shop".into(),
                        query: query.into(),
                        ..Default::default()
                    };
                    // Refused while the index is not there or altered.
                    let _ = reader.search(request).await;
                }
            }
        })
    };
    let taking = {
        let (replica, done) = (Arc::clone(&replica), Arc::clone(&done));
        std::thread::spawn(move || {
            while !done.load(Ordering::Acquire) {
                let mut bytes = Vec::new();
                replica.database().snapshot_to(&mut bytes).unwrap();
                database().restore(bytes.as_slice(), &[]).unwrap();
            }
        })
    };
    let mut rng = Rng(11);
    for round in 0..24 {
        writes(node.database(), &mut rng, 300, false);
        hashes(&mut pod, &mut rng, "item:", 400).await;
        match round % 8 {
            1 => create_index(&mut pod, "other", "item:").await,
            2 => {
                pod.add_alias(pb::AliasRequest {
                    alias: "a".into(),
                    index: "other".into(),
                })
                .await
                .unwrap();
            }
            3 => {
                pod.alter_index(pb::AlterIndexRequest {
                    name: "other".into(),
                    add_fields: vec![pb::IndexField {
                        name: "color".into(),
                        r#type: Type::Tag as i32,
                        ..Default::default()
                    }],
                })
                .await
                .unwrap();
            }
            4 => {
                pod.drop_index(pb::DropIndexRequest {
                    name: "other".into(),
                    delete_documents: false,
                })
                .await
                .unwrap();
            }
            // The same name again, with other fields.
            5 => {
                node.database().drop_collection("items").unwrap();
                node.database()
                    .create_collection("items", Schema::new().text("color").numeric("price"))
                    .unwrap();
            }
            _ => {}
        }
    }
    caught_up(&node, &replica).await;
    done.store(true, Ordering::Release);
    searching.await.unwrap();
    taking.join().unwrap();
    assert_same_records(node.database(), replica.database());
    assert_eq!(replica.full_syncs(), 0);
}

/// A master whose entries after `held` up to `last` arrive in one message, with the entry `bad`
/// among them spoiled. Only the first stream begins, as when the master dies afterwards.
#[derive(Clone)]
struct Dying {
    spoiled: Spoiled,
    held: u64,
    last: u64,
}

#[tonic::async_trait]
impl Replication for Dying {
    type StreamStream = ReceiverStream<Result<pb::ReplicationMessage, Status>>;

    async fn stream(
        &self,
        request: Request<pb::ReplicationRequest>,
    ) -> Result<Response<Self::StreamStream>, Status> {
        let mut from = self
            .spoiled
            .stream(request)
            .await?
            .into_inner()
            .into_inner();
        let (to, stream) = mpsc::channel(1);
        let (held, last) = (self.held, self.last);
        tokio::spawn(async move {
            let mut waiting = Vec::new();
            while let Some(mut message) = from.recv().await {
                if let Ok(pb::ReplicationMessage {
                    message: Some(Message::Entries(batch)),
                    ..
                }) = &mut message
                {
                    let lsn = |bytes: &[u8]| LogEntry::decode(bytes).unwrap().lsn;
                    if batch.entries.first().is_some_and(|b| lsn(b) > held) {
                        waiting.append(&mut batch.entries);
                        if waiting.last().is_none_or(|b| lsn(b) < last) {
                            continue;
                        }
                        batch.entries = std::mem::take(&mut waiting);
                    }
                }
                if to.send(message).await.is_err() {
                    return;
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(stream)))
    }

    async fn report_applied(
        &self,
        request: Request<pb::AppliedReport>,
    ) -> Result<Response<pb::AppliedAck>, Status> {
        let mut ack = self.spoiled.report_applied(request).await?;
        // As the master judges it up to the writes that are about to fail here.
        ack.get_mut().in_sync = true;
        Ok(ack)
    }

    async fn split_check(
        &self,
        r: Request<pb::SplitCheckRequest>,
    ) -> Result<Response<pb::SplitCheckReply>, Status> {
        self.spoiled.split_check(r).await
    }

    async fn copy_step(
        &self,
        r: Request<pb::CopyStepRequest>,
    ) -> Result<Response<pb::CopyStepReply>, Status> {
        self.spoiled.copy_step(r).await
    }

    type CopySlotsStream = Self::StreamStream;

    async fn copy_slots(
        &self,
        r: Request<pb::CopySlotsRequest>,
    ) -> Result<Response<Self::CopySlotsStream>, Status> {
        self.spoiled.copy_slots(r).await
    }
}

/// A run that fails leaves changes of other shards that the log does not have. A replica with such
/// data must not lead: its own replicas would resume after its log and never get them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_with_more_than_its_log_is_no_successor() {
    // Which shards are done when the entry fails differs from run to run.
    for _ in 0..8 {
        fail_in_a_run_and_check_who_may_lead().await;
    }
}

async fn fail_in_a_run_and_check_who_may_lead() {
    const FIRST: u64 = 100;
    const RECORDS: u64 = 900;
    const BAD: u64 = 400;
    let (node, _, addr) = master().await;
    create_items(node.database());
    let items = node.database().collection("items").unwrap();
    let insert = |from: u64, to: u64| {
        for i in from..to {
            items.insert(&format!("k{i}"), &[("price", b"1")]).unwrap();
        }
    };
    insert(0, FIRST);
    let dying = Dying {
        spoiled: Spoiled {
            master: ReplicationClient::connect(format!("http://{addr}"))
                .await
                .unwrap(),
            bad: BAD,
            streams: Arc::default(),
        },
        // Entry 1 creates the collection.
        held: FIRST + 1,
        last: RECORDS + 1,
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay = listener.local_addr().unwrap();
    let streams = Arc::clone(&dying.spoiled.streams);
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(ReplicationServer::new(dying))
            .serve_with_incoming(TcpListenerStream::new(listener)),
    );
    let replica = follow(relay);
    wait_until("in sync", || replica.is_eligible()).await;
    insert(FIRST, RECORDS);
    wait_until("the failure", || streams.load(Ordering::SeqCst) > 1).await;

    assert_eq!(replica.applied_lsn(), BAD - 1);
    let applied = replica.database().collection("items").unwrap();
    // The record of entry `lsn` is `lsn - 2`.
    let unlogged = (BAD - 2..RECORDS)
        .filter(|i| applied.exists(&format!("k{i}")))
        .count();
    assert!(
        !replica.is_eligible() || unlogged == 0,
        "may lead with {unlogged} records that its log lacks"
    );
}
