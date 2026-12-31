//! A master that is nearly full refuses calls that add data and takes everything else; it takes
//! new data again by itself when there is room.
//!
//! The nodes here get their memory numbers from a [`Gauge`] the test turns, except in the last
//! tests, which run the real binary with its default guard.

use std::collections::BTreeSet;
use std::io::{BufRead, BufReader};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant};

use rations::db::{Config, Database};
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{self, Acks};
use rations_server::{
    follow_master, partition_of, run_election, serve, ElectionConfig, Holder, MemoryElector,
    MemoryProbe, MemoryUsage, Node,
};
use tokio::net::TcpListener;
use tonic::transport::Channel;
use tonic::{Code, Status};

mod support;

use support::typed_seed::{numeric_sortable, tag, text};
use support::{cluster_with, Pod};

const MIB: u64 = 1 << 20;

/// A payload just below 64 KiB leaves room for log framing in the same allocation size class.
const LOG_FILL_BYTES: usize = (64 << 10) - 512;

/// The guard's threshold in percent and the limit of the [`Gauge`]: 1000 MiB beside the log buffer,
/// so it closes above 450 MiB and opens again below 400 MiB. The numbers are far above what the
/// logs of these tests hold, which the node really counts and leaves out.
const PERCENT: u8 = 45;
const LOG_BUFFER: u64 = 256 * MIB;
const LIMIT: u64 = 1000 * MIB + LOG_BUFFER;
const FULL: u64 = 900 * MIB;
const ROOM: u64 = 100 * MIB;

/// The memory numbers of a node, as the test sets them, and how often the node read them.
#[derive(Clone, Debug)]
struct Gauge {
    live: Arc<AtomicU64>,
    reads: Arc<AtomicU64>,
}

impl Gauge {
    fn new(live: u64) -> Self {
        Self {
            live: Arc::new(AtomicU64::new(live)),
            reads: Arc::default(),
        }
    }

    fn set(&self, live: u64) {
        self.live.store(live, Ordering::SeqCst);
    }

    fn reads(&self) -> u64 {
        self.reads.load(Ordering::SeqCst)
    }
}

impl MemoryProbe for Gauge {
    fn usage(&self) -> MemoryUsage {
        self.reads.fetch_add(1, Ordering::SeqCst);
        MemoryUsage {
            live_bytes: self.live.load(Ordering::SeqCst),
            process_bytes: 1,
            limit_bytes: LIMIT,
        }
    }
}

fn database() -> Database {
    Database::new(Config {
        log_enabled: true,
        log_buffer_bytes: LOG_BUFFER as usize,
        ..Config::default()
    })
}

/// Serves `node` on a free port.
async fn start(node: Node) -> Pod {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc = listener.local_addr().unwrap();
    let node = Arc::new(node);
    tokio::spawn(serve(Arc::clone(&node), listener, std::future::pending()));
    Pod { node, grpc }
}

fn field(name: &str, value: &str) -> pb::Field {
    pb::Field {
        name: name.to_owned(),
        value: value.as_bytes().to_vec(),
    }
}

fn record(collection: &str, key: &str) -> pb::InsertRequest {
    pb::InsertRequest {
        collection: collection.to_owned(),
        key: key.to_owned(),
        fields: vec![field("a", "new")],
        ..Default::default()
    }
}

/// Every call of the `Data`, `Admin` and `Rations` services, as the proto file declares them: a
/// call added there fails the tests until it is in [`Calls::run`] and, if it adds data, in
/// [`ADDS_DATA`].
fn rpcs() -> Vec<&'static str> {
    let proto = include_str!("../../rations-proto/proto/rations/v1/rations.proto");
    let mut service = "";
    let mut names = Vec::new();
    for line in proto.lines() {
        if let Some(rest) = line.strip_prefix("service ") {
            service = rest.trim_end_matches(" {");
        } else if let Some(rest) = line.trim_start().strip_prefix("rpc ") {
            if ["Data", "Admin", "Rations"].contains(&service) {
                names.push(rest.split('(').next().unwrap());
            }
        }
    }
    assert!(names.len() > 40, "{names:?}");
    names
}

/// The calls a nearly full master refuses.
const ADDS_DATA: [&str; 14] = [
    "Insert",
    "Replace",
    "SetFields",
    "WriteBatch",
    "CreateCollection",
    "CreateIndex",
    "AlterIndex",
    "SetSynonymGroup",
    "HashSet",
    "HashSetMany",
    "HashSetIfAbsent",
    "HashIncrement",
    "HashIncrementFloat",
    "SuggestAdd",
];

/// Clients of one pod, and the names of the things the calls work on.
struct Calls {
    data: DataClient<Channel>,
    admin: AdminClient<Channel>,
    typed: RationsClient<Channel>,
    /// The record, hash and dictionary the calls name; [`Calls::seed`] makes them.
    key: String,
}

impl Calls {
    async fn new(pod: &Pod, key: &str) -> Self {
        let channel = Channel::from_shared(format!("http://{}", pod.grpc))
            .unwrap()
            .connect()
            .await
            .unwrap();
        Self {
            data: DataClient::new(channel.clone()),
            admin: AdminClient::new(channel.clone()),
            typed: RationsClient::new(channel),
            key: key.to_owned(),
        }
    }

    /// The dictionary of the suggestion calls: a key of its own, in the partition of `key`.
    fn dict(&self) -> String {
        (0..)
            .map(|i| format!("dict{i}"))
            .find(|dict| partition_of(dict, 2) == partition_of(&self.key, 2))
            .unwrap()
    }

    /// Makes what the calls read, change and drop.
    async fn seed(&mut self) {
        for name in ["c", "dropped"] {
            let request = pb::CreateCollectionRequest {
                name: name.to_owned(),
                ..Default::default()
            };
            self.admin.create_collection(request).await.unwrap();
        }
        for name in ["idx", "gone"] {
            let request = pb::CreateIndexRequest {
                name: name.to_owned(),
                prefixes: vec![if name == "idx" { "" } else { "gone:" }.to_owned()],
                fields: vec![tag("t"), numeric_sortable("n"), text("body")],
                ..Default::default()
            };
            self.typed.create_index(request).await.unwrap();
        }
        for alias in ["moved", "removed"] {
            let request = pb::AliasRequest {
                alias: alias.to_owned(),
                index: "idx".to_owned(),
            };
            self.typed.add_alias(request).await.unwrap();
        }
        let group = pb::SetSynonymGroupRequest {
            index: "idx".to_owned(),
            group: "removed".to_owned(),
            words: vec!["shoe".to_owned(), "boot".to_owned()],
        };
        self.typed.set_synonym_group(group).await.unwrap();
        let mut insert = record("c", &self.key);
        insert.fields.push(field("b", "old"));
        self.data.insert(insert).await.unwrap();
        for key in [self.key.as_str(), "another", "one more"] {
            let request = pb::HashSetRequest {
                key: key.to_owned(),
                fields: ["t", "n", "f", "x"].map(|name| field(name, "1")).to_vec(),
            };
            self.typed.hash_set(request).await.unwrap();
        }
        for text in ["hello", "help"] {
            let request = pb::SuggestAddRequest {
                dict: self.dict(),
                text: text.to_owned(),
                score: 1.0,
                ..Default::default()
            };
            self.typed.suggest_add(request).await.unwrap();
        }
    }

    /// Opens a cursor over the index and gives its id.
    async fn cursor(&mut self) -> Result<i64, Status> {
        let request = pb::AggregateCursorRequest {
            aggregate: Some(pb::AggregateRequest {
                index: "idx".to_owned(),
                query: "*".to_owned(),
                ..Default::default()
            }),
            count: Some(1),
            ..Default::default()
        };
        let reply = self.typed.aggregate_cursor(request).await?;
        Ok(reply.into_inner().id)
    }

    /// Runs the call `name` with a request that is right for what [`Calls::seed`] made.
    async fn run(&mut self, name: &str) -> Result<(), Status> {
        let (key, dict) = (self.key.clone(), self.dict());
        let (c, idx, t) = ("c".to_owned(), "idx".to_owned(), "t".to_owned());
        let hash = pb::HashKeyRequest { key: key.clone() };
        let hash_field = pb::HashFieldRequest {
            key: key.clone(),
            field: "f".to_owned(),
        };
        let keyed = pb::KeyRequest {
            collection: c.clone(),
            key: key.clone(),
            ..Default::default()
        };
        let alias = |alias: &str| pb::AliasRequest {
            alias: alias.to_owned(),
            index: "idx".to_owned(),
        };
        let expiry = |seconds: i64| pb::ExpireKeyRequest {
            key: key.clone(),
            seconds,
        };
        let (data, admin, typed) = (&mut self.data, &mut self.admin, &mut self.typed);
        match name {
            "Insert" => data.insert(record("c", &key)).await.map(drop),
            "Replace" => data.replace(record("c", &key)).await.map(drop),
            "SetFields" => {
                let request = pb::SetFieldsRequest {
                    collection: c,
                    key,
                    fields: vec![field("a", "set")],
                    ..Default::default()
                };
                data.set_fields(request).await.map(drop)
            }
            "WriteBatch" => {
                let request = pb::WriteBatchRequest {
                    collection: c,
                    records: vec![pb::BatchRecord {
                        key,
                        fields: vec![field("a", "batch")],
                        ..Default::default()
                    }],
                    ..Default::default()
                };
                data.write_batch(tokio_stream::iter([request]))
                    .await
                    .map(drop)
            }
            "RemoveFields" => {
                let request = pb::RemoveFieldsRequest {
                    collection: c,
                    key,
                    names: vec!["b".to_owned()],
                    ..Default::default()
                };
                data.remove_fields(request).await.map(drop)
            }
            "Delete" => data.delete(keyed).await.map(drop),
            "Get" => {
                let request = pb::GetRequest {
                    collection: c,
                    key,
                    ..Default::default()
                };
                data.get(request).await.map(drop)
            }
            "Exists" => {
                let request = pb::ExistsRequest {
                    collection: c,
                    key,
                    ..Default::default()
                };
                data.exists(request).await.map(drop)
            }
            "Expire" => {
                let request = pb::ExpireRequest {
                    collection: c,
                    key,
                    ttl_ms: 3_600_000,
                    ..Default::default()
                };
                data.expire(request).await.map(drop)
            }
            "Persist" => data.persist(keyed).await.map(drop),
            "Ttl" => {
                let request = pb::TtlRequest {
                    collection: c,
                    key,
                    ..Default::default()
                };
                data.ttl(request).await.map(drop)
            }
            "Query" => {
                let request = pb::QueryRequest {
                    collection: c,
                    ..Default::default()
                };
                data.query(request).await.map(drop)
            }
            "Count" => {
                let request = pb::CountRequest {
                    collection: c,
                    ..Default::default()
                };
                data.count(request).await.map(drop)
            }
            "CreateCollection" => {
                let request = pb::CreateCollectionRequest {
                    name: "created".to_owned(),
                    ..Default::default()
                };
                admin.create_collection(request).await.map(drop)
            }
            "DropCollection" => {
                let request = pb::DropCollectionRequest {
                    name: "dropped".to_owned(),
                };
                admin.drop_collection(request).await.map(drop)
            }
            "ListCollections" => admin
                .list_collections(pb::ListCollectionsRequest::default())
                .await
                .map(drop),
            "ClusterStatus" => admin
                .cluster_status(pb::ClusterStatusRequest::default())
                .await
                .map(drop),
            "CreateIndex" => {
                let request = pb::CreateIndexRequest {
                    name: "created_idx".to_owned(),
                    fields: vec![tag("t")],
                    ..Default::default()
                };
                typed.create_index(request).await.map(drop)
            }
            "AlterIndex" => {
                let request = pb::AlterIndexRequest {
                    name: idx,
                    add_fields: vec![tag("added")],
                };
                typed.alter_index(request).await.map(drop)
            }
            "SetSynonymGroup" => {
                let request = pb::SetSynonymGroupRequest {
                    index: idx,
                    group: "added".to_owned(),
                    words: vec!["red".to_owned(), "rot".to_owned()],
                };
                typed.set_synonym_group(request).await.map(drop)
            }
            "DeleteSynonymGroup" => {
                let request = pb::DeleteSynonymGroupRequest {
                    index: idx,
                    group: "removed".to_owned(),
                };
                typed.delete_synonym_group(request).await.map(drop)
            }
            "SynonymGroups" => typed
                .synonym_groups(pb::SynonymGroupsRequest { index: idx })
                .await
                .map(drop),
            "DropIndex" => {
                let request = pb::DropIndexRequest {
                    name: "gone".to_owned(),
                    ..Default::default()
                };
                typed.drop_index(request).await.map(drop)
            }
            "ListIndexes" => typed
                .list_indexes(pb::ListIndexesRequest::default())
                .await
                .map(drop),
            "GetIndex" => typed
                .get_index(pb::GetIndexRequest { name: idx })
                .await
                .map(drop),
            "AddAlias" => typed.add_alias(alias("fresh")).await.map(drop),
            "UpdateAlias" => typed.update_alias(alias("moved")).await.map(drop),
            "DeleteAlias" => typed.delete_alias(alias("removed")).await.map(drop),
            "TagValues" => {
                let request = pb::TagValuesRequest {
                    index: idx,
                    field: t,
                };
                typed.tag_values(request).await.map(drop)
            }
            "Analyze" => {
                let builtin = pb::analyzer_ref::Kind::Builtin("english".to_owned());
                let request = pb::AnalyzeRequest {
                    analyzer: Some(pb::AnalyzerRef {
                        kind: Some(builtin),
                    }),
                    text: b"red shoes".to_vec(),
                };
                typed.analyze(request).await.map(drop)
            }
            "HashSet" => {
                let request = pb::HashSetRequest {
                    key,
                    fields: vec![field("f", "2")],
                };
                typed.hash_set(request).await.map(drop)
            }
            "HashSetMany" => {
                let entry = pb::HashEntry {
                    key,
                    fields: vec![field("f", "2")],
                };
                let request = pb::HashSetManyRequest {
                    entries: vec![entry],
                };
                typed.hash_set_many(request).await.map(drop)
            }
            "HashGet" => {
                let request = pb::HashGetRequest { key, field: t };
                typed.hash_get(request).await.map(drop)
            }
            "HashGetMany" => {
                let request = pb::HashGetManyRequest {
                    key,
                    fields: vec![t],
                };
                typed.hash_get_many(request).await.map(drop)
            }
            "HashGetAll" => typed.hash_get_all(hash).await.map(drop),
            "HashRemove" => {
                let request = pb::HashRemoveRequest {
                    key,
                    fields: vec!["x".to_owned()],
                };
                typed.hash_remove(request).await.map(drop)
            }
            "HashSetIfAbsent" => {
                let request = pb::HashFieldValueRequest {
                    key,
                    field: "absent".to_owned(),
                    value: b"1".to_vec(),
                };
                typed.hash_set_if_absent(request).await.map(drop)
            }
            "HashHas" => typed.hash_has(hash_field).await.map(drop),
            "HashLen" => typed.hash_len(hash).await.map(drop),
            "HashFieldNames" => typed.hash_field_names(hash).await.map(drop),
            "HashFieldValues" => typed.hash_field_values(hash).await.map(drop),
            "HashFieldLen" => typed.hash_field_len(hash_field).await.map(drop),
            "HashIncrement" => {
                let request = pb::HashIncrementRequest {
                    key,
                    field: "n".to_owned(),
                    by: 1,
                };
                typed.hash_increment(request).await.map(drop)
            }
            "HashIncrementFloat" => {
                let request = pb::HashIncrementFloatRequest {
                    key,
                    field: "n".to_owned(),
                    by: 0.5,
                };
                typed.hash_increment_float(request).await.map(drop)
            }
            "HashRandomFields" => {
                let request = pb::HashRandomFieldsRequest {
                    key,
                    ..Default::default()
                };
                typed.hash_random_fields(request).await.map(drop)
            }
            "HashFieldsMatching" => {
                let request = pb::HashFieldsMatchingRequest {
                    key,
                    ..Default::default()
                };
                typed.hash_fields_matching(request).await.map(drop)
            }
            "DeleteKeys" => typed
                .delete_keys(pb::KeysRequest { keys: vec![key] })
                .await
                .map(drop),
            "KeyExists" => typed
                .key_exists(pb::KeysRequest { keys: vec![key] })
                .await
                .map(drop),
            "ListKeys" => {
                let request = pb::ListKeysRequest {
                    pattern: "*".to_owned(),
                };
                typed.list_keys(request).await.map(drop)
            }
            "ExpireKey" => typed.expire_key(expiry(3600)).await.map(drop),
            "ExpireKeyAt" => typed.expire_key_at(expiry(4_000_000_000)).await.map(drop),
            "KeyTtl" => typed.key_ttl(hash).await.map(drop),
            "PersistKey" => typed.persist_key(hash).await.map(drop),
            "Search" => {
                let request = pb::SearchRequest {
                    index: idx,
                    query: "*".to_owned(),
                    ..Default::default()
                };
                typed.search(request).await.map(drop)
            }
            "Aggregate" => {
                let request = pb::AggregateRequest {
                    index: idx,
                    query: "*".to_owned(),
                    ..Default::default()
                };
                typed.aggregate(request).await.map(drop)
            }
            "AggregateCursor" => self.cursor().await.map(drop),
            "CursorRead" => {
                let id = self.cursor().await?;
                let request = pb::CursorReadRequest {
                    index: idx,
                    id,
                    ..Default::default()
                };
                self.typed.cursor_read(request).await.map(drop)
            }
            "CursorDelete" => {
                let id = self.cursor().await?;
                let request = pb::CursorRequest { index: idx, id };
                self.typed.cursor_delete(request).await.map(drop)
            }
            "CursorSweep" => typed
                .cursor_sweep(pb::CursorSweepRequest { index: idx })
                .await
                .map(drop),
            "SuggestAdd" => {
                let request = pb::SuggestAddRequest {
                    dict,
                    text: "helmet".to_owned(),
                    score: 1.0,
                    ..Default::default()
                };
                typed.suggest_add(request).await.map(drop)
            }
            "SuggestGet" => {
                let request = pb::SuggestGetRequest {
                    dict,
                    prefix: "he".to_owned(),
                    ..Default::default()
                };
                typed.suggest_get(request).await.map(drop)
            }
            "SuggestDelete" => {
                let request = pb::SuggestDeleteRequest {
                    dict,
                    text: "help".to_owned(),
                };
                typed.suggest_delete(request).await.map(drop)
            }
            "SuggestLen" => typed
                .suggest_len(pb::SuggestLenRequest { dict })
                .await
                .map(drop),
            other => panic!("{other} is new: say here how to call it, and whether it adds data"),
        }
    }

    /// Whether every partition's master refuses new data, as `ClusterStatus` says it.
    async fn refused(&mut self) -> Vec<bool> {
        let request = pb::ClusterStatusRequest::default();
        let status = self.admin.cluster_status(request).await.unwrap();
        let partitions = status.into_inner().partitions;
        partitions.iter().map(|p| p.writes_refused).collect()
    }
}

/// The refusal of partition `partition`, whose master is `pod`, at [`FULL`]: its code and everything
/// its message must say.
#[track_caller]
fn assert_full(what: &str, partition: u32, pod: &Pod, result: Result<(), Status>) {
    let status = result.expect_err(what);
    assert_eq!(status.code(), Code::ResourceExhausted, "{what}: {status}");
    let log = pod.node.database().log_memory_bytes() as u64;
    let expected = format!(
        "partition {partition} is nearly full and takes no new data: {} bytes of memory in use \
         without the write log, the threshold is {} bytes (45% of the limit of {LIMIT} bytes less \
         the log buffer of {LOG_BUFFER} bytes); delete data or raise the memory limit, it takes \
         data again below {} bytes",
        FULL - log,
        450 * MIB,
        400 * MIB
    );
    assert_eq!(status.message(), expected, "{what}");
}

#[tokio::test]
async fn a_full_partition_refuses_only_calls_that_add_data() {
    let gauge = Gauge::new(ROOM);
    let node = Node::new(database(), "n")
        .with_memory_probe(gauge.clone())
        .with_memory_guard(PERCENT);
    let pod = start(node).await;
    let mut calls = Calls::new(&pod, "k").await;
    calls.seed().await;
    assert_eq!(calls.refused().await, [false]);
    let rpcs = rpcs();
    let known: BTreeSet<&str> = rpcs.iter().copied().collect();
    assert!(ADDS_DATA.iter().all(|name| known.contains(name)));

    gauge.set(FULL);
    assert_eq!(calls.refused().await, [true]);
    let db = pod.node.database();
    for name in ADDS_DATA {
        let before = db.latest_lsn();
        assert_full(name, 0, &pod, calls.run(name).await);
        // Every change is an entry of the log, so nothing changed.
        assert_eq!(db.latest_lsn(), before, "{name}");
    }

    // The deletions last: the calls before them need what they delete.
    let (last, first): (Vec<&str>, Vec<&str>) = rpcs
        .iter()
        .filter(|name| !ADDS_DATA.contains(name))
        .partition(|name| ["Delete", "DeleteKeys"].contains(name));
    for name in first.into_iter().chain(last) {
        let result = calls.run(name).await;
        assert!(result.is_ok(), "{name}: {result:?}");
    }

    // The refused requests were right: they work when there is room.
    gauge.set(ROOM);
    assert_eq!(calls.refused().await, [false]);
    for name in ADDS_DATA {
        let result = calls.run(name).await;
        assert!(result.is_ok(), "{name}: {result:?}");
    }
}

/// Apps create their collections when they start: one that exists already adds nothing, so it
/// succeeds on a full partition as it does otherwise, with one pod and through another one.
#[tokio::test]
async fn a_full_partition_takes_a_repeated_create_collection() {
    let request = |name: &str, kind: pb::FieldType| pb::CreateCollectionRequest {
        name: name.to_owned(),
        schema: vec![pb::FieldDef {
            name: "price".to_owned(),
            r#type: kind as i32,
        }],
    };
    for partitions in [1_usize, 2] {
        let gauges = [Gauge::new(ROOM), Gauge::new(ROOM)];
        let pods = cluster_with(partitions as u32, false, |partition, node| {
            node.with_memory_probe(gauges[partition].clone())
                .with_memory_guard(PERCENT)
        })
        .await;
        let last = &pods[partitions - 1];
        let mut admin = Calls::new(&pods[0], "k").await.admin;
        let numeric = request("app", pb::FieldType::Numeric);
        let reply = admin.create_collection(numeric.clone()).await.unwrap();
        assert!(reply.into_inner().created);

        gauges[partitions - 1].set(FULL);
        let lsns = || pods.iter().map(|p| p.node.database().latest_lsn());
        let before: Vec<u64> = lsns().collect();
        let reply = admin.create_collection(numeric.clone()).await.unwrap();
        assert!(!reply.into_inner().created);
        // With another schema it fails for that reason, and a new one because of the memory.
        let other = admin.create_collection(request("app", pb::FieldType::Text));
        assert_eq!(other.await.unwrap_err().code(), Code::AlreadyExists);
        let new = admin.create_collection(request("new", pb::FieldType::Numeric));
        assert_full("new", partitions as u32 - 1, last, new.await.map(drop));
        assert_eq!(lsns().collect::<Vec<_>>(), before);

        // The full partition has it and another one lost it: only the other one makes it.
        if partitions == 2 {
            let db = pods[0].node.database();
            db.drop_collection("app").unwrap();
            let reply = admin.create_collection(numeric).await.unwrap();
            assert!(reply.into_inner().created && db.collection("app").is_ok());
        }
    }
}

/// With `NONE` acks the caller hears of no error, and the write is dropped.
#[tokio::test]
async fn a_full_partition_drops_a_none_write_silently() {
    let gauge = Gauge::new(ROOM);
    let node = Node::new(database(), "n")
        .with_memory_probe(gauge.clone())
        .with_memory_guard(PERCENT);
    let pod = start(node).await;
    let mut calls = Calls::new(&pod, "k").await;
    calls.seed().await;
    gauge.set(FULL);
    let mut insert = record("c", "dropped");
    insert.acks = Acks::None as i32;
    calls.data.insert(insert).await.unwrap();
    // `NONE` writes are applied in order: once this one is, the insert has been handled.
    let delete = pb::KeyRequest {
        collection: "c".to_owned(),
        key: "k".to_owned(),
        acks: Acks::None as i32,
    };
    calls.data.delete(delete).await.unwrap();
    let c = pod.node.database().collection("c").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while c.exists("k") {
        assert!(Instant::now() < deadline, "the delete was not applied");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(!c.exists("dropped"));
}

/// The guard can close while a batch runs: the messages before stay, the next one is refused.
#[tokio::test]
async fn a_batch_checks_before_each_message() {
    let gauge = Gauge::new(ROOM);
    let node = Node::new(database(), "n")
        .with_memory_probe(gauge.clone())
        .with_memory_guard(PERCENT);
    let pod = start(node).await;
    let mut calls = Calls::new(&pod, "k").await;
    calls.seed().await;
    let message = |key: &str| pb::WriteBatchRequest {
        collection: "c".to_owned(),
        records: vec![pb::BatchRecord {
            key: key.to_owned(),
            fields: vec![field("a", "1")],
            ..Default::default()
        }],
        ..Default::default()
    };
    let (messages, stream) = tokio::sync::mpsc::channel(1);
    messages.send(message("first")).await.unwrap();
    let mut data = calls.data.clone();
    let stream = tokio_stream::wrappers::ReceiverStream::new(stream);
    let batch = tokio::spawn(async move { data.write_batch(stream).await.map(drop) });
    let c = pod.node.database().collection("c").unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !c.exists("first") {
        assert!(Instant::now() < deadline, "the first message is missing");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    gauge.set(FULL);
    messages.send(message("second")).await.unwrap();
    assert_full("the second message", 0, &pod, batch.await.unwrap());
    assert!(c.exists("first") && !c.exists("second"));
}

/// A key of partition `partition` out of two.
fn key_of(partition: u32) -> String {
    (0..)
        .map(|i| format!("k{i}"))
        .find(|key| partition_of(key, 2) == partition)
        .unwrap()
}

#[tokio::test]
async fn the_refusal_survives_a_forward() {
    let gauges = [Gauge::new(ROOM), Gauge::new(ROOM)];
    let pods = cluster_with(2, false, |partition, node| {
        node.with_memory_probe(gauges[partition].clone())
            .with_memory_guard(PERCENT)
    })
    .await;
    let mut there = Calls::new(&pods[0], &key_of(1)).await;
    there.seed().await;
    let mut here = Calls::new(&pods[0], &key_of(0)).await;
    let mut owner = Calls::new(&pods[1], &key_of(1)).await;
    // Partition 1 is full; the calls go through the pod of partition 0.
    gauges[1].set(FULL);
    assert_eq!(there.refused().await, [false, true]);

    let everywhere = [
        "CreateCollection",
        "CreateIndex",
        "AlterIndex",
        "SetSynonymGroup",
    ];
    let lsns = || [0, 1].map(|p: usize| pods[p].node.database().latest_lsn());
    for name in ADDS_DATA {
        let (before, reads) = (lsns(), gauges[1].reads());
        assert_full(name, 1, &pods[1], there.run(name).await);
        // Neither partition has a part of it.
        assert_eq!(lsns(), before, "{name}");
        // The full pod was asked once: the pod that forwards does not try again.
        assert_eq!(gauges[1].reads(), reads + 1, "{name}");
        // The full pod answers its own clients itself.
        assert_full(name, 1, &pods[1], owner.run(name).await);
        // Partition 0 still takes keys of its own.
        if !everywhere.contains(&name) {
            let result = here.run(name).await;
            assert!(result.is_ok(), "{name}: {result:?}");
        }
    }
    // What adds nothing goes through to the full partition.
    for name in [
        "Get",
        "HashGet",
        "Search",
        "SuggestGet",
        "RemoveFields",
        "HashRemove",
        "Expire",
        "ExpireKey",
        "UpdateAlias",
        "SuggestDelete",
        "DropIndex",
        "DropCollection",
        "Delete",
        "DeleteKeys",
    ] {
        let result = there.run(name).await;
        assert!(result.is_ok(), "{name}: {result:?}");
    }
    gauges[1].set(ROOM);
    for name in ADDS_DATA {
        let result = there.run(name).await;
        assert!(result.is_ok(), "{name}: {result:?}");
    }
}

/// One full partition fails the whole write of many hashes; what the other one wrote stays.
#[tokio::test]
async fn hash_set_many_fails_on_a_full_partition_and_keeps_the_rest() {
    let gauges = [Gauge::new(ROOM), Gauge::new(FULL)];
    let pods = cluster_with(2, false, |partition, node| {
        node.with_memory_probe(gauges[partition].clone())
            .with_memory_guard(PERCENT)
    })
    .await;
    let keys = [key_of(0), key_of(1)];
    let entries = keys.iter().map(|key| pb::HashEntry {
        key: key.clone(),
        fields: vec![field("f", "1")],
    });
    let request = pb::HashSetManyRequest {
        entries: entries.collect(),
    };
    let result = support::typed(&pods[0]).await.hash_set_many(request).await;
    assert_full("HashSetMany", 1, &pods[1], result.map(drop));
    let stored = [
        support::typed_seed::hash_get(&pods[0], &keys[0], "f").await,
        support::typed_seed::hash_get(&pods[0], &keys[1], "f").await,
    ];
    assert_eq!(stored, [Some(b"1".to_vec()), None]);
}

/// Ten MiB for each record of the collection `c` of a node, and the memory its log takes.
#[derive(Clone, Debug, Default)]
struct PerRecord(Arc<OnceLock<Weak<Node>>>);

impl MemoryProbe for PerRecord {
    fn usage(&self) -> MemoryUsage {
        let node = self.0.get().and_then(Weak::upgrade);
        let (records, log) = node.map_or((0, 0), |node| {
            let db = node.database();
            let records = db.collection("c").map_or(0, |c| c.len());
            (records as u64, db.log_memory_bytes() as u64)
        });
        MemoryUsage {
            live_bytes: 1 + log + 10 * MIB * records,
            process_bytes: 1,
            limit_bytes: LIMIT,
        }
    }
}

#[tokio::test]
async fn writes_resume_with_room() {
    let probe = PerRecord::default();
    let node = Node::new(database(), "n")
        .with_memory_probe(probe.clone())
        .with_memory_guard(PERCENT);
    let pod = start(node).await;
    probe.0.set(Arc::downgrade(&pod.node)).unwrap();
    let mut calls = Calls::new(&pod, "k0").await;
    let request = pb::CreateCollectionRequest {
        name: "c".to_owned(),
        ..Default::default()
    };
    calls.admin.create_collection(request).await.unwrap();
    let c = pod.node.database().collection("c").unwrap();

    // Closed above 450 MiB: 45 records are one byte more.
    let mut stored = 0;
    let refusal = loop {
        match calls.data.insert(record("c", &format!("k{stored}"))).await {
            Ok(_) => stored += 1,
            Err(status) => break status,
        }
    };
    assert_eq!(refusal.code(), Code::ResourceExhausted);
    assert_eq!((stored, c.len()), (45, 45));

    let delete = |key: String| pb::KeyRequest {
        collection: "c".to_owned(),
        key,
        ..Default::default()
    };
    // Below the upper mark but not below the lower one (400 MiB), so still closed: 40
    // records are one byte more.
    for i in 1..=5 {
        calls.data.delete(delete(format!("k{i}"))).await.unwrap();
    }
    let refused = calls.data.insert(record("c", "more")).await.unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert_eq!(calls.refused().await, [true]);
    // One less opens it, and it stays open up to the upper mark.
    calls.data.delete(delete("k6".to_owned())).await.unwrap();
    for i in 0..6 {
        let insert = record("c", &format!("more{i}"));
        calls.data.insert(insert).await.unwrap();
    }
    let refused = calls.data.insert(record("c", "more6")).await.unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert_eq!(calls.refused().await, [true]);

    // Records that expire make room as well; setting their expiry works on a full partition.
    for i in 10..20 {
        let request = pb::ExpireRequest {
            collection: "c".to_owned(),
            key: format!("k{i}"),
            ttl_ms: 50,
            ..Default::default()
        };
        assert!(calls.data.expire(request).await.unwrap().into_inner().found);
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while let Err(status) = calls.data.insert(record("c", "again")).await {
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert!(Instant::now() < deadline, "still {} records", c.len());
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(c.len() <= 40, "{}", c.len());
    assert_eq!(calls.refused().await, [false]);
}

/// What the node says about its partition.
async fn view(pod: &Pod) -> pb::PartitionStatus {
    let channel = Channel::from_shared(format!("http://{}", pod.grpc)).unwrap();
    partition(&channel.connect().await.unwrap()).await
}

/// `ClusterStatus` names the very number of bytes at which the guard closes.
#[tokio::test]
async fn the_status_tells_the_threshold() {
    let gauge = Gauge::new(ROOM);
    let node = Node::new(database(), "n")
        .with_memory_probe(gauge.clone())
        .with_memory_guard(PERCENT);
    let pod = start(node).await;
    let mut calls = Calls::new(&pod, "k").await;
    calls.seed().await;
    let status = view(&pod).await;
    let threshold = status.memory_guard_bytes;
    assert_eq!(threshold, 450 * MIB);
    // There is no slot table, and nothing was deleted.
    assert_eq!((status.slots, status.cleaning), (5040, false));

    let log = || pod.node.database().log_memory_bytes() as u64;
    gauge.set(threshold + log());
    calls.data.insert(record("c", "at")).await.unwrap();
    gauge.set(threshold + log() + 1);
    let refused = calls.data.insert(record("c", "above")).await.unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted);
    let status = view(&pod).await;
    let data = status.memory_used_bytes - status.memory_log_bytes;
    assert_eq!(
        (data, status.memory_guard_bytes),
        (threshold + 1, threshold)
    );

    let off = Node::new(database(), "off")
        .with_memory_probe(gauge.clone())
        .with_memory_guard(0);
    assert_eq!(view(&start(off).await).await.memory_guard_bytes, 0);
    let unlimited = Node::new(database(), "unlimited")
        .with_memory_probe(MemoryUsage {
            live_bytes: FULL,
            process_bytes: FULL,
            limit_bytes: 0,
        })
        .with_memory_guard(PERCENT);
    assert_eq!(view(&start(unlimited).await).await.memory_guard_bytes, 0);
    // Only the master refuses data, so a replica's own view does not name a threshold.
    let replica = Node::replica(database(), "replica", pod.grpc.to_string())
        .with_memory_probe(gauge)
        .with_memory_guard(PERCENT);
    assert_eq!(view(&start(replica).await).await.memory_guard_bytes, 0);
}

/// A process whose threads keep a part of what is in use.
#[derive(Debug)]
struct Keeps(MemoryUsage, u64);

impl MemoryProbe for Keeps {
    fn usage(&self) -> MemoryUsage {
        self.0
    }

    fn cached_bytes(&self) -> u64 {
        self.1
    }
}

/// What threads keep counts for the guard, and the status of the master tells it apart.
#[tokio::test]
async fn the_status_tells_what_threads_keep() {
    let usage = MemoryUsage {
        live_bytes: FULL,
        process_bytes: FULL,
        limit_bytes: LIMIT,
    };
    for kept in [0, FULL / 2] {
        let node = Node::new(database(), "node")
            .with_memory_probe(Keeps(usage, kept))
            .with_memory_guard(PERCENT);
        let status = view(&start(node).await).await;
        assert_eq!(status.memory_used_bytes, FULL);
        assert_eq!(status.memory_cached_bytes, kept);
        assert!(status.writes_refused);
    }
    // Never more than there is data.
    let node = Node::new(database(), "node").with_memory_probe(Keeps(usage, 2 * FULL));
    let status = view(&start(node).await).await;
    let data = status.memory_used_bytes - status.memory_log_bytes;
    assert_eq!(status.memory_cached_bytes, data);
    // A replica's own view has nothing of the master's memory.
    let replica = Node::replica(database(), "replica", "127.0.0.1:1".to_owned())
        .with_memory_probe(Keeps(usage, FULL / 2));
    assert_eq!(view(&start(replica).await).await.memory_cached_bytes, 0);
}

/// Waits until `done`, for at most 20 s.
async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn a_replica_never_refuses_the_log() {
    let master = start(Node::new(database(), "master")).await;
    let mut calls = Calls::new(&master, "k").await;
    calls.seed().await;
    let replica = Node::replica(database(), "replica", master.grpc.to_string())
        .with_memory_probe(Gauge::new(FULL))
        .with_memory_guard(PERCENT);
    let replica = start(replica).await;
    tokio::spawn(follow_master(Arc::clone(&replica.node)));
    // The full sync.
    wait_until("the replica is in sync", || replica.node.is_synced()).await;
    // The log: every kind of write that adds data.
    for name in ADDS_DATA {
        calls.run(name).await.unwrap();
    }
    calls.data.insert(record("c", "last")).await.unwrap();
    let last = master.node.database().latest_lsn();
    wait_until("the replica has the log", || {
        replica.node.applied_lsn() == last
    })
    .await;
    let c = replica.node.database().collection("c").unwrap();
    assert!(c.exists("last"));
    // It refuses the writes of a client as a replica, not as a full one, and its view does not
    // say what the master does.
    let mut direct = Calls::new(&replica, "k").await;
    let refused = direct.run("Insert").await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert_eq!(direct.refused().await, [false]);
}

/// A replica that is promoted judges by its own memory.
#[tokio::test]
async fn a_new_master_judges_by_its_own_memory() {
    let gauge = Gauge::new(FULL);
    let node = Node::elected(database(), "pod")
        .with_memory_probe(gauge.clone())
        .with_memory_guard(PERCENT);
    let pod = start(node).await;
    let timing = ElectionConfig {
        lease_duration: Duration::from_millis(800),
        renew_interval: Duration::from_millis(100),
        orphan_restore_after: Duration::from_secs(3600),
    };
    let holder = Holder::new("pod", pod.grpc.to_string());
    let elector = MemoryElector::new(timing.lease_duration);
    tokio::spawn(run_election(Arc::clone(&pod.node), elector, holder, timing));
    wait_until("the pod leads", || pod.node.is_master()).await;
    let mut calls = Calls::new(&pod, "k").await;
    assert_full("CreateIndex", 0, &pod, calls.run("CreateIndex").await);
    gauge.set(ROOM);
    calls.run("CreateIndex").await.unwrap();
}

/// The real server, killed when the test ends.
struct Server {
    child: Child,
    addr: String,
    /// What it wrote to stderr until it listened.
    log: String,
}

/// What Linux says about a server that this test started. In a sandbox, `/proc` can belong to a PID
/// namespace around that of the test and list the process under another number: the last one
/// after `NSpid` is the one that the test knows.
fn status_of(id: u32) -> Option<String> {
    let is_it = |status: &String| {
        let field = |name: &str| status.lines().find_map(|line| line.strip_prefix(name));
        let inner = field("NSpid:").and_then(|ids| ids.split_whitespace().last());
        field("Name:").is_some_and(|name| name.trim() == "rations-server")
            && inner == Some(id.to_string().as_str())
    };
    let read = |folder: std::path::PathBuf| std::fs::read_to_string(folder.join("status")).ok();
    read(format!("/proc/{id}").into())
        .filter(is_it)
        .or_else(|| {
            let all = std::fs::read_dir("/proc").ok()?;
            all.flatten()
                .filter_map(|entry| read(entry.path()))
                .find(is_it)
        })
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Server {
    /// Starts one with a number of shards: what a server needs in memory hangs on it, and the
    /// default follows the cores of the machine.
    fn start(shards: u8, args: &[String]) -> Server {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rations-server"));
        command.env_remove("_RJEM_MALLOC_CONF");
        Self::spawn(command, shards, args)
    }

    /// Starts one whose threads keep no freed memory for their next allocations, for a test that
    /// compares bytes: what they keep counts as allocated, and how much that is hangs on how many
    /// threads happened to serve the calls.
    fn start_counted(shards: u8, args: &[String]) -> Server {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rations-server"));
        command.env("_RJEM_MALLOC_CONF", "tcache:false");
        Self::spawn(command, shards, args)
    }

    fn spawn(mut command: Command, shards: u8, args: &[String]) -> Server {
        let mut child = command
            .args(["--listen", "127.0.0.1:0", "--shards", &shards.to_string()])
            .env("TOKIO_WORKER_THREADS", "4")
            .args(args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn rations-server");
        let mut lines = BufReader::new(child.stderr.take().expect("stderr is piped")).lines();
        let mut log = String::new();
        // The pipe closes if the server exits, so this ends.
        let addr = loop {
            let line = lines
                .next()
                .unwrap_or_else(|| panic!("the server did not start:\n{log}"))
                .expect("read stderr");
            log.push_str(&line);
            log.push('\n');
            if let Some((_, addr)) = line.split_once("listening on ") {
                break addr.trim().to_owned();
            }
        };
        // Reads to the end, so the server never writes to a closed pipe.
        std::thread::spawn(move || lines.map_while(Result::ok).for_each(drop));
        Server { child, addr, log }
    }

    async fn channel(&self) -> Channel {
        Channel::from_shared(format!("http://{}", self.addr))
            .unwrap()
            .connect()
            .await
            .expect("connect")
    }

    /// The most resident memory the process ever had, in bytes, as the released build would have
    /// it: the pages of the program file, which are part of it, are three times as many in an
    /// unoptimised build, and count here as what the released one has.
    fn peak(&self) -> u64 {
        const RELEASED: u64 = 8 * MIB;
        let status = status_of(self.child.id()).expect("the process runs");
        let bytes = |name: &str| {
            let kib = status
                .lines()
                .find_map(|line| line.strip_prefix(name)?.trim().strip_suffix(" kB"))
                .unwrap_or_else(|| panic!("no {name}"));
            kib.trim().parse::<u64>().unwrap() * 1024
        };
        bytes("VmHWM:") - bytes("RssFile:").saturating_sub(RELEASED)
    }

    /// Stops it as Kubernetes does, and waits: it writes its last snapshot first.
    async fn stop(mut self) {
        let pid = self.child.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status();
        assert!(sent.expect("run kill").success());
        let deadline = Instant::now() + Duration::from_secs(30);
        while self.child.try_wait().expect("wait").is_none() {
            assert!(Instant::now() < deadline, "the server does not stop");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// A directory for snapshots, removed at the end.
struct SnapshotDir(PathBuf);

impl Drop for SnapshotDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Record `i` of the collection `c`: eight fields, four of them indexed. The values differ from
/// record to record, because a shard stores equal ones once.
fn distinct(i: u64) -> pb::BatchRecord {
    let mix = i.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    pb::BatchRecord {
        key: format!("key{i}"),
        fields: vec![
            field("color", ["red", "green", "blue"][(mix % 3) as usize]),
            field("brand", &format!("brand{}", mix % 5000)),
            field("price", &(mix % 100_000).to_string()),
            field("stock", &(mix % 1000).to_string()),
            field("name", &format!("item {i} {mix:x}")),
            field("sku", &format!("sku-{i}")),
            field("city", &format!("city{}", mix % 800)),
            field("note", &format!("{:x}", mix >> 40)),
        ],
        ..Default::default()
    }
}

/// The words in a [`long_text`] record: about 2 kB.
const LONG_WORDS: u64 = 200;

/// Record `i` of the collection `c` with a long text in an indexed field.
fn long_text(i: u64) -> pb::BatchRecord {
    let words = (0..LONG_WORDS).map(|n| {
        let mix = (i * LONG_WORDS + n).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        format!("word{}", (mix >> 32) % 20_000)
    });
    pb::BatchRecord {
        key: format!("key{i}"),
        fields: vec![field("brand", &words.collect::<Vec<_>>().join(" "))],
        ..Default::default()
    }
}

/// Creates the collection `c` for [`distinct`] and [`long_text`] records.
async fn create(channel: &Channel) {
    let text = pb::FieldType::Text;
    let numeric = pb::FieldType::Numeric;
    let schema = [
        ("color", text),
        ("brand", text),
        ("price", numeric),
        ("stock", numeric),
    ];
    let request = pb::CreateCollectionRequest {
        name: "c".to_owned(),
        schema: schema
            .map(|(name, kind)| pb::FieldDef {
                name: name.to_owned(),
                r#type: kind as i32,
            })
            .to_vec(),
    };
    let mut admin = AdminClient::new(channel.clone());
    admin.create_collection(request).await.unwrap();
}

/// Writes new records from four writers until every one of them is refused.
async fn fill(channel: &Channel, record: fn(u64) -> pb::BatchRecord) {
    let next = Arc::new(AtomicU64::new(0));
    let writers: Vec<_> = (0..4)
        .map(|_| {
            let (mut data, next) = (DataClient::new(channel.clone()), Arc::clone(&next));
            tokio::spawn(async move {
                loop {
                    let first = next.fetch_add(500, Ordering::Relaxed);
                    let message = pb::WriteBatchRequest {
                        collection: "c".to_owned(),
                        records: (first..first + 500).map(record).collect(),
                        ..Default::default()
                    };
                    if let Err(status) = data.write_batch(tokio_stream::iter([message])).await {
                        return status;
                    }
                }
            })
        })
        .collect();
    for writer in writers {
        let status = writer.await.unwrap();
        assert_eq!(status.code(), Code::ResourceExhausted, "{status}");
    }
}

/// Writes the same `records` until the log is full of them: it takes about `buffer` bytes and grows
/// no more. The data stays as large as one round of them.
async fn fill_log(channel: &Channel, buffer: u64, records: Vec<pb::BatchRecord>) {
    let mut data = DataClient::new(channel.clone());
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut before = 0;
    loop {
        let message = pb::WriteBatchRequest {
            collection: "c".to_owned(),
            records: records.clone(),
            ..Default::default()
        };
        let messages = tokio_stream::iter(std::iter::repeat_n(message, 20));
        data.write_batch(messages).await.unwrap();
        let status = partition(channel).await;
        let log = status.memory_log_bytes;
        assert!(log <= buffer, "the log takes {log} of {buffer} bytes");
        if log >= buffer / 100 * 95 && log <= before {
            return;
        }
        before = log;
        assert!(
            Instant::now() < deadline,
            "the log holds {log} bytes: {status:?}"
        );
    }
}

async fn partition(channel: &Channel) -> pb::PartitionStatus {
    let request = pb::ClusterStatusRequest::default();
    let mut admin = AdminClient::new(channel.clone());
    let status = admin.cluster_status(request).await.unwrap().into_inner();
    status.partitions.into_iter().next().expect("a partition")
}

/// Concurrent overwrites exercise the server's allocation caches with a fixed set of keys.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_threads_keep_is_bounded() {
    use std::sync::atomic::AtomicBool;

    const LIMIT: u64 = 256 * MIB;
    const CACHE_BOUND: u64 = 2 * MIB;
    const RECORDS: u64 = 256;
    const WRITERS: u64 = 128;
    const SAMPLES: usize = 30;
    let server = Server::start(8, &[format!("--memory-limit-bytes={LIMIT}")]);
    let channel = server.channel().await;
    create(&channel).await;
    let request = pb::WriteBatchRequest {
        collection: "c".to_owned(),
        records: (0..RECORDS).map(distinct).collect(),
        acks: Acks::Leader as i32,
    };

    let mut writers = tokio::task::JoinSet::new();
    let written = Arc::new(AtomicU64::new(0));
    let done = Arc::new(AtomicBool::new(false));
    let mut previous_used = partition(&channel).await.memory_used_bytes;
    let started = Instant::now();
    for _ in 0..WRITERS {
        let mut client = DataClient::new(channel.clone());
        let (request, written, done) = (request.clone(), Arc::clone(&written), Arc::clone(&done));
        writers.spawn(async move {
            while !done.load(Ordering::Relaxed) {
                let reply = client
                    .write_batch(tokio_stream::iter([request.clone()]))
                    .await
                    .unwrap()
                    .into_inner();
                assert_eq!(reply.written, RECORDS, "{:?}", reply.rejected.first());
                assert!(reply.rejected.is_empty());
                written.fetch_add(reply.written, Ordering::Relaxed);
            }
        });
    }

    let mut peak = 0;
    let mut cache_readings = BTreeSet::new();
    let mut previous_written = 0;
    for sample in 1..=SAMPLES {
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                // The probe can reuse a reading for up to a second under contention.
                tokio::time::sleep(Duration::from_millis(100)).await;
                let status = partition(&channel).await;
                peak = peak.max(status.memory_cached_bytes);
                assert_eq!(status.memory_limit_bytes, LIMIT);
                assert_eq!(status.memory_guard_bytes, 48 * MIB);
                assert!(!status.writes_refused);
                assert!(
                    status.memory_used_bytes > 0,
                    "missing jemalloc allocation statistics"
                );
                if status.memory_cached_bytes == 0 {
                    // A growing log can use up the last allocator reading and clamp the cache
                    // size to zero. Wait for a reading that can report the cache size.
                    assert_eq!(
                        status.memory_log_bytes, status.memory_used_bytes,
                        "missing jemalloc cache statistics"
                    );
                    continue;
                }

                // The log can change the cache number without an allocator refresh. Use the
                // allocator's total and require successful writes between accepted readings.
                let current = written.load(Ordering::Relaxed);
                if status.memory_used_bytes != previous_used && current > previous_written {
                    previous_used = status.memory_used_bytes;
                    previous_written = current;
                    cache_readings.insert(status.memory_cached_bytes);
                    break;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("sample {sample}: no fresh cache reading with write progress"));
    }
    done.store(true, Ordering::Relaxed);
    while let Some(writer) = writers.join_next().await {
        writer.unwrap();
    }
    let written = written.load(Ordering::Relaxed);
    println!(
        "peak {peak} bytes, {written} writes, {:.0} records/s",
        written as f64 / started.elapsed().as_secs_f64()
    );
    assert!(written >= WRITERS * RECORDS);
    assert!(cache_readings.len() > 1, "cache statistics never changed");
    assert!(peak < CACHE_BOUND, "thread caches peaked at {peak} bytes");
}

/// The log of the real server fills up and stays full, whatever is deleted. It must neither close
/// the guard nor keep it closed, and the engine's count of it must be what the allocator gave out.
#[tokio::test]
async fn a_full_log_neither_closes_the_guard_nor_keeps_it_closed() {
    const LIMIT: u64 = 64 * MIB;
    // The default size: a quarter of the limit.
    const LOG: u64 = 16 * MIB;
    let server = Server::start_counted(8, &[format!("--memory-limit-bytes={LIMIT}")]);
    let on = "is on: a master refuses new data above 12582912 bytes";
    assert!(server.log.contains(on), "{}", server.log);
    let channel = server.channel().await;
    create(&channel).await;
    // One round, so that the records are there before and after.
    let records: Vec<_> = (0..500).map(distinct).collect();
    let mut data = DataClient::new(channel.clone());
    let once = pb::WriteBatchRequest {
        collection: "c".to_owned(),
        records: records.clone(),
        ..Default::default()
    };
    data.write_batch(tokio_stream::iter([once])).await.unwrap();
    // The status may be 50 ms old.
    let settle = || tokio::time::sleep(Duration::from_millis(100));
    settle().await;
    let empty = partition(&channel).await;

    fill_log(&channel, LOG, records).await;
    settle().await;
    let full = partition(&channel).await;
    // Counted as the data is, the log would close the guard.
    assert!(full.memory_used_bytes > 12_582_912, "{full:?}");
    assert!(!full.writes_refused, "{full:?}");
    let counted = full.memory_log_bytes - empty.memory_log_bytes;
    let allocated = full.memory_used_bytes - empty.memory_used_bytes;
    assert!(
        allocated.abs_diff(counted) < counted / 10,
        "counted {counted}, allocated {allocated}"
    );

    fill(&channel, distinct).await;
    assert!(partition(&channel).await.writes_refused);
    let request = pb::DropCollectionRequest {
        name: "c".to_owned(),
    };
    let mut admin = AdminClient::new(channel.clone());
    admin.drop_collection(request).await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    let open = loop {
        let now = partition(&channel).await;
        if !now.writes_refused {
            break now;
        }
        assert!(Instant::now() < deadline, "still closed: {now:?}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(open.memory_log_bytes >= LOG / 100 * 95, "{open:?}");
    create(&channel).await;
}

/// The allocator adds the most to the shortest entries: a log full of them takes its buffer's size
/// from it too, and no more.
#[tokio::test]
async fn a_full_log_of_short_entries_takes_the_size_of_its_buffer() {
    const LOG: u64 = 16 * MIB;
    let server = Server::start_counted(8, &[format!("--log-buffer-bytes={LOG}")]);
    let channel = server.channel().await;
    create(&channel).await;
    // The status may be 50 ms old.
    let settle = || tokio::time::sleep(Duration::from_millis(100));
    settle().await;
    let empty = partition(&channel).await;
    let record = pb::BatchRecord {
        key: "k".to_owned(),
        ..Default::default()
    };
    fill_log(&channel, LOG, vec![record; 5000]).await;
    settle().await;
    let full = partition(&channel).await;
    let allocated = full.memory_used_bytes - empty.memory_used_bytes;
    assert!(allocated.abs_diff(LOG) < LOG / 10, "{allocated} of {LOG}");
}

/// A log buffer that leaves nothing of the limit turns the guard off, and the server says so.
#[tokio::test]
async fn a_log_as_large_as_the_limit_turns_the_guard_off_with_a_warning() {
    let server = Server::start(
        8,
        &[
            format!("--memory-limit-bytes={}", 32 * MIB),
            format!("--log-buffer-bytes={}", 32 * MIB),
        ],
    );
    let off = "warning: the memory guard is off, because the log buffer of 33554432 bytes";
    assert!(server.log.contains(off), "{}", server.log);
    let channel = server.channel().await;
    create(&channel).await;
    assert!(!partition(&channel).await.writes_refused);
}

/// A master with a full log, filled until it refuses new data, restarts from its snapshot, and
/// sends all its data to two empty replicas at once, and no process passes the limit meanwhile.
async fn restart_and_full_sync(shards: u8, record: fn(u64) -> pb::BatchRecord) {
    const LIMIT: u64 = 256 << 20;
    if !cfg!(target_os = "linux") {
        // Only Linux says how much memory a process had at most.
        return;
    }
    let dir = format!("rations-memory-guard-{}-{shards}", std::process::id());
    let dir = SnapshotDir(std::env::temp_dir().join(dir));
    std::fs::create_dir_all(&dir.0).unwrap();
    // The threshold and the size of the log are the defaults.
    let args = vec![format!("--memory-limit-bytes={LIMIT}")];
    let master_args = [
        args.clone(),
        vec![
            format!("--snapshot-dir={}", dir.0.display()),
            "--snapshot-interval-secs=0".to_owned(),
        ],
    ]
    .concat();
    let master = Server::start(shards, &master_args);
    assert!(
        master.log.contains("the memory guard is on"),
        "{}",
        master.log
    );

    let channel = master.channel().await;
    create(&channel).await;
    // The log is full, as after some time of use: overwrites of one large record do it fast.
    let mut large = distinct(0);
    large.fields = vec![field("note", &"x".repeat(LOG_FILL_BYTES))];
    fill_log(&channel, LIMIT / 4, vec![large]).await;
    fill(&channel, record).await;
    let count = pb::CountRequest {
        collection: "c".to_owned(),
        ..Default::default()
    };
    let mut data = DataClient::new(channel);
    let records = data.count(count.clone()).await.unwrap().into_inner().count;
    assert!(master.peak() < LIMIT, "filled: {}", master.peak());
    master.stop().await;

    let master = Server::start(shards, &master_args);
    let restarted = master.peak();
    assert!(restarted < LIMIT, "restarted: {restarted}");
    let mut data = DataClient::new(master.channel().await);
    let restored = data.count(count).await.unwrap().into_inner().count;
    assert_eq!(restored, records);

    let replicas = ["r1", "r2"].map(|name| {
        let own = vec![
            format!("--node-name={name}"),
            format!("--replica-of={}", master.addr),
        ];
        Server::start(shards, &[args.clone(), own].concat())
    });
    let mut admin = AdminClient::new(master.channel().await);
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let request = pb::ClusterStatusRequest::default();
        let status = admin.cluster_status(request).await.unwrap().into_inner();
        let partition = &status.partitions[0];
        let done = |r: &pb::ReplicaStatus| r.in_sync && r.lsn == partition.master_lsn;
        if partition.replicas.len() == 2 && partition.replicas.iter().all(done) {
            break;
        }
        assert!(Instant::now() < deadline, "no full sync: {status:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for (what, server) in [
        ("master", &master),
        ("r1", &replicas[0]),
        ("r2", &replicas[1]),
    ] {
        let peak = server.peak();
        println!("{what}: {records} records, restarted {restarted}, peak {peak} of {LIMIT}");
        assert!(peak < LIMIT, "{what} after the full syncs: {peak}");
    }
}

#[tokio::test]
async fn the_default_threshold_leaves_room_to_restart() {
    restart_and_full_sync(8, distinct).await;
}

/// Two shards are what a server picks by itself on one CPU: each holds half of the data, and a full
/// sync has a whole one in memory beside it. Long text is the largest there.
#[tokio::test]
async fn the_default_threshold_leaves_room_to_restart_with_two_shards() {
    restart_and_full_sync(2, long_text).await;
}

/// The one index of a partition that is as full as the guard lets it be is altered. Every pod has two
/// copies of it meanwhile, stays below its limit, and gives the memory back.
#[tokio::test]
async fn the_default_threshold_leaves_room_to_alter_an_index() {
    const LIMIT: u64 = 256 << 20;
    if !cfg!(target_os = "linux") {
        // Only Linux says how much memory a process had at most.
        return;
    }
    let args = vec![format!("--memory-limit-bytes={LIMIT}")];
    let master = Server::start(8, &args);
    let own = vec![
        "--node-name=r1".to_owned(),
        format!("--replica-of={}", master.addr),
    ];
    let replica = Server::start(8, &[args, own].concat());
    let channel = master.channel().await;
    let mut typed = RationsClient::new(channel.clone());
    let index = support::typed_seed::IndexSpec {
        name: "c",
        prefixes: &["key"],
        fields: vec![tag("color"), text("brand"), numeric_sortable("price")],
    };
    typed.create_index(index.request()).await.unwrap();
    let mut large = distinct(0);
    large.fields = vec![field("note", &"x".repeat(LOG_FILL_BYTES))];
    fill_log(&channel, LIMIT / 4, vec![large]).await;
    fill(&channel, distinct).await;
    // A full partition refuses the alter: so few records go that it is as full as it can be for one.
    let mut deleted = 0;
    while partition(&channel).await.writes_refused {
        for _ in 0..500 {
            delete(&channel, deleted).await;
            deleted += 1;
        }
    }
    let in_sync = async || {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let status = partition(&channel).await;
            let done = |r: &pb::ReplicaStatus| r.in_sync && r.lsn == status.master_lsn;
            if status.replicas.len() == 1 && status.replicas.iter().all(done) {
                return status;
            }
            assert!(Instant::now() < deadline, "not in sync: {status:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let before = in_sync().await;
    let request = pb::AlterIndexRequest {
        name: "c".into(),
        add_fields: vec![tag("city"), numeric_sortable("stock")],
    };
    typed.alter_index(request).await.unwrap();
    in_sync().await;
    for (what, server) in [("master", &master), ("replica", &replica)] {
        let peak = server.peak();
        println!(
            "{what}: peak {peak} of {LIMIT}, data before {}",
            before.memory_used_bytes - before.memory_log_bytes
        );
        assert!(peak < LIMIT, "{what} after the alter: {peak}");
    }
    // One copy is left, with two fields more.
    let data = |status: &pb::PartitionStatus| status.memory_used_bytes - status.memory_log_bytes;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let after = partition(&channel).await;
        if data(&after) < data(&before) * 3 / 2 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{} then {}",
            data(&before),
            data(&after)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ------------------------------------------------------------------ unused memory is freed

/// Memory as the tables take it: three quarters of what a record takes stays until its place is
/// freed. 1 MiB is ten records, so the guard closes above 4500 of them and opens below 4000.
#[derive(Clone, Debug, Default)]
struct Tables(Arc<OnceLock<Weak<Node>>>);

impl MemoryProbe for Tables {
    fn usage(&self) -> MemoryUsage {
        let node = self.0.get().and_then(Weak::upgrade);
        let items = node.and_then(|node| node.database().collection("c").ok());
        let quarters = items.map_or(0, |c| 3 * support::places(&c) + c.len() as u64);
        MemoryUsage {
            live_bytes: 1 + quarters * MIB / 40,
            process_bytes: 1,
            limit_bytes: LIMIT,
        }
    }
}

const NUMBERS: [&str; 8] = ["n0", "n1", "n2", "n3", "n4", "n5", "n6", "n7"];

/// Creates the collection `c` for [`numbers`] records.
async fn create_numbers(channel: &Channel) {
    let field = |name: &str| pb::FieldDef {
        name: name.to_owned(),
        r#type: pb::FieldType::Numeric as i32,
    };
    let request = pb::CreateCollectionRequest {
        name: "c".to_owned(),
        schema: NUMBERS.map(field).to_vec(),
    };
    let mut admin = AdminClient::new(channel.clone());
    admin.create_collection(request).await.unwrap();
}

/// Record `i` of the collection `c`: numbers that no other record has, so that most of what it
/// takes is its place in the tables.
fn numbers(i: u64) -> pb::BatchRecord {
    let number = |name: &str| field(name, &i.to_string());
    pb::BatchRecord {
        key: format!("key{i}"),
        fields: NUMBERS.map(number).to_vec(),
        ..Default::default()
    }
}

/// A `WriteBatch` of the records from `from` on.
async fn write(channel: &Channel, from: u64, count: u64) -> Result<(), Status> {
    let message = pb::WriteBatchRequest {
        collection: "c".to_owned(),
        records: (from..from + count).map(numbers).collect(),
        ..Default::default()
    };
    let mut data = DataClient::new(channel.clone());
    data.write_batch(tokio_stream::iter([message])).await?;
    Ok(())
}

async fn delete(channel: &Channel, i: u64) {
    let request = pb::KeyRequest {
        collection: "c".to_owned(),
        key: format!("key{i}"),
        ..Default::default()
    };
    let mut data = DataClient::new(channel.clone());
    data.delete(request).await.unwrap();
}

/// Writes one record again and again until it is taken.
async fn taken(channel: &Channel) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while let Err(status) = write(channel, 9_000_000, 1).await {
        assert_eq!(status.code(), Code::ResourceExhausted, "{status}");
        assert!(Instant::now() < deadline, "still closed: {status}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The real server, closed by a fixed 35,000 records. `remove` takes records away in two steps: after the
/// first one too few are gone for a rebuild, so that shows what records leave behind, and how much
/// the server would use after the second one without a rebuild.
///
/// It always holds the same number of records: a full table doubles, so what deleted records leave
/// behind depends on how far the tables are from that, and not only on when the guard closes.
async fn opens_after(remove: impl AsyncFn(&Channel, Vec<u64>)) {
    // 20% of what the limit leaves beside the log buffer.
    const REOPEN: u64 = 198 * MIB / 10;
    const FIRST: u64 = 16;
    // Room for more than a rebuild has to free: a shard may keep up to a fifth of unused places.
    const BOTH: u64 = 40;
    // The key table of each of the 8 shards holds about 3500 records before the last batch and
    // 4375 after it, give or take 65: either side of the 3584 at which it doubles.
    const OPEN: u64 = 28_000;
    const LAST: u64 = 7000;
    let limit = 132 * MIB;
    let server = Server::start_counted(8, &[format!("--memory-limit-bytes={limit}")]);
    let channel = server.channel().await;
    create_numbers(&channel).await;
    for from in (0..OPEN).step_by(500) {
        write(&channel, from, 500).await.unwrap();
    }
    write(&channel, OPEN, LAST).await.unwrap();
    let records = OPEN + LAST;
    let used = async || {
        // The status may be 50 ms old.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let now = partition(&channel).await;
        (now.memory_used_bytes - now.memory_log_bytes, now)
    };
    let part = |of: std::ops::Range<u64>| (0..records).filter(move |i| of.contains(&(i % 100)));
    let (full, now) = used().await;
    assert!(now.writes_refused, "{full} bytes: {now:?}");
    remove(&channel, part(0..FIRST).collect()).await;
    // Longer than it takes until a pod looks again.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let (first, now) = used().await;
    assert!(now.writes_refused, "{full} bytes, then {first}: {now:?}");
    let refused = write(&channel, 9_000_000, 1).await.unwrap_err();
    assert_eq!(refused.code(), Code::ResourceExhausted, "{refused}");
    let kept = full - (full - first) * BOTH / FIRST;
    assert!(kept > REOPEN, "{full}, then {first}: at last {kept}");

    remove(&channel, part(FIRST..BOTH).collect()).await;
    taken(&channel).await;
    // The copy of the next shard may take some for a moment.
    let deadline = Instant::now() + Duration::from_secs(30);
    let open = loop {
        let (open, now) = used().await;
        assert!(!now.writes_refused, "{now:?}");
        if open < REOPEN {
            break open;
        }
        assert!(Instant::now() < deadline, "{open}: {now:?}");
    };
    println!("{records} records in {full} bytes, {first}, {kept} at last if kept, {open} freed");
    let count = pb::CountRequest {
        collection: "c".to_owned(),
        ..Default::default()
    };
    let mut data = DataClient::new(channel);
    // The last ones may be about to expire.
    let left = records / 100 * (100 - BOTH) + 1;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let stored = data.count(count.clone()).await.unwrap();
        let stored = stored.into_inner().count;
        if stored == left {
            break;
        }
        assert!(stored > left && Instant::now() < deadline, "{stored}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The output of a snapshot that does not go on until the other end of `go` is dropped.
struct Held {
    begun: std::sync::mpsc::Sender<()>,
    go: std::sync::mpsc::Receiver<()>,
}

impl std::io::Write for Held {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let _ = self.begun.send(());
        let _ = self.go.recv();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The master of two pods is replaced and dies after the deletes: the other pod freed its memory too.
async fn the_next_master_takes_data() {
    let timing = ElectionConfig {
        lease_duration: Duration::from_millis(800),
        renew_interval: Duration::from_millis(100),
        orphan_restore_after: Duration::from_secs(3600),
    };
    let elector = MemoryElector::new(timing.lease_duration);
    let mut pods = Vec::new();
    for name in ["a", "b"] {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let probe = Tables::default();
        let node = Node::elected(database(), name)
            .with_memory_probe(probe.clone())
            .with_memory_guard(PERCENT);
        let elector = elector.clone();
        let pod = runtime.spawn(async move {
            let pod = start(node).await;
            probe.0.set(Arc::downgrade(&pod.node)).unwrap();
            let holder = Holder::new(name, pod.grpc.to_string());
            tokio::spawn(run_election(Arc::clone(&pod.node), elector, holder, timing));
            tokio::spawn(follow_master(Arc::clone(&pod.node)));
            pod
        });
        let pod = pod.await.unwrap();
        if pods.is_empty() {
            wait_until("the first pod leads", || pod.node.is_master()).await;
        }
        pods.push((pod, runtime));
    }
    let connect = async |pod: &Pod| {
        let endpoint = Channel::from_shared(format!("http://{}", pod.grpc)).unwrap();
        endpoint.connect().await.unwrap()
    };
    let channel = connect(&pods[0].0).await;
    create_numbers(&channel).await;
    let mut records = 0;
    while write(&channel, records, 100).await.is_ok() {
        records += 100;
    }
    assert_eq!(records, 4600);
    let next = Arc::clone(&pods[1].0.node);
    // No memory is freed during a snapshot. A shard that is freed in the middle of the deletes may
    // rightly keep places for up to a fifth, so the other pod begins only when all are gone.
    let (begun, has_begun) = std::sync::mpsc::channel();
    let (hold, go) = std::sync::mpsc::channel::<()>();
    let node = Arc::clone(&next);
    let snapshot =
        std::thread::spawn(move || node.database().snapshot_to(Held { begun, go }).unwrap());
    wait_until("the snapshot to begin", || has_begun.try_recv().is_ok()).await;
    for i in (0..records).filter(|i| i % 10 < 3) {
        delete(&channel, i).await;
    }
    // 3220 records are left. With the places of all, they would count as 4255: still closed.
    taken(&channel).await;
    let applied = pods[0].0.node.database().latest_lsn();
    wait_until("the replica to follow", || {
        next.is_synced() && next.applied_lsn() >= applied
    })
    .await;
    drop(hold);
    snapshot.join().unwrap();
    // A master that dies right after it renewed its lease is not replaced: the other pod has no
    // verdict yet that names this renewal (docs/SPEC.md, section 8.3). So the master first loses its
    // access to the lease, and dies once the other pod leads.
    elector.cut_off("a");
    wait_until("the other pod to lead", || next.is_master()).await;
    let (_, runtime) = pods.remove(0);
    runtime.shutdown_background();
    let channel = connect(&pods[0].0).await;
    let deadline = Instant::now() + Duration::from_secs(20);
    while let Err(status) = write(&channel, 9_000_001, 1).await {
        assert!(Instant::now() < deadline, "still closed: {status}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // It takes data as soon as enough shards are freed, and goes on with the others.
    wait_until("the memory to be freed", || {
        !next.database().has_unused_memory()
    })
    .await;
    let items = next.database().collection("c").unwrap();
    assert_eq!(items.len(), 3222);
    assert!(support::places(&items) < 3222 * 11 / 10);
    pods.remove(0).1.shutdown_background();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deleting_opens_a_full_partition() {
    opens_after(async |channel, gone| {
        for i in gone {
            delete(channel, i).await;
        }
    })
    .await;
    opens_after(async |channel, gone| {
        let mut data = DataClient::new(channel.clone());
        for i in gone {
            let request = pb::ExpireRequest {
                collection: "c".to_owned(),
                key: format!("key{i}"),
                ttl_ms: 200,
                ..Default::default()
            };
            assert!(data.expire(request).await.unwrap().into_inner().found);
        }
    })
    .await;
    the_next_master_takes_data().await;
}

#[tokio::test]
async fn a_rebuild_starts_only_when_it_is_worth_it() {
    // Each shard is looked at by itself. With few records in each, as with two shards for every one
    // of many CPUs, one of them can lose a fifth of its records before all together do.
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(4).unwrap(),
        ..Config::default()
    });
    let pod = start(Node::new(db, "n")).await;
    let items = pod
        .node
        .database()
        .create_collection("c", rations::schema::Schema::new().numeric("n"))
        .unwrap();
    for i in 0..10_000 {
        let n = format!("{i}");
        items.insert(&n, &[("n", n.as_bytes())]).unwrap();
    }
    // Longer than it takes until a pod looks again.
    let looks = || tokio::time::sleep(Duration::from_millis(2500));
    // Not the last ones, whose places would not count.
    let delete = |part: std::ops::Range<u64>| {
        for i in (0..9000).filter(|i| part.contains(&(i % 100))) {
            items.delete(&i.to_string());
        }
    };
    let full = support::places(&items);
    delete(0..18);
    looks().await;
    assert_eq!(support::places(&items), full, "for less than a fifth");
    delete(18..35);
    wait_until("the memory to be freed", || {
        !pod.node.database().has_unused_memory()
    })
    .await;
    let freed = support::places(&items);
    assert_eq!(freed, items.len() as u64);
    looks().await;
    assert_eq!(support::places(&items), freed, "a second time");
    // Few more deletes are not worth another one.
    delete(35..45);
    looks().await;
    assert_eq!(support::places(&items), freed);
    assert_eq!(items.len(), 10_000 - 4050);
}

/// The data in use is `memoryUsedBytes` less `memoryLogBytes`, so no status may give less in use
/// than the log takes, also of a server that holds next to nothing. The reading of the memory may
/// be a moment older than the count of the log.
#[tokio::test]
async fn the_memory_in_use_is_never_less_than_the_log() {
    let args = [
        format!("--memory-limit-bytes={}", 128 * MIB),
        format!("--log-buffer-bytes={MIB}"),
    ];
    let server = Server::start(8, &args);
    let channel = server.channel().await;
    create(&channel).await;
    let mut data = DataClient::new(channel.clone());
    for i in 0..200 {
        // The same key again, so that only the log grows.
        let message = pb::WriteBatchRequest {
            collection: "c".to_owned(),
            records: vec![pb::BatchRecord {
                key: "k".to_owned(),
                fields: vec![field("note", &format!("{i:050000}"))],
                ..Default::default()
            }],
            ..Default::default()
        };
        data.write_batch(tokio_stream::iter([message]))
            .await
            .unwrap();
        let now = partition(&channel).await;
        assert!(
            now.memory_used_bytes >= now.memory_log_bytes,
            "after {i} writes: {} bytes in use, of which the log takes {}",
            now.memory_used_bytes,
            now.memory_log_bytes
        );
    }
}
