//! Reads while a partition has no master: a replica that had caught up answers them, and nothing
//! else changes. Writes need a master, a replica without complete data answers nothing, and as soon
//! as a master leads, reads go to it.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::db::{Config, Database};
use rations_server::partition_of;
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_server::{Data, DataServer};
use rations_server::pb::{
    self, aggregate_step::Kind as Step, IndexFieldType as Type, ReadPreference as Preference,
};
use rations_server::router::FORWARDED;
use rations_server::{serve, Node, Router, RouterConfig};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tonic::transport::Channel;
use tonic::{Code, Request, Response, Status};
use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::health_server::{Health, HealthServer};
use tonic_health::pb::{HealthCheckRequest, HealthCheckResponse};

#[path = "support/cut_pods.rs"]
mod cut_pods;

use cut_pods::{channel, data, typed, wait_until, Cluster, Pod, Setup};

const LEASE: Duration = Duration::from_millis(1500);
/// How many hashes [`seed`] writes, over all partitions, and as many records of `Data`.
const DOCS: usize = 40;
/// Longer than a server needs to show in its health status that it is ready no more.
const HEALTH_FOLLOWS: Duration = Duration::from_millis(200);
/// The health names that clients and Kubernetes look at.
const SERVICES: [&str; 4] = [
    "",
    "rations.v1.Data",
    "rations.v1.Admin",
    "rations.v1.Rations",
];

// ------------------------------------------------------------------ data

/// The `n`th key that starts with `prefix` and belongs to `partition` of two.
fn key_of(prefix: &str, partition: u32, n: usize) -> String {
    let keys = (0..).map(|i| format!("{prefix}{i}"));
    let mut own = keys.filter(|key| partition_of(key, 2) == partition);
    own.nth(n).unwrap()
}

fn fields(pairs: &[(&str, &str)]) -> Vec<pb::Field> {
    let field = |(name, value): &(&str, &str)| pb::Field {
        name: (*name).to_owned(),
        value: value.as_bytes().to_vec(),
    };
    pairs.iter().map(field).collect()
}

async fn set(addr: SocketAddr, key: &str, pairs: &[(&str, &str)]) -> Result<(), Status> {
    let request = pb::HashSetRequest {
        key: key.to_owned(),
        fields: fields(pairs),
    };
    typed(addr).await.hash_set(request).await.map(drop)
}

fn field(name: &str, kind: Type) -> pb::IndexField {
    pb::IndexField {
        name: name.to_owned(),
        r#type: kind as i32,
        sortable: true,
        ..Default::default()
    }
}

fn index(name: &str) -> pb::CreateIndexRequest {
    pb::CreateIndexRequest {
        name: name.to_owned(),
        prefixes: vec!["d:".to_owned()],
        fields: vec![field("cat", Type::Tag), field("n", Type::Numeric)],
        ..Default::default()
    }
}

/// An index over `d:`, its hashes, one of them with an expiry, suggestions, and the collection `c`
/// of the `Data` service, all written at `addr`.
async fn seed(addr: SocketAddr) {
    let mut client = typed(addr).await;
    client.create_index(index("ix")).await.unwrap();
    for i in 0..DOCS {
        let (cat, n) = (format!("c{}", i % 4), i.to_string());
        let pairs = [("cat", cat.as_str()), ("n", n.as_str())];
        set(addr, &format!("d:{i}"), &pairs).await.unwrap();
    }
    let expiry = pb::ExpireKeyRequest {
        key: key_of("d:", 0, 0),
        seconds: 1000,
    };
    client.expire_key(expiry).await.unwrap();
    let suggestion = pb::SuggestAddRequest {
        dict: key_of("words", 0, 0),
        text: "shoes".to_owned(),
        score: 1.0,
        ..Default::default()
    };
    client.suggest_add(suggestion).await.unwrap();

    let mut admin = AdminClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let collection = pb::CreateCollectionRequest {
        name: "c".to_owned(),
        ..Default::default()
    };
    admin.create_collection(collection).await.unwrap();
    let mut data = data(addr).await;
    for i in 0..DOCS {
        let record = pb::InsertRequest {
            collection: "c".to_owned(),
            key: format!("r:{i}"),
            fields: fields(&[("n", &i.to_string())]),
            ..Default::default()
        };
        data.insert(record).await.unwrap();
    }
}

// ------------------------------------------------------------------ reads

/// Every kind of read. Those of one key read a key of partition 0.
const READS: [&str; 26] = [
    "Search",
    "Aggregate",
    "AggregateCursor",
    "HashGet",
    "HashGetMany",
    "HashGetAll",
    "KeyExists",
    "KeyTtl",
    "ListKeys",
    "ListIndexes",
    "GetIndex",
    "TagValues",
    "SuggestGet",
    "SuggestLen",
    "Get",
    "Get MASTER",
    "Get REPLICA_OK",
    "Exists",
    "Exists MASTER",
    "Ttl",
    "Query",
    "Query MASTER",
    "Query REPLICA_OK",
    "Count",
    "Count MASTER",
    "Count REPLICA_OK",
];

fn sorted<T: Ord>(mut list: Vec<T>) -> Vec<T> {
    list.sort();
    list
}

fn by_name(fields: Vec<pb::Field>) -> Vec<(String, Vec<u8>)> {
    sorted(fields.into_iter().map(|f| (f.name, f.value)).collect())
}

fn aggregation() -> pb::AggregateRequest {
    let sum = pb::AggregateReducer {
        function: "SUM".to_owned(),
        args: vec!["@n".to_owned()],
        alias: "sum".to_owned(),
    };
    let steps = [
        Step::GroupBy(pb::AggregateGroupBy {
            fields: vec!["@cat".to_owned()],
            reducers: vec![sum],
        }),
        Step::SortBy(pb::AggregateSort {
            keys: vec![pb::AggregateSortKey {
                field: "@cat".to_owned(),
                order: pb::Order::Asc as i32,
            }],
            max: None,
        }),
    ];
    pb::AggregateRequest {
        index: "ix".to_owned(),
        query: "*".to_owned(),
        steps: steps
            .map(|kind| pb::AggregateStep { kind: Some(kind) })
            .to_vec(),
        ..Default::default()
    }
}

/// Runs one of [`READS`] at `addr`. The answer as a text that is the same whichever pod answers.
async fn read(addr: SocketAddr, name: &str) -> Result<String, Status> {
    let mut client = typed(addr).await;
    let mut data = data(addr).await;
    let key = key_of("d:", 0, 0);
    let (collection, record) = ("c".to_owned(), key_of("r:", 0, 0));
    let dict = key_of("words", 0, 0);
    let (call, preference) = name.split_once(' ').unwrap_or((name, ""));
    let read_preference = match preference {
        "MASTER" => Preference::Master,
        "REPLICA_OK" => Preference::ReplicaOk,
        _ => Preference::Unspecified,
    } as i32;
    Ok(match call {
        "Search" => {
            let request = pb::SearchRequest {
                index: "ix".to_owned(),
                query: "*".to_owned(),
                sort_by: Some(pb::SortField {
                    field: "n".to_owned(),
                    order: pb::Order::Asc as i32,
                }),
                limit: Some(pb::SearchLimit {
                    offset: 0,
                    count: 1000,
                }),
                ..Default::default()
            };
            let found = client.search(request).await?.into_inner();
            let documents = found.documents.into_iter();
            let documents: Vec<_> = documents.map(|d| (d.key, by_name(d.fields))).collect();
            format!("{} {documents:?}", found.total)
        }
        "Aggregate" => {
            let reply = client.aggregate(aggregation()).await?.into_inner();
            format!("{} {:?}", reply.total, reply.rows)
        }
        "AggregateCursor" => {
            let request = pb::AggregateCursorRequest {
                aggregate: Some(aggregation()),
                count: Some(3),
                max_idle_ms: None,
            };
            let first = client.aggregate_cursor(request).await?.into_inner();
            let mut rows = first.rows;
            assert!(rows.len() == 3 && first.id != 0, "one batch has it all");
            // The pod that opened it lives, so it can be read on.
            let next = pb::CursorReadRequest {
                index: "ix".to_owned(),
                id: first.id,
                count: None,
            };
            rows.extend(client.cursor_read(next).await?.into_inner().rows);
            format!("{rows:?}")
        }
        "HashGet" => {
            let field = "n".to_owned();
            let reply = client.hash_get(pb::HashGetRequest { key, field }).await?;
            format!("{:?}", reply.into_inner())
        }
        "HashGetMany" => {
            let fields = vec!["n".to_owned(), "none".to_owned()];
            let request = pb::HashGetManyRequest { key, fields };
            format!("{:?}", client.hash_get_many(request).await?.into_inner())
        }
        "HashGetAll" => {
            let reply = client.hash_get_all(pb::HashKeyRequest { key }).await?;
            format!("{:?}", by_name(reply.into_inner().fields))
        }
        "KeyExists" => {
            // One of each partition, and one that is not there.
            let keys = vec![key, key_of("d:", 1, 0), "none".to_owned()];
            let reply = client.key_exists(pb::KeysRequest { keys }).await?;
            reply.into_inner().count.to_string()
        }
        "KeyTtl" => {
            let reply = client.key_ttl(pb::HashKeyRequest { key }).await?;
            let reply = reply.into_inner();
            let left = (1..=1_000_000).contains(&reply.remaining_ms);
            format!("{} {} {left}", reply.found, reply.has_expiry)
        }
        "ListKeys" => {
            let pattern = "d:*".to_owned();
            let reply = client.list_keys(pb::ListKeysRequest { pattern }).await?;
            format!("{:?}", sorted(reply.into_inner().keys))
        }
        "ListIndexes" => {
            let reply = client.list_indexes(pb::ListIndexesRequest {}).await?;
            format!("{:?}", reply.into_inner().names)
        }
        "GetIndex" => {
            let name = "ix".to_owned();
            let reply = client.get_index(pb::GetIndexRequest { name }).await?;
            let reply = reply.into_inner();
            format!("{} {} {}", reply.name, reply.num_docs, reply.fields.len())
        }
        "TagValues" => {
            let (index, field) = ("ix".to_owned(), "cat".to_owned());
            let request = pb::TagValuesRequest { index, field };
            format!(
                "{:?}",
                client.tag_values(request).await?.into_inner().values
            )
        }
        "SuggestGet" => {
            let request = pb::SuggestGetRequest {
                dict,
                prefix: "sh".to_owned(),
                ..Default::default()
            };
            let reply = client.suggest_get(request).await?.into_inner();
            format!("{:?}", reply.suggestions)
        }
        "SuggestLen" => {
            let reply = client.suggest_len(pb::SuggestLenRequest { dict }).await?;
            format!("{:?}", reply.into_inner())
        }
        "Get" => {
            let request = pb::GetRequest {
                collection,
                key: record,
                read_preference,
            };
            let reply = data.get(request).await?.into_inner();
            format!("{} {:?}", reply.found, by_name(reply.fields))
        }
        "Exists" => {
            let request = pb::ExistsRequest {
                collection,
                key: record,
                read_preference,
            };
            data.exists(request).await?.into_inner().exists.to_string()
        }
        "Ttl" => {
            let request = pb::TtlRequest {
                collection,
                key: record,
                read_preference,
            };
            data.ttl(request).await?;
            String::new()
        }
        "Query" => {
            let request = pb::QueryRequest {
                collection,
                read_preference,
                ..Default::default()
            };
            let reply = data.query(request).await?.into_inner();
            let keys = reply.rows.into_iter().map(|row| row.key).collect();
            format!("{} {:?}", reply.total, sorted(keys))
        }
        "Count" => {
            let request = pb::CountRequest {
                collection,
                read_preference,
                ..Default::default()
            };
            data.count(request).await?.into_inner().count.to_string()
        }
        _ => panic!("no read is called {name}"),
    })
}

type Answers = BTreeMap<&'static str, Result<String, String>>;

/// All [`READS`] at `addr`, side by side, and how long the slowest took.
async fn read_all(addr: SocketAddr) -> (Answers, Duration) {
    let started = Instant::now();
    let reads = READS.map(|name| (name, tokio::spawn(async move { read(addr, name).await })));
    let mut answers = Answers::new();
    for (name, read) in reads {
        let answer = read.await.unwrap();
        answers.insert(name, answer.map_err(|status| status.to_string()));
    }
    (answers, started.elapsed())
}

/// What the master answers to [`READS`], with the numbers that [`seed`] wrote.
async fn expected(master: SocketAddr) -> Answers {
    let (answers, _) = read_all(master).await;
    for (name, answer) in &answers {
        assert!(answer.is_ok(), "{name} fails with a master: {answer:?}");
    }
    let text = |name| answers[name].as_deref().unwrap();
    for partition in [0, 1] {
        let key = format!("\"{}\"", key_of("d:", partition, 0));
        assert!(text("Search").contains(&key) && text("ListKeys").contains(&key));
    }
    assert!(text("Search").starts_with("40 ") && text("Query").starts_with("40 "));
    assert_eq!((text("Count"), text("KeyExists")), ("40", "2"));
    assert_eq!(text("KeyTtl"), "true true true");
    assert!(text("SuggestGet").contains("shoes"));
    answers
}

/// Checks that each of `at` gives the answers `expected` to all reads, within `limit`.
async fn all_answer(at: &[(&str, SocketAddr)], expected: &Answers, limit: Duration) {
    let asked: Vec<_> = at
        .iter()
        .map(|&(_, addr)| tokio::spawn(read_all(addr)))
        .collect();
    let mut wrong = Vec::new();
    for ((pod, _), answers) in at.iter().zip(asked) {
        let (answers, took) = answers.await.unwrap();
        for (name, answer) in answers {
            if answer != expected[name] {
                wrong.push(format!("{name} at {pod}: {answer:?}"));
            }
        }
        if took > limit {
            wrong.push(format!("{pod} took {took:?}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The value of the field `n` of the hash `key` by a default read.
async fn value(addr: SocketAddr, key: &str) -> Result<String, Status> {
    let request = pb::HashGetRequest {
        key: key.to_owned(),
        field: "n".to_owned(),
    };
    let reply = typed(addr).await.hash_get(request).await?.into_inner();
    Ok(String::from_utf8(reply.value).unwrap())
}

/// Checks that no kind of read of partition 0 gets an answer at `addr`, and that each says so with
/// `UNAVAILABLE`.
async fn nothing_is_answered(what: &str, addr: SocketAddr) {
    let reads = READS.map(|name| (name, tokio::spawn(async move { read(addr, name).await })));
    for (name, read) in reads {
        match read.await.unwrap() {
            Ok(answer) => panic!("{what} answers {name}: {answer}"),
            Err(status) => assert_eq!(status.code(), Code::Unavailable, "{what}, {name}: {status}"),
        }
    }
}

// ------------------------------------------------------------------ health

async fn health(pod: &Channel, service: &str) -> ServingStatus {
    let request = HealthCheckRequest {
        service: service.to_owned(),
    };
    let reply = HealthClient::new(pod.clone()).check(request).await.unwrap();
    reply.into_inner().status()
}

async fn all_health(pod: &Pod, want: ServingStatus, what: &str) {
    let connection = channel(pod.direct).await;
    for service in SERVICES {
        let status = health(&connection, service).await;
        assert_eq!(status, want, "{what}, service `{service}`");
    }
}

/// Looks at the health of a pod again and again until it is stopped.
struct Watched {
    stop: Arc<AtomicBool>,
    /// The first status other than SERVING, and when it was seen.
    lapse: JoinHandle<Option<String>>,
}

impl Watched {
    fn start(pod: &Pod) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let (stopped, addr) = (Arc::clone(&stop), pod.direct);
        let lapse = tokio::spawn(async move {
            let started = Instant::now();
            let pod = channel(addr).await;
            while !stopped.load(Ordering::SeqCst) {
                for service in SERVICES {
                    let status = health(&pod, service).await;
                    if status != ServingStatus::Serving {
                        let after = started.elapsed();
                        return Some(format!("`{service}` was {status:?} after {after:?}"));
                    }
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            None
        });
        Self { stop, lapse }
    }

    async fn never_lapsed(self, what: &str) {
        self.stop.store(true, Ordering::SeqCst);
        let lapse = self.lapse.await.unwrap();
        assert_eq!(lapse, None, "{what} did not stay ready");
    }
}

// ------------------------------------------------------------------ C2

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_kind_of_read_is_answered_without_a_master() {
    let cluster = Cluster::start(&Setup::new(3, true, LEASE)).await;
    let [a, b, c] = &cluster.pods[..] else {
        unreachable!()
    };
    let d = cluster.other.as_ref().unwrap();
    seed(a.addr()).await;
    cluster.replicated().await;
    let expected = expected(a.addr()).await;

    cluster.lease.hold_back();
    a.die();
    let at = [
        ("a replica", b.addr()),
        ("the other replica", c.addr()),
        ("a pod of the other partition", d.addr()),
    ];
    // While the lease of the dead master still runs, and after it has run out.
    let long = Duration::from_secs(10);
    all_answer(&at, &expected, long).await;
    tokio::time::sleep(LEASE * 2).await;
    all_answer(&at, &expected, long).await;
    assert_eq!(cluster.successor(), None);
}

// ------------------------------------------------------------------ C3

/// Everything a pod holds: its indexes and every record of every collection.
fn contents(pod: &Pod) -> Vec<String> {
    let db = pod.node.database();
    let definitions = rations::registry::definitions(db).unwrap();
    let mut all: Vec<String> = definitions.iter().map(|d| format!("{d:?}")).collect();
    for name in sorted(db.list_collections()) {
        let collection = db.collection(&name).unwrap();
        for shard in 0..collection.shard_count() {
            let (keys, _) = collection
                .scan_keys(shard, Default::default(), usize::MAX)
                .unwrap();
            for key in sorted(keys) {
                let record = collection.get(&key).unwrap();
                let fields: BTreeMap<_, _> = record.into_iter().collect();
                all.push(format!("{name}/{key}: {fields:?}"));
            }
        }
    }
    all
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_and_index_changes_still_need_a_master() {
    let cluster = Cluster::start(&Setup::new(3, true, LEASE)).await;
    let [a, b, c] = &cluster.pods[..] else {
        unreachable!()
    };
    let d = cluster.other.as_ref().unwrap();
    seed(a.addr()).await;
    cluster.replicated().await;
    cluster.lease.hold_back();
    a.die();

    let held = || [b, c, d].map(contents);
    let before = held();
    let (known, new) = (key_of("d:", 0, 0), key_of("new", 0, 0));
    for (pod, addr) in [("b", b.addr()), ("c", c.addr()), ("d", d.addr())] {
        // This is the state in which a replica answers.
        assert_eq!(
            value(addr, &known).await.as_deref().ok(),
            // Its field `n` is the number in its key.
            known.strip_prefix("d:"),
            "{pod}"
        );

        let mut client = typed(addr).await;
        let keys = vec![known.clone()];
        let alter = |name: &str| pb::AlterIndexRequest {
            name: name.to_owned(),
            add_fields: vec![field("more", Type::Tag)],
        };
        let drop_index = |delete_documents| pb::DropIndexRequest {
            name: "ix".to_owned(),
            delete_documents,
        };
        let refused = [
            ("HashSet", set(addr, &known, &[("n", "7")]).await),
            ("HashSet of a new key", set(addr, &new, &[("n", "7")]).await),
            (
                "DeleteKeys",
                client.delete_keys(pb::KeysRequest { keys }).await.map(drop),
            ),
            (
                "CreateIndex",
                client.create_index(index("second")).await.map(drop),
            ),
            // What is asked first tells a master that these cannot be done. A replica does not
            // say so.
            (
                "CreateIndex of one that is there",
                client.create_index(index("ix")).await.map(drop),
            ),
            (
                "AlterIndex of one that is not there",
                client.alter_index(alter("none")).await.map(drop),
            ),
            (
                "AlterIndex",
                client.alter_index(alter("ix")).await.map(drop),
            ),
            (
                "DropIndex",
                client.drop_index(drop_index(false)).await.map(drop),
            ),
            (
                "DropIndex with its hashes",
                client.drop_index(drop_index(true)).await.map(drop),
            ),
        ];
        for (call, answer) in refused {
            let code = answer.as_ref().err().map(Status::code);
            assert_eq!(code, Some(Code::Unavailable), "{call} at {pod}: {answer:?}");
            assert!(held() == before, "{call} at {pod} changed something");
        }
    }
    assert_eq!(cluster.successor(), None);
    // The partition that has its master takes writes.
    let other = key_of("d:", 1, 0);
    set(b.addr(), &other, &[("n", "7")]).await.unwrap();
    assert_eq!(value(b.addr(), &other).await.unwrap(), "7");
}

// ------------------------------------------------------------------ C4

/// Writes `round` at `writer` and reads it back at once at each of `readers`.
async fn is_seen_at_once(writer: SocketAddr, readers: &[SocketAddr], round: usize) {
    let (key, want) = (key_of("d:", 0, 0), round.to_string());
    set(writer, &key, &[("n", &want)]).await.unwrap();
    for &reader in readers {
        let seen = value(reader, &key).await.unwrap();
        assert_eq!(seen, want, "the write {round} is not seen");
    }
    let own = key_of("new", 0, round);
    set(writer, &own, &[("n", &want)]).await.unwrap();
    for &reader in readers {
        assert_eq!(value(reader, &own).await.unwrap(), want);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_go_to_the_new_master_as_soon_as_it_leads() {
    let cluster = Cluster::start(&Setup::new(3, true, LEASE)).await;
    let [a, b, c] = &cluster.pods[..] else {
        unreachable!()
    };
    let d = cluster.other.as_ref().unwrap();
    seed(a.addr()).await;
    cluster.replicated().await;

    // The replicas lose their stream, not the master: they fall behind, and it answers.
    a.stream.close();
    let behind = Instant::now();
    let mut round = 1000;
    while behind.elapsed() < LEASE * 2 {
        is_seen_at_once(a.addr(), &[b.addr(), c.addr(), d.addr()], round).await;
        round += 1;
    }
    let last = a.node.database().latest_lsn();
    assert!(b.node.applied_lsn() < last && c.node.applied_lsn() < last);
    a.stream.open();
    cluster.replicated().await;

    a.die_with_successor().await;
    // The first write that a new master confirms is seen at once through every pod.
    let (key, deadline) = (key_of("d:", 0, 0), Instant::now() + Duration::from_secs(20));
    let mut writer = [b.addr(), c.addr(), d.addr()].into_iter().cycle();
    while let Err(status) = set(writer.next().unwrap(), &key, &[("n", "999")]).await {
        assert_eq!(status.code(), Code::Unavailable, "{status}");
        assert!(Instant::now() < deadline, "no new master takes writes");
    }
    let left = [b.addr(), c.addr(), d.addr()];
    for addr in left {
        assert_eq!(value(addr, &key).await.unwrap(), "999");
    }
    let new = &cluster.pods[cluster.successor().unwrap()];
    for _ in 0..10 {
        is_seen_at_once(new.addr(), &left, round).await;
        round += 1;
    }
    // Also when the replica that is left loses its stream again.
    new.stream.close();
    for writer in left.into_iter().cycle().take(12) {
        is_seen_at_once(writer, &left, round).await;
        round += 1;
    }
}

// ------------------------------------------------------------------ C5

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_lost_its_master_stays_ready() {
    // A failover: one replica leads next, the other follows it.
    let cluster = Cluster::start(&Setup::new(3, false, LEASE)).await;
    let a = &cluster.pods[0];
    seed(a.addr()).await;
    cluster.replicated().await;
    let watched = [1, 2].map(|at| Watched::start(&cluster.pods[at]));
    a.die_with_successor().await;
    wait_until("a new master", || cluster.successor().is_some()).await;
    let new = cluster.successor().unwrap();
    cluster.pods[3 - new].in_sync_with(&cluster.pods[new]).await;
    for (at, watched) in (1..).zip(watched) {
        let role = if at == new {
            "the new master"
        } else {
            "its replica"
        };
        watched.never_lapsed(role).await;
    }

    // No replica may take over. The master renews a little longer than its replicas hear of it,
    // but for less than a lease: they go on for as long as nobody leads.
    let cluster = Cluster::start(&Setup::new(3, false, LEASE)).await;
    let [a, b, c] = &cluster.pods[..] else {
        unreachable!()
    };
    seed(a.addr()).await;
    cluster.replicated().await;
    cluster.lease.hold_back();
    let watched = [b, c].map(Watched::start);
    a.calls.close();
    a.stream.close();
    tokio::time::sleep(LEASE / 5).await;
    a.die();
    let lost = Instant::now();
    while lost.elapsed() < LEASE * 4 {
        for pod in [b, c] {
            assert_eq!(value(pod.addr(), "d:3").await.unwrap(), "3");
            read(pod.addr(), "Get REPLICA_OK").await.unwrap();
            assert!(!pod.node.is_synced(), "it is in sync with no master");
        }
    }
    for watched in watched {
        watched.never_lapsed("a replica without a master").await;
    }
    assert_eq!(cluster.successor(), None);
}

/// Reads the record `r:3` of `pod` itself, which sends the read to no other. With `no_master` as if a
/// pod had found no master for it.
async fn own_record(pod: &Pod, no_master: bool) -> Result<pb::GetResponse, Status> {
    let preference = if no_master {
        Preference::Master
    } else {
        Preference::ReplicaOk
    };
    let mut request = tonic::Request::new(pb::GetRequest {
        collection: "c".to_owned(),
        key: "r:3".to_owned(),
        read_preference: preference as i32,
    });
    let metadata = request.metadata_mut();
    metadata.insert(FORWARDED, "1".parse().unwrap());
    if no_master {
        metadata.insert("x-rations-no-master", "1".parse().unwrap());
    }
    let reply = data(pod.direct).await.get(request).await?;
    Ok(reply.into_inner())
}

/// The replica `b` loses its master `a`, and is then fed by it again, but only with a part of what it
/// lacks.
async fn feeds_slowly(a: &Pod, b: &Pod) {
    // About 4 MB, of which the new stream lets only the first part through.
    let values: Vec<String> = (0..500)
        .map(|i| (0..8000).map(|at| noise(i * 8000 + at)).collect())
        .collect();
    a.stream.close();
    wait_until("the replica to lose its master", || !b.node.is_synced()).await;
    assert!(own_record(b, true).await.unwrap().found);

    let records = a.node.database().collection("c").unwrap();
    for (i, value) in values.iter().enumerate() {
        let fields = [("v", value.as_bytes())];
        records.insert(&format!("big:{i}"), &fields).unwrap();
    }
    let before = b.node.applied_lsn();
    a.stream.stall_new_ones_after(2_000_000);
    a.stream.open();
    wait_until("the master to feed the replica", || {
        b.node.applied_lsn() > before
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_catches_up_slowly_stays_ready() {
    let cluster = Cluster::start(&Setup::new(2, false, LEASE)).await;
    let [a, b] = &cluster.pods[..] else {
        unreachable!()
    };
    seed(a.addr()).await;
    cluster.replicated().await;
    let watched = Watched::start(b);
    feeds_slowly(a, b).await;
    let (fed, all) = (Instant::now(), a.node.database().latest_lsn());
    while fed.elapsed() < LEASE * 2 + LEASE / 2 {
        assert!(own_record(b, false).await.unwrap().found);
        let refused = own_record(b, true).await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable, "{refused}");
        assert!(!b.node.is_synced() && b.node.applied_lsn() < all);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(a.node.is_master() && !b.node.is_master());

    // Nothing holds it up any more.
    a.stream.close();
    a.stream.stall_new_ones_after(u64::MAX);
    a.stream.open();
    b.in_sync_with(a).await;
    watched
        .never_lapsed("a replica that catches up slowly")
        .await;
}

/// The time in which it may answer runs from the last loss, not from the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_loses_its_master_while_it_catches_up_has_a_lease_duration_again() {
    let cluster = Cluster::start(&Setup::new(2, false, LEASE)).await;
    let [a, b] = &cluster.pods[..] else {
        unreachable!()
    };
    seed(a.addr()).await;
    cluster.replicated().await;
    feeds_slowly(a, b).await;
    tokio::time::sleep(LEASE * 3 / 2).await;

    // The master lives and renews its lease.
    let connection = channel(b.direct).await;
    let cut = Instant::now();
    a.stream.close();
    while health(&connection, "").await == ServingStatus::Serving {
        let after = cut.elapsed();
        assert!(
            after < LEASE * 2 + Duration::from_secs(1),
            "ready after {after:?}"
        );
        let answer = own_record(b, false).await;
        if cut.elapsed() < LEASE {
            assert!(answer.unwrap().found);
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let after = cut.elapsed();
    assert!(after >= LEASE, "not ready after {after:?}, before a lease");
    assert!(own_record(b, false).await.is_err());
    assert!(a.node.is_master() && !b.node.is_synced());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_without_complete_data_answers_no_read() {
    never_caught_up().await;
    loads_a_full_sync().await;
    cannot_follow().await;
}

/// For a while, `pod` is not ready and answers nothing.
async fn stays_out(pod: &Pod, what: &str) {
    for _ in 0..3 {
        all_health(pod, ServingStatus::NotServing, what).await;
        nothing_is_answered(what, pod.addr()).await;
        tokio::time::sleep(LEASE / 2).await;
    }
    all_health(pod, ServingStatus::NotServing, what).await;
}

async fn never_caught_up() {
    let mut cluster = Cluster::prepare(&Setup::new(3, false, LEASE)).await;
    for at in [0, 1] {
        cluster.start_pod(at).await;
    }
    seed(cluster.pods[0].addr()).await;
    cluster.pods[1].in_sync_with(&cluster.pods[0]).await;
    // The last one connects to the master, and hears nothing from it.
    cluster.pods[0].stream.stall_new_ones_after(0);
    cluster.pods[2].start();
    tokio::time::sleep(LEASE / 2).await;
    cluster.lease.hold_back();
    let [a, caught_up, pod] = &cluster.pods[..] else {
        unreachable!()
    };
    a.die();
    // A read that comes to it is answered by the other one, which has the data.
    for _ in 0..5 {
        assert_eq!(value(pod.addr(), "d:3").await.unwrap(), "3");
        let what = "a replica that never caught up";
        all_health(pod, ServingStatus::NotServing, what).await;
        all_health(caught_up, ServingStatus::Serving, "the one that did").await;
        tokio::time::sleep(LEASE / 5).await;
    }
    caught_up.die();
    stays_out(pod, "a replica that never caught up").await;
}

/// The replica had caught up with the master, and then has to load everything again.
async fn loads_a_full_sync() {
    let setup = Setup {
        log_buffer_bytes: 4096,
        ..Setup::new(2, false, LEASE)
    };
    let cluster = Cluster::start(&setup).await;
    let [a, b] = &cluster.pods[..] else {
        unreachable!()
    };
    seed(a.addr()).await;
    cluster.replicated().await;
    all_health(b, ServingStatus::Serving, "a replica in sync").await;
    a.stream.close();
    // More than the log keeps, and than the new stream lets through.
    for i in 0..300 {
        let value: String = (0..8000).map(|at| noise(i * 8000 + at)).collect();
        set(a.direct, &format!("big:{i}"), &[("v", &value)])
            .await
            .unwrap();
    }
    cluster.lease.hold_back();
    a.stream.stall_new_ones_after(300_000);
    a.stream.open();
    // The old data goes when the new data begins to arrive.
    wait_until("the full sync to begin", || b.node.applied_lsn() == 0).await;
    tokio::time::sleep(HEALTH_FOLLOWS).await;
    a.stop_renewing();
    a.calls.close();
    stays_out(b, "a replica that loads a full sync").await;
    // The rest never comes.
    a.die();
    stays_out(b, "a replica whose full sync broke off").await;
}

/// A letter that looks random, so that no compression makes the data small.
fn noise(at: u64) -> char {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    at.hash(&mut hasher);
    char::from(b'a' + (hasher.finish() % 26) as u8)
}

/// The replica got a change that it must not apply, so it is not what the master is.
async fn cannot_follow() {
    let cluster = Cluster::start(&Setup::new(2, true, LEASE)).await;
    let [a, b] = &cluster.pods[..] else {
        unreachable!()
    };
    seed(a.addr()).await;
    cluster.replicated().await;
    cluster.lease.hold_back();
    // It would ask for a full sync next: that does not come, so its old data stays.
    a.stream.stall_new_ones_after(0);
    let records = a.node.database().collection("c").unwrap();
    let foreign = key_of("r:x", 1, 0);
    records.insert(&foreign, &[("n", b"1".as_slice())]).unwrap();
    wait_until("the replica to refuse the change", || {
        !b.node.is_synced() && !b.node.is_eligible()
    })
    .await;
    tokio::time::sleep(HEALTH_FOLLOWS).await;
    a.die();
    stays_out(b, "a replica that cannot follow its master").await;
}

// ------------------------------------------------------------------ C6

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_cut_off_from_a_live_master_stops_answering() {
    let cluster = Cluster::start(&Setup::new(2, false, LEASE)).await;
    let [a, b] = &cluster.pods[..] else {
        unreachable!()
    };
    seed(a.addr()).await;
    cluster.replicated().await;

    let cut = Instant::now();
    a.stream.close();
    a.calls.close();
    // Nothing tells yet whether the master lives.
    let early = value(b.addr(), "d:3").await;
    if cut.elapsed() < LEASE {
        assert_eq!(early.unwrap(), "3");
    }
    // Every 100 ms the master renews its lease, and the replica sees it.
    let connection = channel(b.direct).await;
    while health(&connection, "").await == ServingStatus::Serving {
        let after = cut.elapsed();
        assert!(
            after < LEASE * 2 + Duration::from_secs(1),
            "ready after {after:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let after = cut.elapsed();
    assert!(after >= LEASE, "not ready after {after:?}, before a lease");
    assert!(a.node.is_master() && !b.node.is_master());

    set(a.direct, "d:3", &[("n", "777")]).await.unwrap();
    stays_out(b, "a replica cut off from a live master").await;
    assert!(a.node.is_master() && !b.node.is_master());

    // It reaches the master again.
    a.stream.open();
    a.calls.open();
    wait_until("the replica to be in sync", || b.node.is_synced()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    all_health(b, ServingStatus::Serving, "a replica in sync again").await;
    assert_eq!(value(b.addr(), "d:3").await.unwrap(), "777");
}

// ------------------------------------------------------------------ C7

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_master_does_not_hold_up_a_read() {
    let cluster = Cluster::start(&Setup::new(3, true, LEASE)).await;
    let [a, b, c] = &cluster.pods[..] else {
        unreachable!()
    };
    let d = cluster.other.as_ref().unwrap();
    seed(a.addr()).await;
    cluster.replicated().await;
    let expected = expected(a.addr()).await;
    let at = [
        ("a replica", b.addr()),
        ("the other replica", c.addr()),
        ("a pod of the other partition", d.addr()),
    ];
    // Every pod has its connection to the master.
    let limit = Duration::from_secs(10);
    all_answer(&at, &expected, limit).await;

    cluster.lease.hold_back();
    a.go_silent();
    all_answer(&at, &expected, limit).await;
    // And the reads after those.
    all_answer(&at, &expected, limit).await;
    assert_eq!(cluster.successor(), None);
}

// ------------------------------------------------------------------ a connection that breaks

/// How long a [`Scripted`] master takes for a health check that it answers.
const CHECK_TAKES: Duration = Duration::from_millis(100);

/// A pod that does what the test says, in place of one whose connection breaks at a given moment. A call
/// fails with `UNKNOWN` then, as with a connection that broke.
#[derive(Default)]
struct Script {
    leads: bool,
    /// Every call fails.
    out_of_reach: AtomicBool,
    /// The first health check fails this long after a read has come too. The later ones are answered.
    first_check_fails: Duration,
    checks: AtomicUsize,
    /// The reads for the master: the first one fails once a health check has come too.
    reads: AtomicUsize,
    /// The reads of a pod that found no master.
    stand_ins: AtomicUsize,
}

#[derive(Clone)]
struct Scripted(Arc<Script>);

impl Scripted {
    /// Serves it at the address that it returns.
    async fn start(script: Script) -> (Arc<Script>, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let script = Arc::new(script);
        let pod = Self(Arc::clone(&script));
        let server = tonic::transport::Server::builder()
            .add_service(HealthServer::new(pod.clone()))
            .add_service(DataServer::new(pod));
        let incoming =
            tonic::transport::server::TcpIncoming::from(listener).with_nodelay(Some(true));
        tokio::spawn(server.serve_with_incoming(incoming));
        (script, addr)
    }
}

/// Waits for the first of the calls that `count` counts.
async fn has_come(count: &AtomicUsize) {
    while count.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

fn broken() -> Status {
    Status::unknown("transport error")
}

fn answer(from: &str) -> Response<pb::GetResponse> {
    Response::new(pb::GetResponse {
        found: true,
        fields: fields(&[("from", from)]),
        ..Default::default()
    })
}

#[tonic::async_trait]
impl Health for Scripted {
    type WatchStream = tonic::codegen::BoxStream<HealthCheckResponse>;

    async fn check(
        &self,
        _: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        if self.0.out_of_reach.load(Ordering::SeqCst) {
            return Err(broken());
        }
        if self.0.checks.fetch_add(1, Ordering::SeqCst) == 0 {
            has_come(&self.0.reads).await;
            tokio::time::sleep(self.0.first_check_fails).await;
            return Err(broken());
        }
        tokio::time::sleep(CHECK_TAKES).await;
        Ok(Response::new(HealthCheckResponse::default()))
    }

    async fn watch(
        &self,
        _: Request<HealthCheckRequest>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        Err(Status::unimplemented("not used"))
    }
}

/// The calls of `Data` that a [`Scripted`] pod never gets.
macro_rules! not_used {
    ($($call:ident($request:ty) -> $reply:ty;)*) => {
        #[tonic::async_trait]
        impl Data for Scripted {
            async fn get(
                &self,
                request: Request<pb::GetRequest>,
            ) -> Result<Response<pb::GetResponse>, Status> {
                self.0.get(request).await
            }

            $(async fn $call(&self, _: Request<$request>) -> Result<Response<$reply>, Status> {
                Err(Status::unimplemented("not used"))
            })*
        }
    };
}

not_used! {
    insert(pb::InsertRequest) -> pb::WriteResponse;
    replace(pb::InsertRequest) -> pb::WriteResponse;
    set_fields(pb::SetFieldsRequest) -> pb::WriteResponse;
    remove_fields(pb::RemoveFieldsRequest) -> pb::RemoveFieldsResponse;
    delete(pb::KeyRequest) -> pb::DeleteResponse;
    exists(pb::ExistsRequest) -> pb::ExistsResponse;
    expire(pb::ExpireRequest) -> pb::ExpireResponse;
    persist(pb::KeyRequest) -> pb::PersistResponse;
    ttl(pb::TtlRequest) -> pb::TtlResponse;
    write_batch(tonic::Streaming<pb::WriteBatchRequest>) -> pb::WriteBatchResponse;
    query(pb::QueryRequest) -> pb::QueryResponse;
    count(pb::CountRequest) -> pb::CountResponse;
}

impl Script {
    async fn get(
        &self,
        request: Request<pb::GetRequest>,
    ) -> Result<Response<pb::GetResponse>, Status> {
        if self.out_of_reach.load(Ordering::SeqCst) {
            return Err(broken());
        }
        if request.metadata().contains_key("x-rations-no-master") {
            self.stand_ins.fetch_add(1, Ordering::SeqCst);
            return Ok(answer("a replica"));
        }
        if !self.leads {
            // What broke at the master is known first.
            tokio::time::sleep(CHECK_TAKES / 2).await;
            return Err(Status::failed_precondition("a replica"));
        }
        if self.reads.fetch_add(1, Ordering::SeqCst) == 0 {
            has_come(&self.checks).await;
            return Err(broken());
        }
        tokio::time::sleep(CHECK_TAKES * 3).await;
        Ok(answer("the master"))
    }
}

/// The master could not be reached the last time, so a health check goes to it along with the read, and
/// the connection breaks with both on it. That the check failed may be known at once, during the second
/// check, or when the master has the read again. The replica would stand in.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_master_whose_connection_breaks_under_a_read_and_a_health_check_is_asked_again() {
    for first_check_fails in [Duration::ZERO, CHECK_TAKES / 2, CHECK_TAKES * 2] {
        let (master, at_master) = Scripted::start(Script {
            leads: true,
            out_of_reach: AtomicBool::new(true),
            first_check_fails,
            ..Default::default()
        })
        .await;
        let (replica, at_replica) = Scripted::start(Script::default()).await;
        // The pod that is asked has partition 1, and sends reads of partition 0 on.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let asked = listener.local_addr().unwrap();
        let pods = vec![vec![at_master, at_replica], vec![asked.to_string()]];
        let router = Router::new(RouterConfig::new(1, pods)).unwrap();
        let node = Node::new(Database::new(Config::default()), "asked");
        let node = Arc::new(node.with_router(Arc::new(router)));
        tokio::spawn(serve(node, listener, std::future::pending()));

        let mut client = data(asked).await;
        let mut from = async || {
            let request = pb::GetRequest {
                collection: "c".to_owned(),
                key: key_of("r:", 0, 0),
                ..Default::default()
            };
            let reply = client.get(request).await.unwrap().into_inner();
            String::from_utf8(reply.fields[0].value.clone()).unwrap()
        };
        assert_eq!(from().await, "a replica");
        assert_eq!(replica.stand_ins.swap(0, Ordering::SeqCst), 1);
        master.out_of_reach.store(false, Ordering::SeqCst);

        assert_eq!(from().await, "the master", "{first_check_fails:?}");
        assert_eq!(master.reads.load(Ordering::SeqCst), 2);
        assert_eq!(replica.stand_ins.load(Ordering::SeqCst), 0);
    }
}

/// Has many reads and a health check under way on a connection to a living master, and breaks it
/// `breaks` times in a row, over and over again. The replica has lost the master as well and would stand
/// in, with an old value.
async fn only_the_master_answers(rounds: usize, breaks: usize) {
    // The replica does not stop before the test ends.
    let cluster = Cluster::start(&Setup::new(2, true, LEASE * 40)).await;
    let [a, b] = &cluster.pods[..] else {
        unreachable!()
    };
    let asked = cluster.other.as_ref().unwrap().addr();
    let key = key_of("d:", 0, 0);
    set(a.direct, &key, &[("n", "old")]).await.unwrap();
    cluster.replicated().await;
    a.stream.close();
    wait_until("the replica to lose its master", || !b.node.is_synced()).await;
    let client = typed(asked).await;
    let value = async || {
        let request = pb::HashGetRequest {
            key: key.clone(),
            field: "n".to_owned(),
        };
        let reply = client.clone().hash_get(request).await.unwrap();
        String::from_utf8(reply.into_inner().value).unwrap()
    };

    for round in 0..rounds {
        let new = format!("new {round}");
        set(a.direct, &key, &[("n", &new)]).await.unwrap();
        // Out of reach, once its connections are closed: the replica stands in.
        a.calls.close();
        let closed = Instant::now();
        while value().await != "old" {
            assert!(closed.elapsed() < LEASE, "round {round}: not out of reach");
        }

        // The master gets what is sent to it, and its answers do not arrive.
        a.calls.stall_new_ones_after(0);
        a.calls.open();
        while TcpStream::connect(a.addr()).await.is_err() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let cut = async {
            for left in (0..breaks).rev() {
                tokio::time::sleep(Duration::from_millis(30)).await;
                if left == 0 {
                    a.calls.stall_new_ones_after(u64::MAX);
                }
                // The connections there are break, and new ones are taken all the time.
                a.calls.open();
            }
        };
        let reads = futures::future::join_all((0..100).map(|_| value()));
        let ((), answers) = tokio::join!(cut, reads);
        let old = answers.iter().filter(|&answer| *answer != new).count();
        assert_eq!(old, 0, "round {round}: a replica stood in");
    }
    assert!(!b.node.is_synced() && !b.node.is_master());
}

/// Now and then a health check that follows the break goes out on the same connection while that ends,
/// and fails too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_replica_stands_in_while_the_connection_to_a_living_master_ends() {
    only_the_master_answers(150, 1).await;
}

/// The health check that follows the break is always lost, with the next connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_replica_stands_in_while_connections_to_a_living_master_break_again() {
    only_the_master_answers(5, 2).await;
}
