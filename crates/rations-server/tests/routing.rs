//! Partitions and routing over real servers in one process: 3 partitions of 2
//! pods each, an in-memory lease per partition, no live cluster. Each pod runs on a runtime
//! of its own, so "killing" a pod drops its sockets and tasks for real.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use proptest::prelude::*;
use proptest::test_runner::{Config as ProptestConfig, TestCaseError, TestRunner};
use rations::db::{Config, Database};
use rations_server::pb::admin_client::AdminClient;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::internal_client::InternalClient;
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{self, group_sort, projection, Acks};
use rations_server::{
    follow_master, partition_of, run_election, serve, slot_of, AckConfig, AckLevel, ElectionConfig,
    Holder, MemoryElector, MemorySlotStore, Node, Replaced, Router, RouterConfig, SlotStore,
    SlotTable, SLOTS,
};
use tokio::runtime::{Builder, Runtime};
use tonic::transport::Channel;
use tonic::{Code, Request, Status};

const PARTITIONS: usize = 3;
const REPLICAS: usize = 2;
const LEASE: Duration = Duration::from_millis(900);
const RENEW: Duration = Duration::from_millis(100);
/// How long a master that is about to be killed goes on without renewing: its replicas report a
/// few times meanwhile, so their verdicts name its last renewal. A master that dies before that is
/// not replaced (docs/SPEC.md, section 8.3).
const SETTLE: Duration = Duration::from_millis(300);

/// One pod with a runtime of its own.
struct Pod {
    partition: u32,
    name: String,
    node: Arc<Node>,
    router: Arc<Router>,
    addr: SocketAddr,
    runtime: Option<Runtime>,
    election: tokio::task::AbortHandle,
}

impl Pod {
    /// Stops the pod for good: its runtime, with every task and connection, is dropped.
    fn kill(&mut self) {
        self.election.abort();
        if self.runtime.is_some() && self.node.is_master() {
            std::thread::sleep(SETTLE);
        }
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }

    fn database(&self) -> &Database {
        self.node.database()
    }
}

struct Cluster {
    pods: Vec<Pod>,
    /// Where the pods read a newer slot table when they learn of one; nobody follows it.
    store: Arc<MemorySlotStore>,
}

fn acks() -> AckConfig {
    AckConfig {
        default_acks: AckLevel::Leader,
        min_insync_replicas: 1,
        replica_lag_max: Duration::from_secs(5),
        ack_timeout: Duration::from_secs(2),
    }
}

impl Cluster {
    /// Starts `PARTITIONS` partitions of `REPLICAS` pods and waits until every partition has
    /// a master and a replica that is in sync.
    async fn start() -> Self {
        Self::start_with(None).await
    }

    /// As [`start`](Self::start), with the partition of each slot.
    async fn start_with(slots: Option<Vec<u32>>) -> Self {
        // Bind every port first: each pod needs the addresses of all the others.
        let mut listeners = Vec::new();
        for _ in 0..PARTITIONS * REPLICAS {
            listeners.push(std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        }
        let addrs: Vec<SocketAddr> = listeners.iter().map(|l| l.local_addr().unwrap()).collect();
        let peers: Vec<Vec<String>> = (0..PARTITIONS)
            .map(|p| {
                (0..REPLICAS)
                    .map(|r| addrs[p * REPLICAS + r].to_string())
                    .collect()
            })
            .collect();
        let store = Arc::new(MemorySlotStore::default());
        let mut pods = Vec::new();
        for (p, lease) in (0..PARTITIONS)
            .map(|_| MemoryElector::new(LEASE))
            .enumerate()
        {
            for r in 0..REPLICAS {
                let at = p * REPLICAS + r;
                let name = format!("p{p}-{r}");
                let runtime = Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .unwrap();
                let guard = runtime.enter();
                let mut layout = RouterConfig::new(p as u32, peers.clone());
                layout.retry_delay = Duration::from_millis(250);
                layout.slots = slots.clone();
                let router = Router::new(layout).unwrap();
                let router = Arc::new(router.with_store(Arc::clone(&store) as _));
                let node = Arc::new(
                    Node::elected(
                        Database::new(Config {
                            log_enabled: true,
                            ..Config::default()
                        }),
                        &name,
                    )
                    .with_router(Arc::clone(&router))
                    .with_ack_config(acks()),
                );
                let std_listener = listeners.remove(0);
                std_listener.set_nonblocking(true).unwrap();
                let listener = tokio::net::TcpListener::from_std(std_listener).unwrap();
                drop(guard);
                let serving = Arc::clone(&node);
                runtime.spawn(async move {
                    let _ = serve(serving, listener, std::future::pending()).await;
                });
                let election = runtime.spawn(run_election(
                    Arc::clone(&node),
                    Arc::clone(&lease) as _,
                    Holder::new(&name, addrs[at].to_string()),
                    ElectionConfig {
                        lease_duration: LEASE,
                        renew_interval: RENEW,
                        orphan_restore_after: Duration::from_secs(3600),
                    },
                ));
                let election = election.abort_handle();
                runtime.spawn(follow_master(Arc::clone(&node)));
                pods.push(Pod {
                    partition: p as u32,
                    name,
                    node,
                    router,
                    addr: addrs[at],
                    runtime: Some(runtime),
                    election,
                });
            }
        }
        let cluster = Self { pods, store };
        wait_until(
            "every partition to have a master and an eligible replica",
            || {
                (0..PARTITIONS as u32).all(|p| {
                    let pods = cluster.of(p);
                    pods.iter().filter(|x| x.node.is_master()).count() == 1
                        && pods
                            .iter()
                            .all(|x| x.node.is_master() || x.node.is_eligible())
                })
            },
        )
        .await;
        cluster
    }

    fn of(&self, partition: u32) -> Vec<&Pod> {
        self.pods
            .iter()
            .filter(|p| p.partition == partition && p.runtime.is_some())
            .collect()
    }

    fn master(&self, partition: u32) -> &Pod {
        self.of(partition)
            .into_iter()
            .find(|p| p.node.is_master())
            .expect("a master")
    }

    fn alive(&self) -> Vec<&Pod> {
        self.pods.iter().filter(|p| p.runtime.is_some()).collect()
    }
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn data(addr: SocketAddr) -> DataClient<Channel> {
    DataClient::connect(format!("http://{addr}")).await.unwrap()
}

async fn admin(addr: SocketAddr) -> AdminClient<Channel> {
    AdminClient::connect(format!("http://{addr}"))
        .await
        .unwrap()
}

fn field(name: &str, value: &str) -> pb::Field {
    pb::Field {
        name: name.into(),
        value: value.as_bytes().to_vec(),
    }
}

fn schema() -> Vec<pb::FieldDef> {
    vec![
        pb::FieldDef {
            name: "tag".into(),
            r#type: pb::FieldType::Text as i32,
        },
        pb::FieldDef {
            name: "size".into(),
            r#type: pb::FieldType::Numeric as i32,
        },
        pb::FieldDef {
            name: "price".into(),
            r#type: pb::FieldType::Numeric as i32,
        },
    ]
}

/// A record: optional `tag`, `size` and `price` (in quarters), so values tie often.
#[derive(Clone, Debug)]
struct Rec {
    key: String,
    tag: Option<u8>,
    size: Option<u8>,
    price: Option<i32>,
}

impl Rec {
    fn batch_record(&self) -> pb::BatchRecord {
        let mut fields = Vec::new();
        if let Some(t) = self.tag {
            fields.push(field("tag", &format!("t{t}")));
        }
        if let Some(s) = self.size {
            fields.push(field("size", &s.to_string()));
        }
        if let Some(p) = self.price {
            fields.push(field("price", &(f64::from(p) / 4.0).to_string()));
        }
        pb::BatchRecord {
            key: self.key.clone(),
            fields,
            ttl_ms: None,
        }
    }
}

/// A small deterministic generator, so the data is the same on every run.
fn records(count: usize) -> Vec<Rec> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = move |modulo: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % modulo
    };
    (0..count)
        .map(|i| Rec {
            key: format!("k{i}"),
            tag: (next(5) != 0).then(|| next(4) as u8),
            size: (next(5) != 0).then(|| next(3) as u8),
            price: (next(5) != 0).then(|| next(80) as i32 - 40),
        })
        .collect()
}

async fn write_batch(
    client: &mut DataClient<Channel>,
    batch: Vec<pb::WriteBatchRequest>,
) -> pb::WriteBatchResponse {
    client
        .write_batch(tokio_stream::iter(batch))
        .await
        .unwrap()
        .into_inner()
}

fn batch_of(records: &[Rec]) -> pb::WriteBatchRequest {
    pb::WriteBatchRequest {
        collection: "items".into(),
        records: records.iter().map(Rec::batch_record).collect(),
        acks: Acks::Leader as i32,
    }
}

// ------------------------------------------------------------------ query shapes

/// Group-by field picks, reducer picks and group sort picks (`true`: descending).
type GroupShape = (Vec<u8>, Vec<u8>, Vec<(u8, bool)>);

#[derive(Clone, Debug)]
struct Shape {
    filter: (u8, u8, i32),
    sort: Vec<(u8, bool)>,
    group: Option<GroupShape>,
    offset: u64,
    limit: Option<u64>,
    projection: u8,
}

fn shape() -> impl Strategy<Value = Shape> {
    (
        (0u8..6, 0u8..4, -40i32..40),
        proptest::collection::vec((0u8..3, any::<bool>()), 0..3),
        proptest::option::of((
            proptest::collection::vec(0u8..2, 0..3),
            proptest::collection::vec(0u8..5, 0..5),
            proptest::collection::vec((0u8..6, any::<bool>()), 0..3),
        )),
        0u64..8,
        proptest::option::of(0u64..12),
        0u8..4,
    )
        .prop_map(|(filter, sort, group, offset, limit, projection)| Shape {
            filter,
            sort,
            group,
            offset,
            limit,
            projection,
        })
}

fn f_eq(field: &str, value: &str) -> pb::Filter {
    pb::Filter {
        kind: Some(pb::filter::Kind::Eq(pb::EqFilter {
            field: field.into(),
            value: value.as_bytes().to_vec(),
        })),
    }
}

fn f_list(filters: Vec<pb::Filter>) -> pb::FilterList {
    pb::FilterList { filters }
}

fn filter(choice: u8, tag: u8, bound: i32) -> pb::Filter {
    use pb::filter::Kind;
    let kind = match choice % 6 {
        0 => Kind::MatchAll(true),
        1 => return f_eq("tag", &format!("t{tag}")),
        2 => Kind::Range(pb::RangeFilter {
            field: "price".into(),
            min: Some(pb::Bound {
                kind: Some(pb::bound::Kind::Inclusive(f64::from(bound) / 4.0)),
            }),
            max: None,
        }),
        3 => Kind::AllOf(f_list(vec![
            pb::Filter {
                kind: Some(Kind::Exists("size".into())),
            },
            f_eq("tag", &format!("t{tag}")),
        ])),
        4 => Kind::Negated(Box::new(pb::Filter {
            kind: Some(Kind::Missing("price".into())),
        })),
        _ => Kind::AnyOf(f_list(vec![
            f_eq("tag", &format!("t{tag}")),
            pb::Filter {
                kind: Some(Kind::Missing("size".into())),
            },
        ])),
    };
    pb::Filter { kind: Some(kind) }
}

fn order(desc: bool) -> i32 {
    if desc {
        pb::Order::Desc as i32
    } else {
        pb::Order::Asc as i32
    }
}

fn request(shape: &Shape, preference: pb::ReadPreference) -> pb::QueryRequest {
    let (choice, tag, bound) = shape.filter;
    let mut req = pb::QueryRequest {
        collection: "items".into(),
        filter: Some(filter(choice, tag, bound)),
        offset: shape.offset,
        limit: shape.limit,
        read_preference: preference as i32,
        ..Default::default()
    };
    req.projection = match shape.projection {
        0 => None,
        1 => Some(pb::Projection {
            kind: Some(projection::Kind::KeysOnly(true)),
        }),
        2 => Some(pb::Projection {
            kind: Some(projection::Kind::Fields(pb::FieldList {
                names: vec!["price".into(), "tag".into()],
            })),
        }),
        _ => Some(pb::Projection {
            kind: Some(projection::Kind::CountOnly(true)),
        }),
    };
    if let Some((by, reducers, sorts)) = &shape.group {
        let fields = ["tag", "size"];
        let by: Vec<String> = by.iter().map(|&b| fields[usize::from(b)].into()).collect();
        req.reducers = reducers
            .iter()
            .map(|&r| {
                let (kind, field) = match r {
                    0 => (pb::reducer::Kind::Count, ""),
                    1 => (pb::reducer::Kind::Sum, "price"),
                    2 => (pb::reducer::Kind::Min, "size"),
                    3 => (pb::reducer::Kind::Max, "price"),
                    _ => (pb::reducer::Kind::Avg, "price"),
                };
                pb::Reducer {
                    kind: kind as i32,
                    field: field.into(),
                }
            })
            .collect();
        for &(key, desc) in sorts {
            let key = usize::from(key);
            let key = if key < by.len() {
                group_sort::Key::Field(by[key].clone())
            } else if key - by.len() < req.reducers.len() {
                group_sort::Key::Reducer((key - by.len()) as u32)
            } else {
                continue;
            };
            req.group_sort.push(pb::GroupSort {
                key: Some(key),
                order: order(desc),
            });
        }
        req.group_by = by;
    } else {
        let fields = ["tag", "size", "price"];
        req.sort = shape
            .sort
            .iter()
            .map(|&(field, desc)| pb::SortField {
                field: fields[usize::from(field)].into(),
                order: order(desc),
            })
            .collect();
    }
    req
}

type RowView = (String, Vec<(String, Vec<u8>)>);

fn sorted_rows(rows: &[pb::Row]) -> Vec<RowView> {
    let mut out: Vec<_> = rows
        .iter()
        .map(|row| {
            let mut fields: Vec<_> = row
                .fields
                .iter()
                .map(|f| (f.name.clone(), f.value.clone()))
                .collect();
            fields.sort();
            (row.key.clone(), fields)
        })
        .collect();
    out.sort();
    out
}

/// The query on every pod of the cluster against the same query on one database holding
/// every record.
async fn check(
    cluster: &Cluster,
    whole: &DataClient<Channel>,
    shape: &Shape,
    preference: pb::ReadPreference,
) -> Result<(), String> {
    let mut whole = whole.clone();
    let req = request(shape, preference);
    // A grouped or sorted result has one exact order; an unsorted one has none.
    let exact = !req.sort.is_empty() || !req.group_by.is_empty() || !req.reducers.is_empty();
    let mut expected = whole
        .query(req.clone())
        .await
        .map_err(|e| e.to_string())?
        .into_inner();
    expected.generations.clear();
    let everything = whole
        .query(pb::QueryRequest {
            offset: 0,
            limit: None,
            ..req.clone()
        })
        .await
        .map_err(|e| e.to_string())?
        .into_inner();
    let all = sorted_rows(&everything.rows);
    for pod in cluster.alive() {
        let mut got = data(pod.addr)
            .await
            .query(req.clone())
            .await
            .map_err(|e| format!("{}: {e}", pod.name))?
            .into_inner();
        // Every partition the query touched reports its generation.
        let partitions: Vec<u32> = got.generations.iter().map(|g| g.partition).collect();
        if partitions != [0, 1, 2] {
            return Err(format!("{}: generations of {partitions:?}", pod.name));
        }
        got.generations.clear();
        if exact {
            if got != expected {
                return Err(format!("{}: {got:?} != {expected:?}", pod.name));
            }
            continue;
        }
        // Unsorted: row order is unspecified, and with a limit so is the page; the total and
        // the page size are exact, and the rows are rows of the full result.
        if got.total != expected.total || got.rows.len() != expected.rows.len() {
            return Err(format!("{}: total or page size differs", pod.name));
        }
        for row in sorted_rows(&got.rows) {
            if !all.contains(&row) {
                return Err(format!("{}: {row:?} is not a match", pod.name));
            }
        }
        if shape.offset == 0 && shape.limit.is_none() && sorted_rows(&got.rows) != all {
            return Err(format!("{}: rows differ", pod.name));
        }
    }
    Ok(())
}

/// A standalone single-partition server holding every record: the reference.
async fn reference(records: &[Rec]) -> DataClient<Channel> {
    let node = Arc::new(Node::new(Database::new(Config::default()), "whole"));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = serve(node, listener, std::future::pending()).await;
    });
    admin(addr)
        .await
        .create_collection(pb::CreateCollectionRequest {
            name: "items".into(),
            schema: schema(),
        })
        .await
        .unwrap();
    let mut client = data(addr).await;
    write_batch(&mut client, vec![batch_of(records)]).await;
    client
}

#[test]
fn every_query_through_any_pod_equals_one_database_holding_all_records() {
    let client_runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let all = records(240);
    let (mut cluster, whole) = client_runtime.block_on(async {
        let cluster = Cluster::start().await;
        // Created through one pod: it reaches every partition.
        let created = admin(cluster.pods[3].addr)
            .await
            .create_collection(pb::CreateCollectionRequest {
                name: "items".into(),
                schema: schema(),
            })
            .await
            .unwrap()
            .into_inner();
        assert!(created.created);
        let partitions: Vec<u32> = created.generations.iter().map(|g| g.partition).collect();
        assert_eq!(partitions, [0, 1, 2]);
        // Written through a replica pod, in a few batches, so records are split by
        // partition and forwarded.
        let mut client = data(cluster.pods[1].addr).await;
        for chunk in all.chunks(70) {
            let reply = write_batch(&mut client, vec![batch_of(chunk)]).await;
            assert_eq!(reply.written, chunk.len() as u64);
            assert!(reply.rejected.is_empty());
        }
        let whole = reference(&all).await;
        (cluster, whole)
    });
    // Every record is only in the partition its key hashes to, on every pod of it.
    client_runtime.block_on(async {
        wait_until("replicas to hold their partition", || {
            cluster.pods.iter().all(|pod| {
                let items = pod.database().collection("items");
                let want = all
                    .iter()
                    .filter(|r| partition_of(&r.key, PARTITIONS as u32) == pod.partition)
                    .count();
                items.is_ok_and(|c| c.len() == want)
            })
        })
        .await;
    });
    let mut runner = TestRunner::new(ProptestConfig {
        cases: 40,
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    let result = runner.run(&shape(), |shape| {
        client_runtime
            .block_on(check(&cluster, &whole, &shape, pb::ReadPreference::Master))
            .map_err(TestCaseError::fail)
    });
    if let Err(e) = result {
        panic!("{e}");
    }
    // Reads that may come from replicas give the same answers once they are in sync.
    let replica_ok = runner.run(&shape(), |shape| {
        client_runtime
            .block_on(check(
                &cluster,
                &whole,
                &shape,
                pb::ReadPreference::ReplicaOk,
            ))
            .map_err(TestCaseError::fail)
    });
    if let Err(e) = replica_ok {
        panic!("{e}");
    }
    for pod in &mut cluster.pods {
        pod.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn any_pod_answers_alike_and_reports_the_generation_of_every_partition_it_touched() {
    let mut cluster = Cluster::start().await;
    admin(cluster.pods[0].addr)
        .await
        .create_collection(pb::CreateCollectionRequest {
            name: "items".into(),
            schema: schema(),
        })
        .await
        .unwrap();
    let all = records(60);

    // A write sent to a replica of the wrong partition lands in the owner's master, and a
    // single-key response reports only that partition.
    let replica_of_2 = cluster
        .of(2)
        .into_iter()
        .find(|p| !p.node.is_master())
        .unwrap();
    let key = all.iter().find(|r| partition_of(&r.key, 3) == 0).unwrap();
    let reply = data(replica_of_2.addr)
        .await
        .insert(pb::InsertRequest {
            collection: "items".into(),
            key: key.key.clone(),
            fields: vec![field("tag", "t1")],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        reply
            .generations
            .iter()
            .map(|g| g.partition)
            .collect::<Vec<_>>(),
        [0]
    );
    assert!(cluster
        .master(0)
        .database()
        .collection("items")
        .unwrap()
        .get(&key.key)
        .is_some());
    assert!(cluster
        .master(1)
        .database()
        .collection("items")
        .unwrap()
        .get(&key.key)
        .is_none());
    assert!(cluster
        .master(2)
        .database()
        .collection("items")
        .unwrap()
        .get(&key.key)
        .is_none());

    // A batch that spans partitions reports each of them, and rejected records keep their
    // position in the client's stream.
    let mut bad = batch_of(&all);
    bad.records[7].fields = vec![field("size", "not a number")];
    let bad_key = bad.records[7].key.clone();
    let reply = write_batch(&mut data(cluster.pods[2].addr).await, vec![bad]).await;
    assert_eq!(reply.written, all.len() as u64 - 1);
    assert_eq!(reply.rejected.len(), 1);
    assert_eq!(
        (reply.rejected[0].index, reply.rejected[0].key.as_str()),
        (7, bad_key.as_str())
    );
    assert_eq!(
        reply
            .generations
            .iter()
            .map(|g| g.partition)
            .collect::<Vec<_>>(),
        [0, 1, 2]
    );

    // Every pod gives the same answer to the same reads.
    let mut answers = Vec::new();
    for pod in cluster.alive() {
        let mut client = data(pod.addr).await;
        let count = client
            .count(pb::CountRequest {
                collection: "items".into(),
                filter: Some(f_eq("tag", "t1")),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(count.generations.len(), 3, "{}", pod.name);
        let got = client
            .get(pb::GetRequest {
                collection: "items".into(),
                key: "k3".into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let exists = client
            .exists(pb::ExistsRequest {
                collection: "items".into(),
                key: "missing".into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        let listed = admin(pod.addr)
            .await
            .list_collections(pb::ListCollectionsRequest {})
            .await
            .unwrap()
            .into_inner();
        let status = admin(pod.addr)
            .await
            .cluster_status(pb::ClusterStatusRequest::default())
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            status
                .partitions
                .iter()
                .map(|p| p.partition)
                .collect::<Vec<_>>(),
            [0, 1, 2],
            "{}",
            pod.name
        );
        answers.push((
            count.count,
            got.found,
            got.fields,
            exists.exists,
            listed.names,
        ));
    }
    assert!(
        answers.windows(2).all(|pair| pair[0] == pair[1]),
        "{answers:?}"
    );

    // Dropping a collection reaches every partition.
    let dropped = admin(cluster.pods[5].addr)
        .await
        .drop_collection(pb::DropCollectionRequest {
            name: "items".into(),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(dropped.dropped);
    wait_until("replicas to drop it", || {
        cluster
            .alive()
            .iter()
            .all(|p| p.database().collection("items").is_err())
    })
    .await;
    let missing = data(cluster.pods[0].addr)
        .await
        .count(pb::CountRequest {
            collection: "items".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(missing.code(), Code::NotFound);
    for pod in &mut cluster.pods {
        pod.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn when_a_partitions_master_dies_writes_resume_after_about_one_lease_period() {
    let mut cluster = Cluster::start().await;
    admin(cluster.pods[0].addr)
        .await
        .create_collection(pb::CreateCollectionRequest {
            name: "items".into(),
            schema: schema(),
        })
        .await
        .unwrap();
    // Keys of partition 1, written through a pod of partition 0 (so every write is forwarded).
    let keys: Vec<String> = (0..)
        .map(|i| format!("w{i}"))
        .filter(|k| partition_of(k, 3) == 1)
        .take(2000)
        .collect();
    let entry = cluster.of(0)[0].addr;
    let mut client = data(entry).await;
    let insert = |key: &str| pb::InsertRequest {
        collection: "items".into(),
        key: key.into(),
        fields: vec![field("tag", "t0")],
        ..Default::default()
    };
    for key in keys.iter().take(50) {
        client.insert(insert(key)).await.unwrap();
    }
    wait_until("the replica of partition 1 to catch up", || {
        cluster.of(1).iter().all(|p| {
            p.database()
                .collection("items")
                .is_ok_and(|c| c.len() >= 50)
        })
    })
    .await;
    let generation_before = cluster.master(1).node.generation();

    // The master of partition 1 dies in the middle of the traffic.
    let killed = cluster.master(1).name.clone();
    let killed_at = Instant::now();
    cluster
        .pods
        .iter_mut()
        .find(|p| p.name == killed)
        .unwrap()
        .kill();
    // Clients retry until a write goes through.
    let mut acked = Vec::new();
    let mut resumed = None;
    for key in keys.iter().skip(50) {
        loop {
            assert!(
                killed_at.elapsed() < Duration::from_secs(20),
                "writes never resumed"
            );
            match client.insert(insert(key)).await {
                Ok(reply) => {
                    resumed.get_or_insert_with(|| killed_at.elapsed());
                    acked.push((key.clone(), reply.into_inner().generations));
                    break;
                }
                Err(status) => {
                    // A write that met a dying pod may have no clear outcome: retry it.
                    assert!(
                        matches!(
                            status.code(),
                            Code::Unavailable | Code::Unknown | Code::Cancelled
                        ),
                        "{status}"
                    );
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
        if acked.len() >= 20 {
            break;
        }
    }
    let resumed = resumed.expect("writes resumed");
    // The lease must run out first; a retry or two and the election tick come on top.
    assert!(
        resumed >= LEASE / 3 && resumed <= LEASE + RENEW + Duration::from_millis(1500),
        "writes resumed after {resumed:?} (lease {LEASE:?})"
    );
    // Responses after the failover carry the new generation of partition 1 only.
    for (_, generations) in &acked {
        assert_eq!(generations.len(), 1);
        assert_eq!(generations[0].partition, 1);
        assert_eq!(generations[0].generation, generation_before + 1);
    }
    let new_master = cluster.master(1);
    assert_ne!(new_master.name, killed);
    for (key, _) in &acked {
        assert!(new_master
            .database()
            .collection("items")
            .unwrap()
            .get(key)
            .is_some());
    }
    // Reads and fan-out queries still work with a partition down to one pod.
    let count = client
        .count(pb::CountRequest {
            collection: "items".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(count.count >= 50 + acked.len() as u64);
    for pod in &mut cluster.pods {
        pod.kill();
    }
}

/// Creates the collection `items` through the first pod, and returns the partitions it is in.
async fn create_items(cluster: &Cluster) -> Vec<u32> {
    let request = pb::CreateCollectionRequest {
        name: "items".into(),
        schema: schema(),
    };
    let mut admin = admin(cluster.pods[0].addr).await;
    let reply = admin.create_collection(request).await.unwrap().into_inner();
    reply.generations.iter().map(|g| g.partition).collect()
}

/// The keys of the hashes that match `pattern` and those a search of the index `docs` finds,
/// both sorted, through the pod at `addr`.
async fn listed_and_found(addr: SocketAddr, pattern: &str) -> (Vec<String>, Vec<String>) {
    let mut client = RationsClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let request = pb::ListKeysRequest {
        pattern: pattern.into(),
    };
    let mut listed = client.list_keys(request).await.unwrap().into_inner().keys;
    listed.sort();
    let request = pb::SearchRequest {
        index: "docs".into(),
        query: "*".into(),
        limit: Some(pb::SearchLimit {
            offset: 0,
            count: 1000,
        }),
        ..Default::default()
    };
    let reply = client.search(request).await.unwrap().into_inner();
    let mut found: Vec<String> = reply.documents.into_iter().map(|d| d.key).collect();
    found.sort();
    assert_eq!(reply.total, found.len() as u64);
    (listed, found)
}

/// Creates the index `docs` over `doc:` and writes `count` hashes of it through every pod in
/// turn: their keys, sorted.
async fn index_docs(cluster: &Cluster, count: usize) -> Vec<String> {
    let mut clients = Vec::new();
    for pod in &cluster.pods {
        clients.push(
            RationsClient::connect(format!("http://{}", pod.addr))
                .await
                .unwrap(),
        );
    }
    let request = pb::CreateIndexRequest {
        name: "docs".into(),
        prefixes: vec!["doc:".into()],
        fields: vec![pb::IndexField {
            name: "tag".into(),
            r#type: pb::IndexFieldType::Tag as i32,
            ..Default::default()
        }],
        ..Default::default()
    };
    clients[0].create_index(request).await.unwrap();
    let mut keys = Vec::new();
    for i in 0..count {
        let key = format!("doc:{i}");
        let at = i % clients.len();
        let request = pb::HashSetRequest {
            key: key.clone(),
            fields: vec![field("tag", "t1")],
        };
        clients[at].hash_set(request).await.unwrap();
        keys.push(key);
    }
    keys.sort();
    keys
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_uneven_slot_table_routes_every_key() {
    // Partition 2 has a twentieth of the slots, partition 0 half of them.
    let slots: Vec<u32> = (0..SLOTS)
        .map(|slot| match slot {
            0..252 => 2,
            252..2772 => 0,
            _ => 1,
        })
        .collect();
    let mut cluster = Cluster::start_with(Some(slots.clone())).await;
    assert_eq!(create_items(&cluster).await, [0, 1, 2]);
    let all = records(600);
    let mut client = data(cluster.pods[1].addr).await;
    for chunk in all.chunks(70) {
        let reply = write_batch(&mut client, vec![batch_of(chunk)]).await;
        assert_eq!(reply.written, chunk.len() as u64);
    }
    // Each record is in the partition of its slot, and in no other.
    let mut held = [0usize; PARTITIONS];
    for record in &all {
        let owner = slots[slot_of(&record.key) as usize];
        held[owner as usize] += 1;
        for partition in 0..PARTITIONS as u32 {
            let master = cluster.master(partition);
            let items = master.database().collection("items").unwrap();
            assert_eq!(
                items.exists(&record.key),
                partition == owner,
                "{} in {partition}",
                record.key
            );
        }
    }
    assert!(
        held.iter().all(|&n| n > 0) && held[2] < held[0] / 2,
        "{held:?}"
    );
    // Every pod answers like one database that holds all records.
    let whole = reference(&all).await;
    let plain = Shape {
        filter: (0, 0, 0),
        sort: vec![],
        group: None,
        offset: 0,
        limit: None,
        projection: 0,
    };
    let shapes = [
        plain.clone(),
        Shape {
            filter: (1, 1, 0),
            sort: vec![(2, true), (0, false)],
            offset: 3,
            limit: Some(10),
            ..plain.clone()
        },
        Shape {
            group: Some((vec![0], vec![0, 1, 4], vec![(0, false)])),
            ..plain.clone()
        },
        Shape {
            projection: 3,
            ..plain
        },
    ];
    for shape in &shapes {
        check(&cluster, &whole, shape, pb::ReadPreference::Master)
            .await
            .unwrap();
    }
    for pod in cluster.alive() {
        let mut client = data(pod.addr).await;
        for record in all.iter().step_by(37) {
            let request = pb::GetRequest {
                collection: "items".into(),
                key: record.key.clone(),
                ..Default::default()
            };
            assert!(client.get(request).await.unwrap().into_inner().found);
        }
    }
    // Hashes of an index: listed and found once each, through any pod.
    let docs = index_docs(&cluster, 200).await;
    for pod in cluster.alive() {
        let (listed, found) = listed_and_found(pod.addr, "doc:*").await;
        assert_eq!((&listed, &found), (&docs, &docs), "{}", pod.name);
    }
    for pod in &mut cluster.pods {
        pod.kill();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_partition_without_a_slot_is_asked_for_no_key() {
    // Partition 0 has no slot, so the index definitions are read from another one too.
    let slots = (0..SLOTS).map(|slot| 1 + slot % 2).collect();
    let mut cluster = Cluster::start_with(Some(slots)).await;
    assert_eq!(create_items(&cluster).await, [1, 2]);
    // A half-made copy there must not be counted.
    cluster
        .master(0)
        .database()
        .create_collection("items", rations::schema::Schema::new())
        .unwrap()
        .insert("copied", &[("tag", b"t1".as_slice())])
        .unwrap();
    let all = records(60);
    let mut client = data(cluster.pods[0].addr).await;
    write_batch(&mut client, vec![batch_of(&all)]).await;
    let request = pb::CountRequest {
        collection: "items".into(),
        ..Default::default()
    };
    let count = client.count(request).await.unwrap().into_inner();
    assert_eq!(count.count, all.len() as u64);
    let docs = index_docs(&cluster, 40).await;
    for pod in cluster.alive() {
        let (listed, found) = listed_and_found(pod.addr, "doc:*").await;
        assert_eq!((&listed, &found), (&docs, &docs), "{}", pod.name);
    }
    // Its pods still show in the status.
    let mut admin = admin(cluster.pods[2].addr).await;
    let status = admin.cluster_status(pb::ClusterStatusRequest::default());
    assert_eq!(status.await.unwrap().into_inner().partitions.len(), 3);
    for pod in &mut cluster.pods {
        pod.kill();
    }
}

// ------------------------------------------------------------------ pods with different tables

const VERSION_HEADER: &str = "x-rations-table-version";

/// The slots of a cluster whose partition `owner` (0 or 1) holds two thirds of them, the other of
/// the two none, and partition 2 the rest.
fn slots_with(owner: u32) -> Vec<u32> {
    (0..SLOTS)
        .map(|slot| if slot % 3 == 2 { 2 } else { owner })
        .collect()
}

impl Cluster {
    /// The next slot table, with these slots: in the store, and in use by the pods of the `told`
    /// partitions only.
    async fn next_table(&self, slots: Vec<u32>, told: &[u32]) -> SlotTable {
        let held = self.store.read().await.unwrap();
        let first = self.pods[0].router.table();
        let before = held.as_ref().map_or(first.version(), SlotTable::version);
        let next = SlotTable::new(before + 1, slots, first.pods().to_vec()).unwrap();
        let read = held.map(|table| table.version());
        let replaced = self.store.replace(read, &next).await.unwrap();
        assert_eq!(replaced, Replaced::Written);
        self.tell(&next, told);
        next
    }

    fn tell(&self, table: &SlotTable, told: &[u32]) {
        for pod in self.pods.iter().filter(|p| told.contains(&p.partition)) {
            let _guard = pod.runtime.as_ref().unwrap().enter();
            // A replica may have learnt it already, from the stream of its master.
            pod.router.set_table(table.clone()).unwrap();
            assert_eq!(*pod.router.table(), *table);
        }
    }

    /// The partitions whose master stores `key`, in `items` or as a hash, hidden or not: these tests
    /// give slots back, and what is hidden then follows the table a moment later.
    fn holding(&self, key: &str) -> Vec<u32> {
        let holds = |database: &Database| {
            let names = database.list_collections();
            let mut all = names.iter().filter_map(|n| database.collection(n).ok());
            all.any(|c| c.with_leaving().exists(key))
        };
        (0..PARTITIONS as u32)
            .filter(|&p| holds(self.master(p).database()))
            .collect()
    }
}

/// `message` as another pod forwards it, with the version of its slot table if it sends one.
fn forwarded<T>(message: T, version: Option<u64>) -> Request<T> {
    let mut request = Request::new(message);
    let metadata = request.metadata_mut();
    metadata.insert("x-rations-forwarded", "1".parse().unwrap());
    if let Some(version) = version {
        metadata.insert(VERSION_HEADER, version.into());
    }
    request
}

/// A key like `name` that is not in partition 2 by [`slots_with`].
fn moving(name: &str) -> String {
    (0..)
        .map(|i| format!("doc:{name}:{i}"))
        .find(|key| slot_of(key) % 3 != 2)
        .unwrap()
}

/// A key like `name` that is in partition 2 by [`slots_with`].
fn staying(name: &str) -> String {
    (0..)
        .map(|i| format!("doc:{name}:{i}"))
        .find(|key| slot_of(key) % 3 == 2)
        .unwrap()
}

fn insert_of(key: &str) -> pb::InsertRequest {
    pb::InsertRequest {
        collection: "items".into(),
        key: key.into(),
        fields: vec![field("tag", "t1")],
        acks: Acks::Leader as i32,
        ..Default::default()
    }
}

fn set_fields_of(key: &str) -> pb::SetFieldsRequest {
    pb::SetFieldsRequest {
        collection: "items".into(),
        key: key.into(),
        fields: vec![field("tag", "t2")],
        acks: Acks::Leader as i32,
    }
}

fn batch_with(keys: &[String]) -> pb::WriteBatchRequest {
    let record = |key: &String| pb::BatchRecord {
        key: key.clone(),
        fields: vec![field("tag", "t1")],
        ttl_ms: None,
    };
    pb::WriteBatchRequest {
        collection: "items".into(),
        records: keys.iter().map(record).collect(),
        acks: Acks::Leader as i32,
    }
}

fn hash_of(key: &str) -> pb::HashSetRequest {
    pb::HashSetRequest {
        key: key.into(),
        fields: vec![field("tag", "t1")],
    }
}

/// Writes in one of seven ways, through the pod at `addr`; returns the keys that must be stored.
async fn write_as(way: usize, addr: SocketAddr, name: &str) -> Vec<String> {
    let mut data = data(addr).await;
    let mut client = RationsClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let key = moving(name);
    let both = vec![staying(name), key.clone()];
    match way {
        0 => {
            data.insert(insert_of(&key)).await.unwrap();
        }
        1 => {
            data.set_fields(set_fields_of(&key)).await.unwrap();
        }
        2 => {
            let batch = tokio_stream::iter(vec![batch_with(&both)]);
            let reply = data.write_batch(batch).await.unwrap().into_inner();
            assert_eq!((reply.written, reply.rejected.len()), (2, 0));
            return both;
        }
        3 => {
            let reply = client.hash_set(hash_of(&key)).await.unwrap().into_inner();
            assert_eq!(reply.added, 1);
        }
        4 => {
            let entries = both.iter().map(|key| pb::HashEntry {
                key: key.clone(),
                fields: vec![field("tag", "t1")],
            });
            let request = pb::HashSetManyRequest {
                entries: entries.collect(),
            };
            let reply = client.hash_set_many(request).await.unwrap().into_inner();
            assert_eq!((reply.written, reply.new_fields), (2, 2));
            return both;
        }
        5 => {
            // All steps again with the newer table: no partition keeps an index of the first try.
            let request = || pb::CreateIndexRequest {
                name: name.into(),
                prefixes: vec![format!("doc:{name}:")],
                fields: vec![pb::IndexField {
                    name: "tag".into(),
                    r#type: pb::IndexFieldType::Tag as i32,
                    ..Default::default()
                }],
                ..Default::default()
            };
            client.create_index(request()).await.unwrap();
            let again = client.create_index(request()).await.unwrap_err();
            assert_eq!(again.code(), Code::AlreadyExists, "{again}");
            assert_eq!(again.message(), "Index already exists");
            client.hash_set(hash_of(&key)).await.unwrap();
        }
        _ => {
            // A change of every partition: those that made it are not asked again.
            let mut admin = admin(addr).await;
            let request = pb::CreateCollectionRequest {
                name: name.into(),
                schema: schema(),
            };
            let reply = admin.create_collection(request).await.unwrap().into_inner();
            assert!(reply.created);
            data.insert(insert_of(&key)).await.unwrap();
        }
    }
    vec![key]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stale_table_is_refreshed() {
    let mut cluster = Cluster::start_with(Some((0..SLOTS).map(|s| s % 3).collect())).await;
    create_items(&cluster).await;
    cluster.next_table(slots_with(1), &[0, 1, 2]).await;
    let through = cluster.of(2)[0].addr;
    for way in 0..7 {
        // The owners know the new table and the pod asked does not, or the other way round.
        for (owner, who, told) in [(0, "asked", &[0, 1][..]), (1, "owner", &[2][..])] {
            let name = format!("{who}-{way}");
            let table = cluster.next_table(slots_with(owner), told).await;
            for key in write_as(way, through, &name).await {
                assert_eq!(
                    cluster.holding(&key),
                    [table.partition_of(&key)],
                    "way {way}, {who} is old"
                );
            }
            assert_eq!(cluster.of(2)[0].router.table().version(), table.version());
            let master = cluster.master(owner);
            assert_eq!(master.router.table().version(), table.version(), "{who}");
            if way >= 5 {
                for &partition in table.holders() {
                    let database = cluster.master(partition).database();
                    assert!(database.collection(&name).is_ok(), "{name} in {partition}");
                }
            }
            // The other pods of the asked partition catch up when they are asked.
            cluster.tell_all(&table);
        }
    }

    // `DeleteKeys` counts each key once, though one part of it is sent twice.
    let keys = vec![moving("gone"), staying("gone")];
    let mut client = RationsClient::connect(format!("http://{through}"))
        .await
        .unwrap();
    for key in &keys {
        client.hash_set(hash_of(key)).await.unwrap();
    }
    let table = cluster.next_table(slots_with(0), &[0, 1]).await;
    assert_eq!(table.partition_of(&keys[0]), 0);
    set_hashes(cluster.master(0).addr, &keys[..1]).await;
    let request = pb::KeysRequest { keys };
    let reply = client.delete_keys(request).await.unwrap().into_inner();
    assert_eq!(reply.count, 2);
    for pod in &mut cluster.pods {
        pod.kill();
    }
}

impl Cluster {
    /// Gives `table` to every pod that does not have it yet.
    fn tell_all(&self, table: &SlotTable) {
        for pod in &self.pods {
            let _guard = pod.runtime.as_ref().unwrap().enter();
            pod.router.set_table(table.clone()).unwrap();
        }
    }
}

async fn internal(addr: SocketAddr) -> InternalClient<Channel> {
    InternalClient::connect(format!("http://{addr}"))
        .await
        .unwrap()
}

async fn set_hashes(addr: SocketAddr, keys: &[String]) {
    let mut client = RationsClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    for key in keys {
        client.hash_set(hash_of(key)).await.unwrap();
    }
}

/// Every write of `Data` that another pod can forward, for `key`, to the pod at `addr`.
async fn forward_each(
    addr: SocketAddr,
    key: &str,
    version: Option<u64>,
) -> Vec<Result<(), Status>> {
    let mut data = data(addr).await;
    let own = (0..)
        .map(|i| format!("own{i}"))
        .find(|k| slot_of(k).is_multiple_of(3))
        .unwrap();
    // One foreign record in a batch: none of it is stored.
    let batch = tokio_stream::iter(vec![batch_with(&[own, key.to_owned()])]);
    let delete = pb::KeyRequest {
        collection: "items".into(),
        key: key.into(),
        ..Default::default()
    };
    vec![
        data.insert(forwarded(insert_of(key), version))
            .await
            .map(drop),
        data.replace(forwarded(insert_of(key), version))
            .await
            .map(drop),
        data.set_fields(forwarded(set_fields_of(key), version))
            .await
            .map(drop),
        data.write_batch(forwarded(batch, version)).await.map(drop),
        data.delete(forwarded(delete, version)).await.map(drop),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_foreign_key_is_never_stored() {
    let mut cluster = Cluster::start_with(Some((0..SLOTS).map(|s| s % 3).collect())).await;
    create_items(&cluster).await;
    let table = cluster
        .next_table((0..SLOTS).map(|s| s % 3).collect(), &[0, 1, 2])
        .await;
    let master = cluster.master(0);
    let foreign = (0..)
        .map(|i| format!("k{i}"))
        .find(|k| table.partition_of(k) == 1)
        .unwrap();
    let own = (0..)
        .map(|i| format!("k{i}"))
        .find(|k| table.partition_of(k) == 0)
        .unwrap();
    // No version (a pod of the version before), an older one, this one, and one that is nowhere.
    for version in [None, Some(1), Some(2), Some(9)] {
        for (way, reply) in forward_each(master.addr, &foreign, version)
            .await
            .into_iter()
            .enumerate()
        {
            let refused = reply.unwrap_err();
            assert_eq!(refused.code(), Code::FailedPrecondition, "way {way}");
            assert_eq!(refused.metadata().get(VERSION_HEADER).unwrap(), "2");
        }
        assert_eq!(cluster.holding(&foreign), [0u32; 0], "{version:?}");
        let items = master.database().collection("items").unwrap();
        assert!(items.is_empty(), "{version:?}");
        for (way, reply) in forward_each(master.addr, &own, version)
            .await
            .into_iter()
            .enumerate()
        {
            reply.unwrap_or_else(|e| panic!("way {way}, {version:?}: {e}"));
        }
        // The last of them deleted it.
        let again = forwarded(insert_of(&own), version);
        data(master.addr).await.insert(again).await.unwrap();
        assert_eq!(cluster.holding(&own), [0]);
        for shard in 0..items.shard_count() {
            for key in items.scan_keys(shard, Default::default(), 100).unwrap().0 {
                items.delete(&key);
            }
        }
    }
    for pod in &mut cluster.pods {
        pod.kill();
    }
}

/// How many records each kind of call over all keys finds through the pod at `addr`.
async fn count_as(way: usize, addr: SocketAddr) -> Result<u64, Status> {
    let mut client = RationsClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    Ok(match way {
        0 => {
            let request = pb::CountRequest {
                collection: "docs".into(),
                ..Default::default()
            };
            data(addr).await.count(request).await?.into_inner().count
        }
        1 => {
            let request = pb::QueryRequest {
                collection: "docs".into(),
                ..Default::default()
            };
            let reply = data(addr).await.query(request).await?.into_inner();
            assert_eq!(reply.total, reply.rows.len() as u64);
            reply.total
        }
        2 => {
            let request = pb::SearchRequest {
                index: "docs".into(),
                query: "*".into(),
                ..Default::default()
            };
            client.search(request).await?.into_inner().total
        }
        3 => {
            let request = pb::ListKeysRequest {
                pattern: "doc:*".into(),
            };
            client.list_keys(request).await?.into_inner().keys.len() as u64
        }
        4 => {
            let count = pb::AggregateReducer {
                function: "COUNT".into(),
                args: vec![],
                alias: "n".into(),
            };
            // Every record has the same tag.
            let group = pb::AggregateGroupBy {
                fields: vec!["tag".into()],
                reducers: vec![count],
            };
            let request = pb::AggregateRequest {
                index: "docs".into(),
                query: "*".into(),
                steps: vec![pb::AggregateStep {
                    kind: Some(pb::aggregate_step::Kind::GroupBy(group)),
                }],
                ..Default::default()
            };
            let reply = client.aggregate(request).await?.into_inner();
            assert_eq!(reply.rows.len(), 1);
            let field = reply.rows[0].fields.iter().find(|f| f.name == "n");
            match field.unwrap().value.as_ref().unwrap().kind.as_ref() {
                Some(pb::aggregate_value::Kind::Text(n)) => {
                    std::str::from_utf8(n).unwrap().parse().unwrap()
                }
                other => panic!("the count: {other:?}"),
            }
        }
        _ => {
            let request = pb::GetIndexRequest {
                name: "docs".into(),
            };
            client.get_index(request).await?.into_inner().num_docs
        }
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_uses_one_table_version() {
    let mut cluster = Cluster::start_with(Some(slots_with(0))).await;
    // The indexes are made while both partitions hold keys.
    let table = cluster
        .next_table((0..SLOTS).map(|s| s % 3).collect(), &[0, 1, 2])
        .await;
    index_docs(&cluster, 0).await;
    assert_eq!(table.holders(), [0, 1, 2]);
    let table = cluster.next_table(slots_with(0), &[0, 1, 2]).await;
    let docs: Vec<String> = (0..60).map(|i| format!("doc:{i}")).collect();
    set_hashes(cluster.pods[0].addr, &docs).await;
    let mut moved = docs.clone();
    moved.retain(|key| table.partition_of(key) == 0);
    let through = cluster.of(2)[0].addr;
    let mut owner = 0;
    for way in 0..6 {
        for _ in 0..2 {
            // Partition 0 keeps its records when they go to partition 1, so asking both counts them
            // twice; partition 1 does not when they go back, so asking only it misses them.
            let (from, to) = (owner, 1 - owner);
            owner = to;
            if from == 1 {
                let address = format!("http://{}", cluster.master(from).addr);
                let mut client = RationsClient::connect(address).await.unwrap();
                let request = pb::KeysRequest {
                    keys: moved.clone(),
                };
                let deleted = client.delete_keys(request).await.unwrap().into_inner();
                assert_eq!(deleted.count, moved.len() as u64);
            }
            let table = cluster.next_table(slots_with(to), &[0, 1]).await;
            set_hashes(cluster.master(to).addr, &moved).await;
            let count = count_as(way, through).await.unwrap();
            assert_eq!(count, docs.len() as u64, "way {way}, to {to}");
            assert_eq!(cluster.of(2)[0].router.table().version(), table.version());
            cluster.tell_all(&table);
        }
    }

    // A partition uses a table that the pod asked cannot read: no answer rather than a wrong one.
    let first = cluster.pods[0].router.table();
    let unread = SlotTable::new(first.version() + 1, slots_with(1), first.pods().to_vec()).unwrap();
    cluster.tell(&unread, &[0]);
    for way in 0..6 {
        let refused = count_as(way, through).await.unwrap_err();
        assert_eq!(refused.code(), Code::Unavailable, "way {way}: {refused}");
    }
    // A pod of the version before sends no version, and gets its part.
    let parts = || pb::PartsRequest {
        query: Some(pb::QueryRequest {
            collection: "docs".into(),
            ..Default::default()
        }),
        count_only: true,
    };
    let mut pod = internal(cluster.master(0).addr).await;
    pod.query_parts(forwarded(parts(), None)).await.unwrap();
    let refused = pod.query_parts(forwarded(parts(), Some(1))).await;
    assert_eq!(refused.unwrap_err().code(), Code::FailedPrecondition);
    for pod in &mut cluster.pods {
        pod.kill();
    }
}
