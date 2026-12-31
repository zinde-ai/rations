//! Search and aggregation over the typed calls of the `Rations` service, across a failover and
//! between pods.
//!
//! It holds the cluster to the replies a master gives. After the master dies, the
//! pod that takes over and the pod that follows it give the same replies, and a write taken
//! by one pod is seen at once through every other pod, because a pod that is a replica
//! routes the calls it cannot answer to the master.

use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::db::{Config, Database};
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{self, aggregate_step::Kind as Step, IndexFieldType as Type, Order};
use rations_server::{
    follow_master, run_election, serve, AckConfig, AckLevel, ElectionConfig, Holder, MemoryElector,
    Node, Router, RouterConfig,
};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::transport::Channel;
use tonic::Status;

mod support;

use support::typed;
use support::typed_seed::{index_field, numeric_sortable, IndexSpec};

type Client = RationsClient<Channel>;

const LEASE: Duration = Duration::from_millis(800);
const RENEW: Duration = Duration::from_millis(100);
/// How long a replica may take to show what the master holds.
const CATCH_UP: Duration = Duration::from_secs(20);
const DOCS: u32 = 300;
/// How long a master that is about to be killed goes on without renewing: its replicas report a
/// few times meanwhile, so their verdicts name its last renewal. A master that dies before that is
/// not replaced (docs/SPEC.md, section 8.3).
const SETTLE: Duration = Duration::from_millis(300);

/// One pod: a gRPC server (replication and the typed calls), an election and a follower.
struct Pod {
    node: Arc<Node>,
    grpc: std::net::SocketAddr,
    tasks: Vec<JoinHandle<()>>,
    stop: Option<oneshot::Sender<()>>,
}

impl Pod {
    /// A new connection to this pod.
    async fn connection(&self) -> Client {
        typed(&support::Pod {
            node: Arc::clone(&self.node),
            grpc: self.grpc,
        })
        .await
    }

    /// Stops the pod for good: no more renewals, no more serving.
    fn kill(&mut self) {
        if self.node.is_master() {
            // The election.
            self.tasks[1].abort();
            std::thread::sleep(SETTLE);
        }
        for task in &self.tasks {
            task.abort();
        }
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

/// A pod of the one partition, whose pods are `peers`: it routes what it cannot answer itself
/// (a replica's reads and writes) to the master.
async fn start_pod(
    name: &str,
    lease: &Arc<MemoryElector>,
    grpc: TcpListener,
    peers: &[Vec<String>],
) -> Pod {
    let history = rations_server::History::default();
    let db = Database::new(Config {
        log_enabled: true,
        snapshot_tag: Some(history.tag()),
        keep_due: true,
        snapshot_interval: None,
        ..Config::default()
    });
    let router = Router::new(RouterConfig::new(0, peers.to_vec())).unwrap();
    let node = Arc::new(
        Node::elected(db, name)
            .with_history(history)
            .with_router(Arc::new(router))
            .with_ack_config(AckConfig {
                default_acks: AckLevel::Leader,
                min_insync_replicas: 1,
                replica_lag_max: Duration::from_secs(5),
                ack_timeout: Duration::from_secs(2),
            }),
    );
    let grpc_addr = grpc.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let serving = Arc::clone(&node);
    let server = tokio::spawn(async move {
        let _ = serve(serving, grpc, async {
            let _ = stopped.await;
        })
        .await;
    });
    let election = tokio::spawn(run_election(
        Arc::clone(&node),
        Arc::clone(lease) as _,
        Holder::new(name, grpc_addr.to_string()),
        ElectionConfig {
            lease_duration: LEASE,
            renew_interval: RENEW,
            orphan_restore_after: Duration::from_secs(3600),
        },
    ));
    let follower = tokio::spawn(follow_master(Arc::clone(&node)));
    Pod {
        node,
        grpc: grpc_addr,
        tasks: vec![server, election, follower],
        stop: Some(stop),
    }
}

async fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + CATCH_UP;
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The master of the cluster `a` leads, with replicas `b` and `c` following it. Every pod
/// answers the typed calls by routing to the master of the partition.
async fn cluster() -> (Pod, Pod, Pod) {
    let lease = MemoryElector::new(LEASE);
    let mut listeners = Vec::new();
    for _ in 0..3 {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let peers = vec![listeners
        .iter()
        .map(|l| l.local_addr().unwrap().to_string())
        .collect::<Vec<_>>()];
    let mut listeners = listeners.into_iter();
    let a = start_pod("a", &lease, listeners.next().unwrap(), &peers).await;
    wait_until("a to become the master", || a.node.is_master()).await;
    let b = start_pod("b", &lease, listeners.next().unwrap(), &peers).await;
    let c = start_pod("c", &lease, listeners.next().unwrap(), &peers).await;
    (a, b, c)
}

/// A `TAG` field that can be sorted by.
fn tag_sortable(name: &str) -> pb::IndexField {
    index_field(name, Type::Tag, true)
}

async fn create_index(client: &mut Client) {
    let spec = IndexSpec {
        name: "ix",
        prefixes: &["d:"],
        fields: vec![
            tag_sortable("cat"),
            numeric_sortable("qty"),
            numeric_sortable("price"),
            numeric_sortable("uid"),
        ],
    };
    client.create_index(spec.request()).await.unwrap();
}

/// Sets the fields `pairs` of the hash `key` over the open connection `client`.
async fn set(client: &mut Client, key: &str, pairs: &[(&str, &str)]) {
    let fields = pairs
        .iter()
        .map(|(name, value)| pb::Field {
            name: (*name).to_owned(),
            value: value.as_bytes().to_vec(),
        })
        .collect();
    client
        .hash_set(pb::HashSetRequest {
            key: key.to_owned(),
            fields,
        })
        .await
        .unwrap();
}

/// Document `i`: every field present and the sort keys (`uid`, the group keys) unique per
/// row or per group, so replies are the same whichever pod answers.
async fn put(client: &mut Client, i: u32) {
    let cats = ["red", "blue", "green", "yellow", "black"];
    let price = f64::from((i * 37) % 101) + 0.25 * f64::from(i % 4);
    set(
        client,
        &format!("d:{i:05}"),
        &[
            ("cat", cats[(i * 7 % 5) as usize]),
            ("qty", &(i % 30).to_string()),
            ("price", &price.to_string()),
            ("uid", &i.to_string()),
        ],
    )
    .await;
}

fn limit(offset: u64, count: u64) -> Option<pb::SearchLimit> {
    Some(pb::SearchLimit { offset, count })
}

/// A search of `index` for `query`, sorted by `sort`.
fn sorted_search(index: &str, query: &str, sort: &str, order: Order) -> pb::SearchRequest {
    pb::SearchRequest {
        index: index.to_owned(),
        query: query.to_owned(),
        sort_by: Some(pb::SortField {
            field: sort.to_owned(),
            order: order as i32,
        }),
        ..Default::default()
    }
}

fn returns(fields: &[&str]) -> Vec<pb::ReturnField> {
    fields
        .iter()
        .map(|name| pb::ReturnField {
            name: (*name).to_owned(),
            alias: String::new(),
        })
        .collect()
}

/// An aggregation over `ix`: the groups of `field` with `reducers` (function, arguments, name),
/// sorted by `field`.
fn grouped(
    query: &str,
    field: &str,
    reducers: &[(&str, &[&str], &str)],
    order: Order,
) -> pb::AggregateRequest {
    let reducers = reducers
        .iter()
        .map(|(function, args, alias)| pb::AggregateReducer {
            function: (*function).to_owned(),
            args: args.iter().map(|a| (*a).to_owned()).collect(),
            alias: (*alias).to_owned(),
        })
        .collect();
    let steps = [
        Step::GroupBy(pb::AggregateGroupBy {
            fields: vec![field.to_owned()],
            reducers,
        }),
        Step::SortBy(pb::AggregateSort {
            keys: vec![pb::AggregateSortKey {
                field: field.to_owned(),
                order: order as i32,
            }],
            max: None,
        }),
    ];
    pb::AggregateRequest {
        index: "ix".to_owned(),
        query: query.to_owned(),
        steps: steps.into_iter().map(step).collect(),
        ..Default::default()
    }
}

fn step(kind: Step) -> pb::AggregateStep {
    pb::AggregateStep { kind: Some(kind) }
}

/// Queries whose replies do not depend on which pod answers (unique sort keys), covering
/// both calls, both dialect readings of a negation, paging and the default page.
fn battery() -> (Vec<pb::SearchRequest>, Vec<pb::AggregateRequest>) {
    let searches = vec![
        pb::SearchRequest {
            return_fields: returns(&["uid", "price"]),
            limit: limit(0, 50),
            ..sorted_search("ix", "@cat:{red|blue} @qty:[5 20]", "uid", Order::Asc)
        },
        pb::SearchRequest {
            return_fields: returns(&["uid"]),
            limit: limit(40, 10),
            ..sorted_search("ix", "-@cat:{red}", "uid", Order::Desc)
        },
        pb::SearchRequest {
            no_content: true,
            limit: limit(5, 25),
            dialect: Some(2),
            ..sorted_search("ix", "@price:[(10 50]", "uid", Order::Asc)
        },
        pb::SearchRequest {
            no_content: true,
            limit: limit(0, 100),
            ..sorted_search("ix", "@cat:{green} -@qty:[0 14]", "uid", Order::Asc)
        },
        pb::SearchRequest {
            no_content: true,
            limit: limit(0, 0),
            ..sorted_search("ix", "*", "price", Order::Desc)
        },
    ];
    let mut every_reducer = grouped(
        "@qty:[-inf +inf]",
        "@qty",
        &[
            ("COUNT", &[], "n"),
            ("SUM", &["@price"], "s"),
            ("AVG", &["@price"], "a"),
            ("MIN", &["@price"], "lo"),
            ("MAX", &["@price"], "hi"),
        ],
        Order::Asc,
    );
    every_reducer
        .steps
        .extend(limit(0, 100).map(|l| step(Step::Limit(l))));
    let count: &[(&str, &[&str], &str)] = &[("COUNT", &[], "n")];
    let aggregations = vec![
        every_reducer,
        grouped("@qty:[-inf +inf]", "@qty", count, Order::Desc),
        grouped("@cat:{red|blue}", "@cat", count, Order::Asc),
    ];
    (searches, aggregations)
}

/// What a pod answers to the battery.
#[derive(Debug, PartialEq)]
struct Replies {
    searches: Vec<pb::SearchResponse>,
    aggregations: Vec<pb::AggregateResponse>,
}

async fn try_search(
    client: &mut Client,
    request: &pb::SearchRequest,
) -> Result<pb::SearchResponse, Status> {
    Ok(client.search(request.clone()).await?.into_inner())
}

async fn search(client: &mut Client, request: &pb::SearchRequest) -> pb::SearchResponse {
    try_search(client, request).await.unwrap()
}

async fn replies(client: &mut Client) -> Replies {
    let (searches, aggregations) = battery();
    let mut all = Replies {
        searches: Vec::new(),
        aggregations: Vec::new(),
    };
    for request in &searches {
        all.searches.push(search(client, request).await);
    }
    for request in aggregations {
        let reply = client.aggregate(request).await.unwrap().into_inner();
        all.aggregations.push(reply);
    }
    all
}

async fn total(client: &mut Client) -> u64 {
    let request = pb::SearchRequest {
        index: "ix".to_owned(),
        query: "*".to_owned(),
        limit: limit(0, 0),
        ..Default::default()
    };
    search(client, &request).await.total
}

/// Waits until the pod answers the battery with exactly `expected`.
async fn same_replies_as(pod: &Pod, expected: &Replies, what: &str) {
    let deadline = Instant::now() + CATCH_UP;
    loop {
        let mut con = pod.connection().await;
        if replies(&mut con).await == *expected {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{what} never gave the master's replies"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn search_and_aggregate_give_the_same_replies_after_the_master_dies() {
    let (mut a, b, c) = cluster().await;
    let mut con = a.connection().await;
    create_index(&mut con).await;
    for i in 0..DOCS {
        put(&mut con, i).await;
    }
    let baseline = replies(&mut con).await;
    assert!(
        !baseline.searches[0].documents.is_empty(),
        "the baseline finds documents: {:?}",
        baseline.searches[0]
    );
    same_replies_as(&b, &baseline, "replica b").await;
    same_replies_as(&c, &baseline, "replica c").await;

    // The master dies; the other two elect one of themselves.
    a.kill();
    wait_until("a replica to become the master", || {
        b.node.is_master() || c.node.is_master()
    })
    .await;
    let (new, other) = if b.node.is_master() {
        (&b, &c)
    } else {
        (&c, &b)
    };
    same_replies_as(new, &baseline, "the new master").await;
    same_replies_as(other, &baseline, "the replica of the new master").await;

    // The new master takes writes, and both pods show them.
    let mut con = new.connection().await;
    for i in DOCS..DOCS + 20 {
        put(&mut con, i).await;
    }
    let after = replies(&mut con).await;
    assert_ne!(after, baseline, "the new documents change the replies");
    assert_eq!(total(&mut con).await, u64::from(DOCS + 20));
    same_replies_as(other, &after, "the replica after new writes").await;
}

/// A token holds nothing of the pod that gave it: a client that pages when the master dies goes on
/// at the pods that are left, by a sort and by score, and writes to the new master move nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_token_survives_the_master() {
    let (mut a, b, c) = cluster().await;
    let mut con = a.connection().await;
    let spec = IndexSpec {
        name: "ix",
        prefixes: &["d:"],
        fields: vec![
            index_field("title", Type::Text, false),
            numeric_sortable("price"),
        ],
    };
    con.create_index(spec.request()).await.unwrap();
    for i in 0..60usize {
        let title = format!("red{}", " shoe".repeat(i % 4));
        let pairs = [("title", title.as_str()), ("price", ["1", "2"][i % 2])];
        set(&mut con, &format!("d:{i:02}"), &pairs).await;
    }
    let ranked = pb::SearchRequest {
        index: "ix".to_owned(),
        query: "red | sho*".to_owned(),
        with_scores: true,
        with_page_token: true,
        limit: limit(0, 7),
        ..Default::default()
    };
    let sorted = pb::SearchRequest {
        with_scores: false,
        ..sorted_search("ix", "*", "price", Order::Desc)
    };
    let sorted = pb::SearchRequest {
        with_page_token: true,
        limit: limit(0, 7),
        ..sorted
    };
    let mut chains = Vec::new();
    for request in [ranked, sorted] {
        let whole = pb::SearchRequest {
            limit: limit(0, 1000),
            ..request.clone()
        };
        let whole = search(&mut con, &whole).await.documents;
        assert_eq!(whole.len(), 60);
        // The first page of a replica, which asks the master.
        let first = search(&mut b.connection().await, &request).await;
        chains.push((request, whole, first));
    }
    let lsn = a.node.database().latest_lsn();
    wait_until("the replicas to hold every write", || {
        [&b, &c]
            .iter()
            .all(|pod| pod.node.database().latest_lsn() >= lsn)
    })
    .await;

    a.kill();
    wait_until("a replica to become the master", || {
        b.node.is_master() || c.node.is_master()
    })
    .await;
    let new = if b.node.is_master() { &b } else { &c };
    let mut con = new.connection().await;
    for i in 0..20 {
        let pairs = [("title", "red red shoes"), ("price", "2")];
        set(&mut con, &format!("d:new{i}"), &pairs).await;
    }
    for (request, whole, mut page) in chains {
        let mut found = Vec::new();
        for turn in 0..40 {
            found.append(&mut page.documents);
            if page.page_token.is_empty() {
                break;
            }
            let request = pb::SearchRequest {
                after: page.page_token,
                ..request.clone()
            };
            let pod = [&b, &c][turn % 2];
            page = search(&mut pod.connection().await, &request).await;
        }
        found.retain(|d| !d.key.contains("new"));
        assert_eq!(found, whole);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_through_one_pod_is_seen_at_once_through_every_other_pod() {
    let (a, b, c) = cluster().await;
    let (mut ca, mut cb, mut cc) = (
        a.connection().await,
        b.connection().await,
        c.connection().await,
    );
    create_index(&mut ca).await;
    // One master answers reads and writes from one place; a pod that is a replica must not give
    // an older answer than the master, whichever pod took the write.
    for i in 0..60 {
        let writer = match i % 3 {
            0 => &mut ca,
            1 => &mut cb,
            _ => &mut cc,
        };
        put(writer, i).await;
        let want = u64::from(i + 1);
        for (name, con) in [("a", &mut ca), ("b", &mut cb), ("c", &mut cc)] {
            let seen = total(con).await;
            assert_eq!(seen, want, "pod {name} after write {i}");
        }
    }
    let expected = replies(&mut ca).await;
    assert_eq!(replies(&mut cb).await, expected);
    assert_eq!(replies(&mut cc).await, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_field_added_to_an_index_reaches_the_replicas_and_survives_the_master() {
    let (mut a, b, c) = cluster().await;
    let mut con = a.connection().await;
    create_index(&mut con).await;
    for i in 0..30 {
        put(&mut con, i).await;
    }
    con.alter_index(pb::AlterIndexRequest {
        name: "ix".to_owned(),
        add_fields: vec![tag_sortable("tier")],
    })
    .await
    .unwrap();
    set(&mut con, "d:00001", &[("tier", "gold")]).await;
    set(&mut con, "d:00002", &[("tier", "silver")]).await;
    let query = pb::SearchRequest {
        no_content: true,
        ..sorted_search("ix", "@tier:{gold|silver}", "uid", Order::Asc)
    };
    let baseline = search(&mut con, &query).await;
    assert_eq!(baseline.documents.len(), 2, "{baseline:?}");
    for pod in [&b, &c] {
        let deadline = Instant::now() + CATCH_UP;
        loop {
            let mut replica = pod.connection().await;
            if search(&mut replica, &query).await == baseline {
                break;
            }
            assert!(Instant::now() < deadline, "a replica never had the field");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    a.kill();
    wait_until("a replica to become the master", || {
        b.node.is_master() || c.node.is_master()
    })
    .await;
    let new = if b.node.is_master() { &b } else { &c };
    let mut con = new.connection().await;
    assert_eq!(search(&mut con, &query).await, baseline);
}

fn alias(alias: &str, index: &str) -> pb::AliasRequest {
    pb::AliasRequest {
        alias: alias.to_owned(),
        index: index.to_owned(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_alias_reaches_the_replicas_and_survives_the_master() {
    let (mut a, b, c) = cluster().await;
    let mut con = a.connection().await;
    create_index(&mut con).await;
    for i in 0..30 {
        put(&mut con, i).await;
    }
    con.add_alias(alias("docs", "ix")).await.unwrap();
    let query = pb::SearchRequest {
        no_content: true,
        ..sorted_search("docs", "@cat:{red}", "uid", Order::Asc)
    };
    let baseline = search(&mut con, &query).await;
    assert!(!baseline.documents.is_empty(), "{baseline:?}");
    for pod in [&b, &c] {
        let deadline = Instant::now() + CATCH_UP;
        loop {
            let mut replica = pod.connection().await;
            if try_search(&mut replica, &query)
                .await
                .is_ok_and(|reply| reply == baseline)
            {
                break;
            }
            assert!(Instant::now() < deadline, "a replica never had the alias");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    a.kill();
    wait_until("a replica to become the master", || {
        b.node.is_master() || c.node.is_master()
    })
    .await;
    let new = if b.node.is_master() { &b } else { &c };
    let mut con = new.connection().await;
    assert_eq!(search(&mut con, &query).await, baseline);
    // The new master takes alias changes too.
    con.delete_alias(alias("docs", "")).await.unwrap();
}

/// A replica that is asked by prefix reads the definitions of the master, and the priority that
/// decides is there after the master dies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_search_by_prefix_through_a_replica_survives_the_master() {
    let (mut a, b, c) = cluster().await;
    let mut to_a = a.connection().await;
    create_index(&mut to_a).await;
    for i in 0..20 {
        put(&mut to_a, i).await;
    }
    let by_prefix = pb::SearchRequest {
        key_prefix: Some("d:".to_owned()),
        ..sorted_search("", "@uid:[0 9]", "uid", Order::Asc)
    };
    let (mut to_b, mut to_c) = (b.connection().await, c.connection().await);
    // Each new index is picked at once through the replicas, which may not have it yet.
    for priority in 1..=20 {
        let name = format!("p{priority}");
        let spec = IndexSpec {
            name: &name,
            prefixes: &["d:"],
            fields: vec![numeric_sortable("uid"), numeric_sortable("qty")],
        };
        let request = pb::CreateIndexRequest {
            priority,
            ..spec.request()
        };
        to_a.create_index(request).await.unwrap();
        for client in [&mut to_b, &mut to_c] {
            let found = search(client, &by_prefix).await;
            assert_eq!((found.index.as_str(), found.total), (name.as_str(), 10));
        }
    }
    wait_until("the replicas to catch up", || {
        [&b, &c].iter().all(|pod| {
            let defs = rations::registry::definitions(pod.node.database());
            defs.is_ok_and(|defs| defs.iter().any(|def| def.name == "p20"))
        })
    })
    .await;
    a.kill();
    wait_until("a new master", || b.node.is_master() || c.node.is_master()).await;
    let deadline = Instant::now() + CATCH_UP;
    for client in [&mut to_b, &mut to_c] {
        let found = loop {
            match client.search(by_prefix.clone()).await {
                Ok(found) => break found.into_inner(),
                Err(error) => assert!(Instant::now() < deadline, "{error:?}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert_eq!((found.index.as_str(), found.total), ("p20", 10));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn synonym_groups_survive_a_failover() {
    let (mut a, b, c) = cluster().await;
    let mut con = a.connection().await;
    create_index(&mut con).await;
    set(&mut con, "d:00001", &[("cat", "red")]).await;
    let group = pb::SetSynonymGroupRequest {
        index: "ix".to_owned(),
        group: "colours".to_owned(),
        words: vec!["red".to_owned(), "crimson".to_owned()],
    };
    con.set_synonym_group(group.clone()).await.unwrap();
    for pod in [&b, &c] {
        wait_until("a replica to have the group", || {
            let defs = rations::registry::definitions(pod.node.database()).unwrap();
            defs.iter().any(|d| !d.synonyms.groups().is_empty())
        })
        .await;
    }
    a.kill();
    wait_until("a replica to become the master", || {
        b.node.is_master() || c.node.is_master()
    })
    .await;
    let new = if b.node.is_master() { &b } else { &c };
    let mut con = new.connection().await;
    let request = pb::SynonymGroupsRequest {
        index: "ix".to_owned(),
    };
    let listed = con.synonym_groups(request).await.unwrap().into_inner();
    let expected = pb::SynonymGroup {
        name: group.group,
        words: group.words,
    };
    assert_eq!(listed.groups, [expected]);
}
