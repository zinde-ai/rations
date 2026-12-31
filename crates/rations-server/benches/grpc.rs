//! Rations-only benchmark of the typed gRPC calls `HashSet`, `HashSetMany`, `Search`, `Aggregate`,
//! `AggregateCursor` and `CursorRead`: the shapes of the library benchmark
//! (`crates/rations/benches/engine.rs`), and one aggregation read by a cursor, through a server
//! on loopback, with a Rust client, on one pod and on a cluster of one pod per partition.
//!
//! ```sh
//! make bench-grpc
//! RATIONS_BENCH_SIZE=20000 RATIONS_BENCH_SECS=5 RATIONS_BENCH_CLIENTS=16 make bench-grpc
//! RATIONS_BENCH_PARTITIONS=1,3,6 cargo bench -p rations-server --bench grpc
//! RATIONS_BENCH_METRICS=1 make bench-grpc
//! RATIONS_BENCH_CONNECTIONS=64 RATIONS_BENCH_CLIENTS=64,512,4096 make bench-grpc
//! _RJEM_MALLOC_CONF=tcache_max:4096,tcache_ncached_max:8-4096:16 make bench-grpc # as the server on Unix
//! ```
//!
//! `RATIONS_BENCH_CLIENTS` may list several numbers of clients: each has its own column of calls per
//! second. They share `RATIONS_BENCH_CONNECTIONS` connections to each pod (1 unless given). A
//! connection has at most 200 calls at once, so give it enough of them, or clients wait for each other
//! and the pod has fewer calls than the column says. The pods have no limit of calls, but one of 128
//! open cursors for the index: with more clients on a pod the row with the cursor is not measured.
//!
//! With `RATIONS_BENCH_METRICS=1` every pod has its metrics on, and an exporter that throws them
//! away gets them every second.
//!
//! For each shape it prints the median and the 99th-percentile time of one call from one
//! client, and the calls per second from several clients at once. Opening a cursor and reading
//! it to its end counts as one call, and so does setting 1,000 hashes at once. Server and client
//! share the machine, so the numbers are **indicative only**.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::ResourceMetrics;
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::Temporality;
use rations::aggregate::cursors::INDEX_CURSOR_LIMIT;
use rations::db::{Config, Database};
use rations_server::metrics::Metrics;
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{self, aggregate_step::Kind as Step, IndexFieldType as Type};
use rations_server::{serve, Node, Router, RouterConfig};
use tokio::net::TcpListener;
use tonic::transport::Channel;

/// The allocator of the `rations-server` binary, or the numbers would be those of another one.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Takes the metrics and keeps nothing.
struct Discard;

impl PushMetricExporter for Discard {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        std::hint::black_box(metrics);
        Ok(())
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _: Duration) -> OTelSdkResult {
        Ok(())
    }

    fn temporality(&self) -> Temporality {
        Temporality::Cumulative
    }
}

const INDEX: &str = "shop";
/// Rows in a batch of the cursor: the 8 categories take two batches, so two gRPC calls.
const CURSOR_ROWS: u32 = 5;
/// Hashes in one call of `HashSetMany`.
const MANY: u64 = 1000;
const CATEGORIES: [&str; 8] = [
    "shoes", "hats", "coats", "bags", "belts", "socks", "scarves", "gloves",
];
const WORDS: [&str; 10] = [
    "red", "blue", "green", "fast", "slow", "light", "heavy", "soft", "warm", "cool",
];

fn env_or(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// The numbers in a list with commas, or `default` if there are none.
fn list_or<T: std::str::FromStr + Clone>(name: &str, default: &[T]) -> Vec<T> {
    std::env::var(name)
        .ok()
        .map(|v| v.split(',').filter_map(|s| s.trim().parse().ok()).collect())
        .filter(|v: &Vec<T>| !v.is_empty())
        .unwrap_or_else(|| default.to_vec())
}

/// One measured call, built before its time is taken.
enum Call {
    HashSet(pb::HashSetRequest),
    HashSetMany(pb::HashSetManyRequest),
    Search(Box<pb::SearchRequest>),
    Aggregate(pb::AggregateRequest),
    /// Opens a cursor and reads it to its end.
    Cursor(pb::AggregateCursorRequest),
}

impl Call {
    /// Makes the call through `pod`. A benchmark of failing calls says nothing, so it panics.
    async fn run(self, pod: &mut RationsClient<Channel>) {
        match self {
            Call::HashSet(request) => {
                pod.hash_set(request).await.expect("the hash is set");
            }
            Call::HashSetMany(request) => {
                let reply = pod
                    .hash_set_many(request)
                    .await
                    .expect("the hashes are set");
                assert_eq!(reply.into_inner().written, MANY);
            }
            Call::Search(request) => {
                pod.search(*request).await.expect("the search succeeds");
            }
            Call::Aggregate(request) => {
                pod.aggregate(request)
                    .await
                    .expect("the aggregation succeeds");
            }
            Call::Cursor(request) => {
                let mut id = pod
                    .aggregate_cursor(request)
                    .await
                    .expect("the cursor is opened")
                    .into_inner()
                    .id;
                while id != 0 {
                    let read = pb::CursorReadRequest {
                        index: INDEX.to_owned(),
                        id,
                        count: None,
                    };
                    id = pod
                        .cursor_read(read)
                        .await
                        .expect("the cursor is read")
                        .into_inner()
                        .id;
                }
            }
        }
    }
}

/// Sets the hash `item:{i}`, the same hash as the library benchmark writes.
fn hash_set(i: u64) -> pb::HashSetRequest {
    let title = format!(
        "{} {} item {i}",
        WORDS[(i % 10) as usize],
        WORDS[((i / 10) % 10) as usize]
    );
    let field = |name: &str, value: &str| pb::Field {
        name: name.to_owned(),
        value: value.as_bytes().to_vec(),
    };
    pb::HashSetRequest {
        key: format!("item:{i}"),
        fields: vec![
            field("title", &title),
            field("cat", CATEGORIES[(i % 8) as usize]),
            field("price", &((i * 7) % 1000).to_string()),
        ],
    }
}

/// Sets the `n`th [`MANY`] hashes of the first `size`, starting again after the last.
fn hash_set_many(n: u64, size: u64) -> pb::HashSetManyRequest {
    let entries = (n * MANY..(n + 1) * MANY)
        .map(|i| {
            let pb::HashSetRequest { key, fields } = hash_set(i % size);
            pb::HashEntry { key, fields }
        })
        .collect();
    pb::HashSetManyRequest { entries }
}

/// The first page of 10 of a search for `query`.
fn search(query: &str) -> pb::SearchRequest {
    pb::SearchRequest {
        index: INDEX.to_owned(),
        query: query.to_owned(),
        limit: Some(pb::SearchLimit {
            offset: 0,
            count: 10,
        }),
        ..Default::default()
    }
}

/// An aggregation of every hash with `steps`.
fn aggregate(steps: Vec<Step>) -> pb::AggregateRequest {
    pb::AggregateRequest {
        index: INDEX.to_owned(),
        query: "*".to_owned(),
        steps: steps
            .into_iter()
            .map(|kind| pb::AggregateStep { kind: Some(kind) })
            .collect(),
        ..Default::default()
    }
}

/// Groups by `cat` with `reducers`, each a function, its arguments and the name of its result.
fn group_by_cat(reducers: &[(&str, &[&str], &str)]) -> Step {
    Step::GroupBy(pb::AggregateGroupBy {
        fields: vec!["cat".to_owned()],
        reducers: reducers
            .iter()
            .map(|(function, args, alias)| pb::AggregateReducer {
                function: (*function).to_owned(),
                args: args.iter().map(|a| (*a).to_owned()).collect(),
                alias: (*alias).to_owned(),
            })
            .collect(),
    })
}

/// The count and the summed price of each category, the largest sum first.
fn totals_by_cat() -> pb::AggregateRequest {
    aggregate(vec![
        group_by_cat(&[("COUNT", &[], "n"), ("SUM", &["@price"], "total")]),
        Step::SortBy(pb::AggregateSort {
            keys: vec![pb::AggregateSortKey {
                field: "total".to_owned(),
                order: pb::Order::Desc as i32,
            }],
            max: None,
        }),
    ])
}

/// `partitions` pods on loopback, one per partition, each a master of its partition.
/// With `metrics` theirs are on, and kept there: they end when they are dropped. The clients are
/// `connections` for each pod, first one of every pod, then the next of every pod.
async fn start(
    partitions: u32,
    connections: u64,
    mut metrics: Option<&mut Vec<Metrics>>,
) -> Vec<RationsClient<Channel>> {
    let mut listeners = Vec::new();
    for _ in 0..partitions {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.expect("bind"));
    }
    let peers: Vec<Vec<String>> = listeners
        .iter()
        .map(|l| vec![l.local_addr().expect("address").to_string()])
        .collect();
    for (partition, listener) in listeners.into_iter().enumerate() {
        let router = Router::new(RouterConfig::new(partition as u32, peers.clone()))
            .expect("a valid cluster layout");
        let node = Arc::new(
            Node::new(
                Database::new(Config {
                    log_enabled: true,
                    ..Config::default()
                }),
                format!("p{partition}"),
            )
            .with_router(Arc::new(router)),
        );
        if let Some(metrics) = metrics.as_mut() {
            let every = Duration::from_secs(1);
            metrics.push(Metrics::start(&node, Discard, every));
        }
        tokio::spawn(serve(node, listener, std::future::pending()));
    }
    let mut clients = Vec::new();
    for _ in 0..connections {
        for addr in peers.iter().flatten() {
            let channel = Channel::from_shared(format!("http://{addr}"))
                .expect("uri")
                .connect()
                .await
                .expect("connect");
            clients.push(RationsClient::new(channel));
        }
    }
    clients
}

/// Loads `size` hashes from `clients` concurrent writers, after creating the index.
async fn load(pods: &[RationsClient<Channel>], size: u64, clients: u64) {
    let field = |name: &str, kind: Type, sortable: bool| pb::IndexField {
        name: name.to_owned(),
        r#type: kind as i32,
        sortable,
        ..Default::default()
    };
    let mut first = pods[0].clone();
    first
        .create_index(pb::CreateIndexRequest {
            name: INDEX.to_owned(),
            prefixes: vec!["item:".to_owned()],
            fields: vec![
                field("title", Type::Text, false),
                field("cat", Type::Tag, false),
                field("price", Type::Numeric, true),
            ],
            ..Default::default()
        })
        .await
        .expect("the index is created");
    let next = Arc::new(AtomicU64::new(0));
    let mut tasks = Vec::new();
    for client in 0..clients {
        let mut pod = pods[client as usize % pods.len()].clone();
        let next = Arc::clone(&next);
        tasks.push(tokio::spawn(async move {
            loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= size {
                    break;
                }
                pod.hash_set(hash_set(i)).await.expect("the hash is set");
            }
        }));
    }
    for task in tasks {
        task.await.expect("loader");
    }
}

/// One shape: its name and the call it makes the `n`th time.
struct Shape {
    name: &'static str,
    call: fn(u64, u64) -> Call,
}

fn shapes() -> Vec<Shape> {
    vec![
        Shape {
            name: "Set a hash, index maintained",
            call: |n, size| Call::HashSet(hash_set(n % size)),
        },
        Shape {
            name: "Set 1,000 hashes in one call, index maintained",
            call: |n, size| Call::HashSetMany(hash_set_many(n, size)),
        },
        Shape {
            name: "Search `@cat:{shoes}`",
            call: |_, _| Call::Search(Box::new(search("@cat:{shoes}"))),
        },
        Shape {
            name: "Search word `red`",
            call: |_, _| Call::Search(Box::new(search("red"))),
        },
        Shape {
            name: "Search `@price:[100 400]` sorted by price",
            call: |_, _| {
                Call::Search(Box::new(pb::SearchRequest {
                    sort_by: Some(pb::SortField {
                        field: "price".to_owned(),
                        order: pb::Order::Desc as i32,
                    }),
                    ..search("@price:[100 400]")
                }))
            },
        },
        Shape {
            name: "Aggregate group by `cat`, count + sum, sorted",
            call: |_, _| Call::Aggregate(totals_by_cat()),
        },
        Shape {
            name: "Aggregate group by `cat`, avg, apply, filter",
            call: |_, _| {
                Call::Aggregate(aggregate(vec![
                    group_by_cat(&[("AVG", &["@price"], "avg")]),
                    Step::Apply(pb::AggregateApply {
                        expression: "@avg * 2".to_owned(),
                        alias: "double".to_owned(),
                    }),
                    Step::Filter("@double > 100".to_owned()),
                ]))
            },
        },
        Shape {
            name: "Aggregate group by `cat`, count + sum, sorted, by cursor",
            call: |_, _| {
                Call::Cursor(pb::AggregateCursorRequest {
                    aggregate: Some(totals_by_cat()),
                    count: Some(CURSOR_ROWS),
                    max_idle_ms: None,
                })
            },
        },
    ]
}

/// The time of each call one client makes for `duration`, sorted.
async fn latencies(
    pod: &RationsClient<Channel>,
    shape: &Shape,
    size: u64,
    duration: Duration,
) -> Vec<Duration> {
    let mut pod = pod.clone();
    let mut times = Vec::new();
    let end = Instant::now() + duration;
    let mut n = size;
    while Instant::now() < end {
        let call = (shape.call)(n, size);
        let started = Instant::now();
        call.run(&mut pod).await;
        times.push(started.elapsed());
        n += 1;
    }
    times.sort_unstable();
    times
}

/// Calls per second from `clients` concurrent clients over `duration`.
async fn throughput(
    pods: &[RationsClient<Channel>],
    shape: &Shape,
    size: u64,
    clients: u64,
    duration: Duration,
) -> f64 {
    let done = Arc::new(AtomicBool::new(false));
    let count = Arc::new(AtomicU64::new(0));
    let next = Arc::new(AtomicU64::new(size));
    let started = Instant::now();
    let mut tasks = Vec::new();
    for client in 0..clients {
        let mut pod = pods[client as usize % pods.len()].clone();
        let (done, count, next) = (Arc::clone(&done), Arc::clone(&count), Arc::clone(&next));
        let call = shape.call;
        tasks.push(tokio::spawn(async move {
            while !done.load(Ordering::Relaxed) {
                let n = next.fetch_add(1, Ordering::Relaxed);
                call(n, size).run(&mut pod).await;
                count.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    tokio::time::sleep(duration).await;
    done.store(true, Ordering::Relaxed);
    for task in tasks {
        task.await.expect("client");
    }
    count.load(Ordering::Relaxed) as f64 / started.elapsed().as_secs_f64()
}

fn millis(time: Duration) -> String {
    let ms = time.as_secs_f64() * 1000.0;
    if ms < 0.1 {
        format!("{:.0} µs", ms * 1000.0)
    } else {
        format!("{ms:.2} ms")
    }
}

fn shown(numbers: &[u64]) -> Vec<String> {
    numbers.iter().map(ToString::to_string).collect()
}

#[tokio::main]
async fn main() {
    let size = env_or("RATIONS_BENCH_SIZE", 10_000);
    let secs = Duration::from_secs(env_or("RATIONS_BENCH_SECS", 2));
    let clients = list_or("RATIONS_BENCH_CLIENTS", &[8]);
    let connections = env_or("RATIONS_BENCH_CONNECTIONS", 1).max(1);
    println!(
        "Rations over gRPC, loopback, {size} hashes, {} s per measure, {} clients for the throughput, {connections} connections to each pod\n",
        secs.as_secs(),
        shown(&clients).join(", ")
    );
    let with_metrics = env_or("RATIONS_BENCH_METRICS", 0) == 1;
    println!("metrics: {}\n", if with_metrics { "on" } else { "off" });
    for partitions in list_or("RATIONS_BENCH_PARTITIONS", &[1, 3]) {
        let mut metrics = Vec::new();
        let pods = start(
            partitions,
            connections,
            with_metrics.then_some(&mut metrics),
        )
        .await;
        load(&pods, size, clients[0]).await;
        println!(
            "{partitions} partition{}, one pod each",
            if partitions == 1 { "" } else { "s" }
        );
        let rates = match clients.as_slice() {
            [_] => "calls/s".to_owned(),
            _ => shown(&clients).join(" clients, calls/s | ") + " clients, calls/s",
        };
        println!("| Shape | median | p99 | {rates} |");
        println!("|---|---:|---:|{}", "---:|".repeat(clients.len()));
        for shape in shapes() {
            // A short warm-up so the first call is not the slowest of the run.
            latencies(&pods[0], &shape, size, Duration::from_millis(300)).await;
            let times = latencies(&pods[0], &shape, size, secs).await;
            let mut rates = Vec::new();
            for clients in &clients {
                // More could open a cursor each on one pod, which refuses it.
                let cursors = clients.div_ceil(u64::from(partitions));
                let is_cursor = matches!((shape.call)(0, size), Call::Cursor(_));
                if is_cursor && cursors > INDEX_CURSOR_LIMIT as u64 {
                    rates.push("not measured".to_owned());
                    continue;
                }
                let rate = throughput(&pods, &shape, size, *clients, secs).await;
                rates.push(format!("{rate:.0}"));
            }
            println!(
                "| {} | {} | {} | {} |",
                shape.name,
                millis(times[times.len() / 2]),
                millis(times[times.len() * 99 / 100]),
                rates.join(" | ")
            );
        }
        println!();
    }
}
