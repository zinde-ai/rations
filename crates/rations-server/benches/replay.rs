//! How fast a replica applies the log, against how fast its master takes the writes.
//!
//! A master with an index takes new hashes with `HashSetMany` from concurrent clients, then the
//! same hashes again. A fresh replica then follows its stream and applies that log. At last single
//! hashes are set one after the other, each once the replica has applied the one before: entries
//! that come one at a time, as under a light load.
//!
//! ```sh
//! cargo bench -p rations-server --bench replay
//! RATIONS_BENCH_SIZE=30000 RATIONS_BENCH_SINGLE=2000 cargo bench -p rations-server --bench replay
//! ```
//!
//! Master, replica and clients share the machine.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::db::{Config, Database};
use rations_server::pb::rations_client::RationsClient;
use rations_server::pb::{self, IndexFieldType as Type};
use rations_server::{follow_master, serve, Node};
use tokio::net::TcpListener;
use tonic::transport::Channel;

/// The allocator of the `rations-server` binary, or the numbers would be those of another one.
#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Hashes in one call of `HashSetMany`.
const MANY: u64 = 1000;
const CLIENTS: u64 = 8;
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

fn database() -> Database {
    Database::new(Config {
        log_enabled: true,
        // Both runs of writes must still be there when the replica starts.
        log_buffer_bytes: 1 << 30,
        ..Config::default()
    })
}

/// Serves `node` and, if it is a replica, not yet follows anyone.
async fn start(node: Arc<Node>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local address");
    tokio::spawn(serve(node, listener, std::future::pending()));
    addr.to_string()
}

async fn client(addr: &str) -> RationsClient<Channel> {
    let channel = Channel::from_shared(format!("http://{addr}"))
        .expect("uri")
        .connect()
        .await
        .expect("connect");
    RationsClient::new(channel)
}

fn hash(i: u64) -> pb::HashSetRequest {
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

async fn create_index(pod: &mut RationsClient<Channel>) {
    let field = |name: &str, kind: Type, sortable: bool| pb::IndexField {
        name: name.to_owned(),
        r#type: kind as i32,
        sortable,
        ..Default::default()
    };
    pod.create_index(pb::CreateIndexRequest {
        name: "shop".to_owned(),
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
}

/// Sets the hashes `0..size` from [`CLIENTS`] clients and returns how long that took.
async fn write(addr: &str, size: u64) -> Duration {
    let mut pods = Vec::new();
    for _ in 0..CLIENTS {
        pods.push(client(addr).await);
    }
    let next = Arc::new(AtomicU64::new(0));
    let started = Instant::now();
    let mut tasks = Vec::new();
    for mut pod in pods {
        let next = Arc::clone(&next);
        tasks.push(tokio::spawn(async move {
            loop {
                let from = next.fetch_add(MANY, Ordering::Relaxed);
                if from >= size {
                    break;
                }
                let entries = (from..size.min(from + MANY))
                    .map(|i| {
                        let pb::HashSetRequest { key, fields } = hash(i);
                        pb::HashEntry { key, fields }
                    })
                    .collect();
                pod.hash_set_many(pb::HashSetManyRequest { entries })
                    .await
                    .expect("the hashes are set");
            }
        }));
    }
    for task in tasks {
        task.await.expect("writer");
    }
    started.elapsed()
}

/// Waits until `replica` has applied `lsn`, giving up after a minute without progress.
async fn applied(replica: &Node, lsn: u64, pause: Duration) {
    let (mut seen, mut since) = (0, Instant::now());
    loop {
        let now = replica.applied_lsn();
        if now >= lsn {
            return;
        }
        if now != seen {
            (seen, since) = (now, Instant::now());
        }
        assert!(
            since.elapsed() < Duration::from_secs(60),
            "the replica stands"
        );
        if pause.is_zero() {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(pause).await;
        }
    }
}

fn rate(count: u64, took: Duration) -> f64 {
    count as f64 / took.as_secs_f64()
}

#[tokio::main]
async fn main() {
    let size = env_or("RATIONS_BENCH_SIZE", 300_000);
    let single = env_or("RATIONS_BENCH_SINGLE", 20_000);

    let master = Arc::new(Node::new(database(), "master"));
    let addr = start(Arc::clone(&master)).await;
    let mut pod = client(&addr).await;
    create_index(&mut pod).await;
    let before = master.database().latest_lsn();
    let new_took = write(&addr, size).await;
    let new_end = master.database().latest_lsn();
    let again_took = write(&addr, size).await;
    let again_end = master.database().latest_lsn();

    let replica = Arc::new(Node::replica(database(), "replica", addr.clone()));
    let started = Instant::now();
    tokio::spawn(follow_master(Arc::clone(&replica)));
    let poll = Duration::from_millis(1);
    applied(&replica, before, poll).await;
    let from_start = started.elapsed();
    applied(&replica, new_end, poll).await;
    let new_applied = started.elapsed();
    applied(&replica, again_end, poll).await;
    let again_applied = started.elapsed();

    let started = Instant::now();
    for i in 0..single {
        pod.hash_set(hash(size + i)).await.expect("the hash is set");
        applied(&replica, master.database().latest_lsn(), Duration::ZERO).await;
    }
    let single_took = started.elapsed();

    println!("{size} hashes, {CLIENTS} clients, entries/s (master: hashes/s)");
    println!("{:<16} {:>10} {:>10}", "", "replica", "master");
    println!(
        "{:<16} {:>10.0} {:>10.0}",
        "new hashes",
        rate(new_end - before, new_applied - from_start),
        rate(size, new_took)
    );
    println!(
        "{:<16} {:>10.0} {:>10.0}",
        "written again",
        rate(again_end - new_end, again_applied - new_applied),
        rate(size, again_took)
    );
    println!(
        "{:<16} {:>10.0}",
        "one at a time",
        rate(single, single_took)
    );
}
