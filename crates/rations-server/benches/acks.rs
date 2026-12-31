//! Write throughput of each `acks` value: one master and two replicas in this
//! process, talking over loopback, and concurrent clients inserting records.
//!
//! ```sh
//! cargo bench -p rations-server --bench acks
//! RATIONS_BENCH_SECS=10 RATIONS_BENCH_CLIENTS=64 cargo bench -p rations-server --bench acks
//! ```

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations::db::{Config, Database};
use rations::schema::Schema;
use rations_server::pb::data_client::DataClient;
use rations_server::pb::{self, Acks};
use rations_server::{follow_master, serve, AckConfig, Node};
use tokio::net::TcpListener;
use tonic::transport::Channel;

/// Distinct keys the clients write over (later writes replace earlier ones).
const KEYS: u64 = 100_000;

fn env_or(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn database() -> Database {
    Database::new(Config {
        log_enabled: true,
        ..Config::default()
    })
}

async fn start(node: Arc<Node>) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("local address");
    tokio::spawn(async move {
        let _ = serve(node, listener, std::future::pending()).await;
    });
    addr
}

/// Runs `clients` concurrent writers for `duration`; returns the calls that succeeded and
/// the time they took.
async fn run(channel: &Channel, acks: Acks, clients: u64, duration: Duration) -> (u64, Duration) {
    let done = Arc::new(AtomicBool::new(false));
    let count = Arc::new(AtomicU64::new(0));
    let started = Instant::now();
    let mut tasks = Vec::new();
    for client in 0..clients {
        let mut data = DataClient::new(channel.clone());
        let (done, count) = (Arc::clone(&done), Arc::clone(&count));
        tasks.push(tokio::spawn(async move {
            let mut i = client;
            while !done.load(Ordering::Relaxed) {
                let request = pb::InsertRequest {
                    collection: "items".into(),
                    key: format!("k{}", i % KEYS),
                    fields: vec![
                        pb::Field {
                            name: "color".into(),
                            value: b"red".to_vec(),
                        },
                        pb::Field {
                            name: "price".into(),
                            value: (i % 1000).to_string().into_bytes(),
                        },
                    ],
                    acks: acks as i32,
                    ..Default::default()
                };
                if data.insert(request).await.is_ok() {
                    count.fetch_add(1, Ordering::Relaxed);
                }
                i += clients;
            }
        }));
    }
    tokio::time::sleep(duration).await;
    done.store(true, Ordering::Relaxed);
    for task in tasks {
        let _ = task.await;
    }
    (count.load(Ordering::Relaxed), started.elapsed())
}

#[tokio::main]
async fn main() {
    let secs = env_or("RATIONS_BENCH_SECS", 5);
    let clients = env_or("RATIONS_BENCH_CLIENTS", 32);
    let duration = Duration::from_secs(secs);

    let db = database();
    db.create_collection("items", Schema::new().text("color").numeric("price"))
        .expect("create collection");
    let master = Arc::new(Node::new(db, "master").with_ack_config(AckConfig::default()));
    let addr = start(Arc::clone(&master)).await;
    let mut replicas = Vec::new();
    for name in ["r1", "r2"] {
        let node = Arc::new(Node::replica(database(), name, addr.to_string()));
        tokio::spawn(follow_master(Arc::clone(&node)));
        replicas.push(node);
    }
    // Wait until both replicas have caught up and reported.
    let ready = Instant::now();
    while !replicas
        .iter()
        .all(|r| r.is_synced() && r.applied_lsn() == master.database().latest_lsn())
    {
        assert!(
            ready.elapsed() < Duration::from_secs(30),
            "replicas never synced"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;

    let channel = Channel::from_shared(format!("http://{addr}"))
        .expect("uri")
        .connect()
        .await
        .expect("connect");

    println!(
        "write throughput, {clients} clients, {secs} s per run, 1 master + 2 replicas, loopback"
    );
    println!("{:<8} {:>12} {:>14}", "acks", "calls/s", "applied/s");
    // A short warm-up so the first row is not slower than the rest.
    run(&channel, Acks::Leader, clients, Duration::from_secs(1)).await;
    for (name, acks) in [
        ("NONE", Acks::None),
        ("LEADER", Acks::Leader),
        ("ALL", Acks::All),
    ] {
        let before = master.database().latest_lsn();
        let (calls, took) = run(&channel, acks, clients, duration).await;
        let call_rate = calls as f64 / took.as_secs_f64();
        // NONE returns before the write is applied: also time until the master and both
        // replicas have everything, which is what the node sustains.
        let target_wait = Instant::now();
        loop {
            let latest = master.database().latest_lsn();
            let all_there = replicas.iter().all(|r| r.applied_lsn() >= latest);
            if all_there && latest.saturating_sub(before) > 0 {
                break;
            }
            if target_wait.elapsed() > Duration::from_secs(60) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let applied_rate = calls as f64 / (took + target_wait.elapsed()).as_secs_f64();
        println!("{name:<8} {call_rate:>12.0} {applied_rate:>14.0}");
    }
}
