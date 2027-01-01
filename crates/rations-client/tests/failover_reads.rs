//! A client reads on while the master of its partition is killed and another pod takes over.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations_client::{
    AggregateOptions, Client, ClientConfig, Error, IndexDefinition, IndexField, Order, Reduce,
    RetryPolicy, SearchOptions,
};
use tokio::task::JoinHandle;

#[path = "../../rations-server/tests/support/cut_pods.rs"]
mod cut_pods;

use cut_pods::{wait_until, Cluster, Setup};

/// Long enough that the client's tries do not outlast the time without a master by themselves.
const LEASE: Duration = Duration::from_secs(4);
const DOCS: usize = 200;

#[derive(Clone, Copy, Debug)]
enum Read {
    Search,
    Aggregate,
    Record,
}

impl Read {
    /// Runs the read number `turn`; the error says what is wrong with the answer.
    async fn run(self, client: &Client, turn: usize) -> Result<(), String> {
        let failed = |error: Error| error.to_string();
        let right = match self {
            Read::Search => {
                let options = SearchOptions::new()
                    .sort_by("n", Order::Asc)
                    .limit(0, DOCS * 2);
                let found = client.search("ix", "*", &options).await.map_err(failed)?;
                let keys = found.documents.iter().map(|d| d.key.clone());
                found.total == DOCS as u64 && keys.eq((0..DOCS).map(|i| format!("d:{i}")))
            }
            Read::Aggregate => {
                let sum = Reduce::new("SUM", &["@n"]).alias("sum");
                let options = AggregateOptions::new().group_by(&[], &[sum]);
                let sums = client.aggregate("ix", "*", &options).await;
                let sums = sums.map_err(failed)?;
                let sum = sums.rows.first().and_then(|row| row.first()?.1.as_f64());
                sum == Some((DOCS * (DOCS - 1) / 2) as f64)
            }
            Read::Record => {
                let i = turn % DOCS;
                let got = client.hash_get(&format!("d:{i}"), "n").await;
                got.map_err(failed)? == Some(i.to_string().into_bytes())
            }
        };
        right.then_some(()).ok_or("a wrong answer".to_owned())
    }
}

/// One finished read.
struct Done {
    at: Instant,
    took: Duration,
    answer: Result<(), String>,
}

/// Reads one after the other without a pause until `stop`.
fn reader(read: Read, client: Client, stop: Arc<AtomicBool>) -> JoinHandle<Vec<Done>> {
    tokio::spawn(async move {
        let mut done = Vec::new();
        while !stop.load(Ordering::SeqCst) {
            let at = Instant::now();
            let answer = read.run(&client, done.len()).await;
            let took = at.elapsed();
            done.push(Done { at, took, answer });
        }
        done
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_read_fails_while_a_master_is_killed() {
    let cluster = Cluster::start(&Setup::new(3, false, LEASE)).await;
    let pods = cluster.pods.iter().map(|pod| pod.addr().to_string());
    // Few tries: with the default ones a read would outlast the time without a master by waiting.
    let config = ClientConfig::new(pods).retry(RetryPolicy {
        max_attempts: 4,
        max_delay: Duration::from_secs(2),
        ..RetryPolicy::default()
    });
    let client = Client::connect(config).await.unwrap();
    let index = IndexDefinition::new("ix")
        .prefix("d:")
        .field(IndexField::numeric("n").sortable());
    client.create_index(&index).await.unwrap();
    for i in 0..DOCS {
        let n = i.to_string();
        let fields = [("n", n.as_bytes())];
        client.hash_set(&format!("d:{i}"), &fields).await.unwrap();
    }
    cluster.replicated().await;

    let stop = Arc::new(AtomicBool::new(false));
    let readers = [Read::Search, Read::Aggregate, Read::Record]
        .map(|read| (read, reader(read, client.clone(), Arc::clone(&stop))));
    tokio::time::sleep(Duration::from_millis(300)).await;
    cluster.pods[0].die_with_successor().await;
    let killed = Instant::now();
    wait_until("a new master", || cluster.successor().is_some()).await;
    let led = Instant::now();
    // The reads go over to the new master.
    tokio::time::sleep(Duration::from_secs(1)).await;
    stop.store(true, Ordering::SeqCst);

    let (mut slowest, mut count, mut wrong) = (Duration::ZERO, 0, Vec::new());
    for (read, reader) in readers {
        let done = reader.await.unwrap();
        let in_between = |d: &&Done| d.at > killed && d.at + d.took < led;
        let without_master = done.iter().filter(in_between).count();
        if without_master == 0 {
            wrong.push(format!("no {read:?} was answered without a master"));
        }
        for d in done {
            count += 1;
            slowest = slowest.max(d.took);
            if let Err(why) = d.answer {
                let after = d.at.saturating_duration_since(killed);
                let took = d.took;
                wrong.push(format!(
                    "{read:?} {after:?} after the kill, in {took:?}: {why}"
                ));
            }
        }
    }
    println!("no master led for {:?}", led - killed);
    println!("the slowest of {count} reads took {slowest:?}");
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
