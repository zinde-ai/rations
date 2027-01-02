//! A client writes on while the master of its partition is killed and another pod takes over.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rations_client::{Client, ClientConfig, Error};
use tokio::task::JoinHandle;

#[path = "../../rations-server/tests/support/cut_pods.rs"]
mod cut_pods;

use cut_pods::{wait_until, Cluster, Setup};

/// At least 2 s, with room for a slow machine in the time without a master that the test asks for.
const LEASE: Duration = Duration::from_millis(2500);
const WRITERS: usize = 3;

/// One finished write.
struct Done {
    key: String,
    at: Instant,
    took: Duration,
    answer: Result<usize, Error>,
}

/// Writes new keys one after the other without a pause until `stop`.
fn writer(name: String, client: Client, stop: Arc<AtomicBool>) -> JoinHandle<Vec<Done>> {
    tokio::spawn(async move {
        let mut done = Vec::new();
        while !stop.load(Ordering::SeqCst) {
            let key = format!("{name}:{}", done.len());
            let at = Instant::now();
            let answer = client.hash_set(&key, &[("k", key.as_bytes())]).await;
            let took = at.elapsed();
            done.push(Done {
                key,
                at,
                took,
                answer,
            });
        }
        done
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_write_fails_while_a_master_is_killed() {
    let cluster = Cluster::start(&Setup::new(3, false, LEASE)).await;
    let pods = cluster.pods.iter().map(|pod| pod.addr().to_string());
    let client = Client::connect(ClientConfig::new(pods)).await.unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let start = |name: String| writer(name, client.clone(), Arc::clone(&stop));
    let mut writers: Vec<_> = (0..WRITERS).map(|w| start(format!("early{w}"))).collect();
    tokio::time::sleep(Duration::from_millis(300)).await;
    cluster.pods[0].die_with_successor().await;
    let killed = Instant::now();
    // The writers so far wait in a call that began before this. These begin while no master leads.
    tokio::time::sleep(Duration::from_millis(100)).await;
    writers.extend((0..WRITERS).map(|w| start(format!("late{w}"))));
    wait_until("a new master", || cluster.successor().is_some()).await;
    let led = Instant::now();
    // The writes go over to the new master.
    tokio::time::sleep(Duration::from_secs(1)).await;
    stop.store(true, Ordering::SeqCst);

    let away = led - killed;
    println!("no master led for {away:?}");
    assert!(away >= Duration::from_millis(1500), "only {away:?}");

    let (mut slowest, mut count, mut without_master) = (Duration::ZERO, 0, 0);
    let (mut wrong, mut confirmed) = (Vec::new(), Vec::new());
    for writer in writers {
        for d in writer.await.unwrap() {
            count += 1;
            slowest = slowest.max(d.took);
            if let Err(error) = d.answer {
                let after = d.at.saturating_duration_since(killed);
                let took = d.took;
                wrong.push(format!("{after:?} after the kill, in {took:?}: {error}"));
                continue;
            }
            without_master += usize::from(d.at > killed && d.at < led);
            if d.at + d.took > led {
                confirmed.push(d.key);
            }
        }
    }
    println!("the slowest of {count} writes took {slowest:?}");
    wrong.truncate(20);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    assert!(without_master > 0, "no write began while no master led");
    assert!(!confirmed.is_empty(), "no write after the takeover");
    for key in confirmed {
        let got = client.hash_get(&key, "k").await.unwrap();
        assert_eq!(got.as_deref(), Some(key.as_bytes()), "{key} is lost");
    }
}
