//! Snapshots under load: how a full snapshot affects concurrent
//! writes and searches. One collection shaped like the T060 aggregation benchmark
//! (`category` text with 16 values, `price` and `rank` numeric), 8 shards, the write log on.
//! While one thread writes `price` updates at a fixed 1 000/s and two threads run grouped
//! COUNT searches over a 1 % `rank` window in a closed loop, three phases run in turn:
//! no snapshots, a snapshot every second, snapshots back to back, and snapshots back to
//! back without the writer (so the difference to the previous phase is locking, and the
//! difference to the first is the CPU the encoding takes).
//!
//! Prints one line per phase. Write latency is reported as **service time** (from the
//! call to its return, i.e. how long the write waited for its shard) and from its
//! scheduled time (which also counts the backlog behind a slow write on the single
//! writer thread). Run with `cargo bench -p rations --bench snapshot_load`;
//! `RATIONS_BENCH_RECORDS` (default 1 000 000) and `RATIONS_BENCH_SECS` (seconds per
//! phase, default 8) override the size.

// A plain `main` bench: no criterion group.
#![allow(missing_docs)]

use std::num::NonZeroUsize;
use std::ops::Bound::Included;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::query::filter::Filter;
use rations::query::Query;
use rations::schema::Schema;
use rations::Number;

const SHARDS: usize = 8;
const WRITES_PER_SECOND: u64 = 1_000;
const SEARCHERS: usize = 2;

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// The `p` quantile (0..=1) of `values` in milliseconds, sorting them.
fn quantile(values: &mut [f64], p: f64) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    values.sort_by(f64::total_cmp);
    let at = ((values.len() - 1) as f64 * p).round() as usize;
    values[at]
}

fn millis(since: Instant) -> f64 {
    since.elapsed().as_secs_f64() * 1e3
}

enum Snapshots {
    Off,
    Every(Duration),
    BackToBack,
}

fn writer(coll: Collection, records: u64, stop: Arc<AtomicBool>) -> (Vec<f64>, Vec<f64>) {
    let (mut service, mut scheduled) = (Vec::new(), Vec::new());
    let start = Instant::now();
    let mut i = 0u64;
    while !stop.load(Ordering::Relaxed) {
        let due = start + Duration::from_micros(i * 1_000_000 / WRITES_PER_SECOND);
        if let Some(wait) = due.checked_duration_since(Instant::now()) {
            thread::sleep(wait);
        }
        let key = ((i * 7919) % records).to_string();
        let price = ((i * 37 + 503) % 1000).to_string();
        let call = Instant::now();
        coll.set_fields(&key, &[("price", price.as_bytes())])
            .expect("write");
        service.push(millis(call));
        scheduled.push(millis(due));
        i += 1;
    }
    (service, scheduled)
}

fn searcher(coll: Collection, records: u64, first: u64, stop: Arc<AtomicBool>) -> Vec<f64> {
    let mut latencies = Vec::new();
    let width = (records / 100).max(1);
    let mut i = first;
    while !stop.load(Ordering::Relaxed) {
        let lo = (i % 16) * (records - width) / 15;
        let bound = |v: u64| Number::new(v as f64).expect("finite");
        let query = Query::new()
            .filter(Filter::range(
                "rank",
                Included(bound(lo)),
                Included(bound(lo + width - 1)),
            ))
            .group_by(["category"])
            .limit(16);
        let call = Instant::now();
        std::hint::black_box(coll.query(&query).expect("query"));
        latencies.push(millis(call));
        i += 1;
    }
    latencies
}

fn phase(
    db: &Arc<Database>,
    records: u64,
    seconds: u64,
    label: &str,
    snapshots: Snapshots,
    writes: bool,
) {
    let coll = db.collection("idx").expect("collection");
    let stop = Arc::new(AtomicBool::new(false));
    let write = {
        let (coll, stop) = (coll.clone(), Arc::clone(&stop));
        thread::spawn(move || {
            if writes {
                writer(coll, records, stop)
            } else {
                (Vec::new(), Vec::new())
            }
        })
    };
    let searches: Vec<_> = (0..SEARCHERS as u64)
        .map(|s| {
            let (coll, stop) = (coll.clone(), Arc::clone(&stop));
            thread::spawn(move || searcher(coll, records, s, stop))
        })
        .collect();
    let snapshot_times = Arc::new(Mutex::new(Vec::new()));
    let snapshotter = {
        let (db, stop, times) = (
            Arc::clone(db),
            Arc::clone(&stop),
            Arc::clone(&snapshot_times),
        );
        thread::spawn(move || {
            let every = match snapshots {
                Snapshots::Off => return,
                Snapshots::Every(every) => Some(every),
                Snapshots::BackToBack => None,
            };
            let start = Instant::now();
            let mut n = 0u32;
            while !stop.load(Ordering::Relaxed) {
                if let Some(every) = every {
                    if let Some(wait) = (start + every * n).checked_duration_since(Instant::now()) {
                        thread::sleep(wait);
                    }
                    n += 1;
                }
                let call = Instant::now();
                db.snapshot_to(std::io::sink()).expect("snapshot");
                times.lock().expect("times").push(millis(call));
            }
        })
    };
    thread::sleep(Duration::from_secs(seconds));
    stop.store(true, Ordering::Relaxed);
    let (mut service, mut scheduled) = write.join().expect("writer");
    let mut search: Vec<f64> = searches
        .into_iter()
        .flat_map(|s| s.join().expect("searcher"))
        .collect();
    snapshotter.join().expect("snapshotter");
    let mut snaps = snapshot_times.lock().expect("times").clone();
    let snap = if snaps.is_empty() {
        String::new()
    } else {
        format!(
            " | {} snapshots, median {:.0} ms",
            snaps.len(),
            quantile(&mut snaps, 0.5)
        )
    };
    let writes = if service.is_empty() {
        "no writes".to_owned()
    } else {
        format!(
            "write service p99 {:.2} max {:.1} ms, from schedule p99 {:.1} ms",
            quantile(&mut service, 0.99),
            quantile(&mut service, 1.0),
            quantile(&mut scheduled, 0.99),
        )
    };
    println!(
        "{label:<23} | searches {:>5.0}/s p50 {:.2} p99 {:.2} max {:.1} ms | {writes}{snap}",
        search.len() as f64 / seconds as f64,
        quantile(&mut search, 0.5),
        quantile(&mut search, 0.99),
        quantile(&mut search, 1.0),
    );
}

fn main() {
    // `cargo bench` passes `--bench`; a plain `cargo test --benches` passes nothing
    // and should not spend a minute here.
    if !std::env::args().any(|a| a == "--bench") {
        return;
    }
    let records = env("RATIONS_BENCH_RECORDS", 1_000_000).max(100);
    let seconds = env("RATIONS_BENCH_SECS", 8).max(1);
    let db = Arc::new(Database::new(Config {
        shards_per_collection: NonZeroUsize::new(SHARDS).expect("nonzero"),
        log_enabled: true,
        ..Config::default()
    }));
    let schema = Schema::new()
        .text("category")
        .numeric("price")
        .numeric("rank");
    let coll = db.create_collection("idx", schema).expect("collection");
    let load = Instant::now();
    for i in 0..records {
        let (category, price, rank) = (
            format!("c{}", i % 16),
            ((i * 37) % 1000).to_string(),
            i.to_string(),
        );
        coll.insert(
            &i.to_string(),
            &[
                ("category", category.as_bytes()),
                ("price", price.as_bytes()),
                ("rank", rank.as_bytes()),
            ],
        )
        .expect("insert");
    }
    let mut bytes = Vec::new();
    let idle = Instant::now();
    db.snapshot_to(&mut bytes).expect("snapshot");
    println!(
        "{records} records in {SHARDS} shards loaded in {:.1} s; idle snapshot {:.1} MiB in {:.0} ms",
        load.elapsed().as_secs_f64(),
        bytes.len() as f64 / (1 << 20) as f64,
        millis(idle),
    );
    drop(bytes);
    phase(&db, records, seconds, "no snapshots", Snapshots::Off, true);
    phase(
        &db,
        records,
        seconds,
        "snapshot every 1 s",
        Snapshots::Every(Duration::from_secs(1)),
        true,
    );
    phase(
        &db,
        records,
        seconds,
        "back-to-back snapshots",
        Snapshots::BackToBack,
        true,
    );
    // The same without writes: what is left is the CPU the encoding takes, not locking.
    phase(
        &db,
        records,
        seconds,
        "back-to-back, no writes",
        Snapshots::BackToBack,
        false,
    );
}
