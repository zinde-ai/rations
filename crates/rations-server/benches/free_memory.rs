//! What giving back the memory of deleted records costs: how long `Database::free_unused_memory`
//! takes for one shard, the longest write and read meanwhile, and the live heap before, at its
//! peak and after as the server's allocator counts it. Prints a markdown table; run with
//! `cargo bench -p rations-server --bench free_memory`. `RATIONS_BENCH_MIB` is the size the database is
//! filled to (default 960: what a pod with a limit of 4 GiB may hold), `RATIONS_BENCH_SHARDS`
//! the number of shards (default 2), `RATIONS_BENCH_WRITERS` how many threads write batches of 1,000
//! stored records meanwhile, without a pause (default 0).

#[path = "../../rations/benches/support/mod.rs"]
mod support;

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use rations::bulk::BatchOptions;
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::schema::{Schema, TagOptions};
use support::mix;

#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const MIB: isize = 1 << 20;

fn live_bytes() -> isize {
    tikv_jemalloc_ctl::epoch::advance().expect("jemalloc");
    let live = tikv_jemalloc_ctl::stats::allocated::read().expect("jemalloc");
    isize::try_from(live).expect("bytes")
}

fn setting(name: &str, default: usize) -> usize {
    let set = std::env::var(name).ok();
    set.map_or(default, |v| v.parse().expect("a number"))
}

/// Record `i` in its version `version`: 8 fields, 4 of them indexed.
fn fields(i: u64, version: u64) -> [(&'static str, String); 8] {
    let h = mix(i ^ version << 40);
    [
        ("cat", format!("cat{}", h % 50)),
        ("title", format!("w{} w{} w{}", h % 997, h % 1009, h % 1013)),
        ("price", (h % 10_000).to_string()),
        ("created", (1_700_000_000_000 + i).to_string()),
        ("sku", format!("sku-{i:010}")),
        ("color", format!("color{}", h % 20)),
        ("size", format!("size{}", h % 8)),
        ("note", format!("a note about the item {h:020}")),
    ]
}

fn insert(items: &Collection, i: u64) {
    let fields = fields(i, 0);
    let fields = fields.each_ref().map(|(name, v)| (*name, v.as_bytes()));
    items.insert(&key(i), &fields).expect("insert");
}

fn key(i: u64) -> String {
    format!("item:{i:010}")
}

/// Whether record `i` goes when `percent` of all do.
fn goes(i: u64, percent: u64) -> bool {
    mix(i ^ 0xDE1E) % 100 < percent
}

/// Calls `f` again and again until `stop`, with `pause` in between; returns the longest call.
fn longest(stop: &AtomicBool, pause: Duration, mut f: impl FnMut(u64)) -> Duration {
    let mut longest = Duration::ZERO;
    for n in 0.. {
        if stop.load(Ordering::Relaxed) {
            break;
        }
        let started = Instant::now();
        f(n);
        longest = longest.max(started.elapsed());
        if !pause.is_zero() {
            thread::sleep(pause);
        }
    }
    longest
}

fn main() {
    let mib = isize::try_from(setting("RATIONS_BENCH_MIB", 960)).expect("size");
    let shards = setting("RATIONS_BENCH_SHARDS", 2);
    let writers = setting("RATIONS_BENCH_WRITERS", 0);
    let pause = Duration::from_micros(200);
    println!("| deleted | records left | before | one shard freed in | peak | all freed | longest write | longest batch | longest read |");
    println!("|---|---:|---:|---:|---:|---:|---:|---:|---:|");
    for percent in [10, 20, 25, 30, 50, 75] {
        let empty = live_bytes();
        let db = Database::new(Config {
            shards_per_collection: NonZeroUsize::new(shards).expect("shards"),
            ..Config::default()
        });
        let words = TagOptions {
            words: true,
            ..TagOptions::default()
        };
        let schema = Schema::new()
            .tag("cat", TagOptions::default())
            .tag("title", words)
            .numeric("price")
            .numeric("created");
        let items = db.create_collection("items", schema).expect("create");
        let mut records = 0;
        while live_bytes() - empty < mib * MIB {
            (0..1000).for_each(|n| insert(&items, records + n));
            records += 1000;
        }
        let full = live_bytes() - empty;
        for i in (0..records).filter(|&i| goes(i, percent)) {
            items.delete(&key(i));
        }
        let before = live_bytes() - empty;
        let stop = AtomicBool::new(false);
        let mut took = Vec::new();
        let (write, batch, read, peak) = thread::scope(|s| {
            let write = s.spawn(|| longest(&stop, pause, |n| insert(&items, records + n)));
            let read = s.spawn(|| longest(&stop, pause, |n| drop(items.get(&key(n % records)))));
            let (stop, items) = (&stop, &items);
            let load = |writer: u64| {
                longest(stop, Duration::ZERO, |n| {
                    let ids = (0..).map(|i| mix(writer << 50 ^ n << 20 ^ i) % records);
                    let ids = ids.filter(|&i| !goes(i, percent)).take(1000);
                    let batch = ids.map(|i| (key(i), fields(i, n + 1), None));
                    items.insert_batch(batch, BatchOptions::default());
                })
            };
            let batches: Vec<_> = (0..writers as u64)
                .map(|writer| s.spawn(move || load(writer)))
                .collect();
            let peak = s.spawn(|| {
                let mut peak = 0;
                while !stop.load(Ordering::Relaxed) {
                    peak = peak.max(live_bytes() - empty);
                    thread::sleep(Duration::from_millis(5));
                }
                peak
            });
            let mut started = Instant::now();
            while db.free_unused_memory() {
                took.push(started.elapsed().as_millis());
                started = Instant::now();
            }
            stop.store(true, Ordering::Relaxed);
            (
                write.join().expect("write"),
                batches.into_iter().map(|b| b.join().expect("batch")).max(),
                read.join().expect("read"),
                peak.join().expect("peak"),
            )
        });
        println!(
            "| {percent}% of {records}, {} MiB | {} | {} MiB | {took:?} ms | {} MiB | {} MiB | {} ms | {} ms | {} ms |",
            full / MIB,
            items.len(),
            before / MIB,
            peak / MIB,
            (live_bytes() - empty) / MIB,
            write.as_millis(),
            batch.unwrap_or_default().as_millis(),
            read.as_millis(),
        );
    }
}
