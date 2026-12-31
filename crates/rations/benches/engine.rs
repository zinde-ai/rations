//! Criterion benchmarks of the `Rations` engine on Rations alone (T190): `HSET` with an index
//! maintained, `FT.SEARCH` shapes and `FT.AGGREGATE` shapes, through the library API.
//!
//! `RATIONS_BENCH_SIZES=1000,5000` overrides the number of hashes (default 10,000 and 100,000).

// `criterion_group!` generates an undocumented public function.
#![allow(missing_docs)]

use std::sync::Barrier;
use std::time::{Duration, Instant};

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use rations::db::{Config, Database};
use rations::engine::{
    AggregateOptions, IndexDefinition, IndexField, Rations, Reduce, SearchOptions,
};
use rations::query::Order;

const CATEGORIES: [&str; 8] = [
    "shoes", "hats", "coats", "bags", "belts", "socks", "scarves", "gloves",
];
const WORDS: [&str; 10] = [
    "red", "blue", "green", "fast", "slow", "light", "heavy", "soft", "warm", "cool",
];

/// The writers of `hset_indexed_4_threads`.
const THREADS: usize = 4;

fn sizes() -> Vec<usize> {
    std::env::var("RATIONS_BENCH_SIZES")
        .ok()
        .map(|v| v.split(',').filter_map(|s| s.trim().parse().ok()).collect())
        .filter(|v: &Vec<usize>| !v.is_empty())
        .unwrap_or_else(|| vec![10_000, 100_000])
}

fn fields(i: usize) -> [(&'static str, Vec<u8>); 3] {
    let title = format!("{} {} item {i}", WORDS[i % 10], WORDS[(i / 10) % 10]);
    [
        ("title", title.into_bytes()),
        ("cat", CATEGORIES[i % 8].as_bytes().to_vec()),
        ("price", ((i * 7) % 1000).to_string().into_bytes()),
    ]
}

fn write(engine: &Rations, i: usize) {
    let f = fields(i);
    let pairs: Vec<(&str, &[u8])> = f.iter().map(|(n, v)| (*n, v.as_slice())).collect();
    engine
        .hash_set(&format!("item:{i}"), &pairs)
        .expect("hash_set succeeds");
}

/// The time in which `THREADS` threads at once write `each` hashes each, no two the same one.
fn write_side_by_side(engine: &Rations, size: usize, each: u64) -> Duration {
    let barrier = Barrier::new(THREADS + 1);
    std::thread::scope(|scope| {
        let threads: Vec<_> = (0..THREADS)
            .map(|thread| {
                let barrier = &barrier;
                scope.spawn(move || {
                    let mine = (thread..size).step_by(THREADS).cycle();
                    barrier.wait();
                    for i in mine.take(each as usize) {
                        write(engine, i);
                    }
                })
            })
            .collect();
        // Before the wait: afterwards the writers may have all the CPUs.
        let start = Instant::now();
        barrier.wait();
        for thread in threads {
            thread.join().expect("a writer ends");
        }
        start.elapsed()
    })
}

fn engine(size: usize, log_enabled: bool) -> Rations {
    let engine = Rations::over(Database::new(Config {
        log_enabled,
        ..Config::default()
    }));
    engine
        .create_index(
            &IndexDefinition::new("shop")
                .prefix("item:")
                .field(IndexField::text("title"))
                .field(IndexField::tag("cat"))
                .field(IndexField::numeric("price").sortable()),
        )
        .expect("index is created");
    for i in 0..size {
        write(&engine, i);
    }
    engine
}

fn bench(c: &mut Criterion) {
    for size in sizes() {
        let logged = engine(size, true);
        let engine = engine(size, false);
        let mut group = c.benchmark_group(format!("engine/{size}"));
        group
            .warm_up_time(Duration::from_millis(500))
            .measurement_time(Duration::from_secs(2))
            .sample_size(10);

        group.throughput(Throughput::Elements(1));
        let mut next = size;
        group.bench_function("hset_indexed", |b| {
            b.iter(|| {
                write(&engine, next % size);
                next += 1;
            });
        });

        group.throughput(Throughput::Elements(THREADS as u64));
        for (log, engine) in [("log_off", &engine), ("log_on", &logged)] {
            group.bench_function(BenchmarkId::new("hset_indexed_4_threads", log), |b| {
                b.iter_custom(|each| write_side_by_side(engine, size, each));
            });
        }
        drop(logged);
        group.throughput(Throughput::Elements(1));

        let page = SearchOptions::new().limit(0, 10);
        group.bench_function("search_tag", |b| {
            b.iter(|| black_box(engine.search("shop", "@cat:{shoes}", &page).unwrap().total));
        });
        group.bench_function("search_word", |b| {
            b.iter(|| black_box(engine.search("shop", "red", &page).unwrap().total));
        });
        group.bench_function("search_range_sorted", |b| {
            let options = SearchOptions::new()
                .sort_by("price", Order::Desc)
                .limit(0, 10);
            b.iter(|| {
                black_box(
                    engine
                        .search("shop", "@price:[100 400]", &options)
                        .unwrap()
                        .total,
                )
            });
        });

        group.bench_function("aggregate_group_count_sum", |b| {
            let options = AggregateOptions::new()
                .group_by(
                    &["cat"],
                    &[
                        Reduce::count().alias("n"),
                        Reduce::new("SUM", &["@price"]).alias("total"),
                    ],
                )
                .sort_by(&[("total", Order::Desc)], None);
            b.iter(|| black_box(engine.aggregate("shop", "*", &options).unwrap().total));
        });
        group.bench_function("aggregate_apply_filter", |b| {
            let options = AggregateOptions::new()
                .group_by(&["cat"], &[Reduce::new("AVG", &["@price"]).alias("avg")])
                .apply("@avg * 2", "double")
                .filter("@double > 100");
            b.iter(|| black_box(engine.aggregate("shop", "*", &options).unwrap().total));
        });
        group.finish();
    }
}

criterion_group!(benches, bench);
criterion_main!(benches);
