//! Criterion benchmarks: insert, bulk load, loading a snapshot file, filters, numeric ranges, sort, deep pages, grouping and a
//! concurrent read+write mix, look-ups by key, and tag patterns.
//!
//! Sizes: 100 K and 1 M records; add 10 M with `RATIONS_BENCH_10M=1`.
//! `RATIONS_BENCH_SIZES=1000,5000` overrides the sizes for a quick smoke run.

// `criterion_group!` generates an undocumented public function.
#![allow(missing_docs)]

mod support;

use std::ops::Bound::{Excluded, Included, Unbounded};
use std::time::{Duration, Instant};

use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use rations::bulk::BatchOptions;
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::query::filter::{Filter, Pattern};
use rations::query::group::Reducer;
use rations::query::{Order, Query};
use rations::schema::{Schema, TagOptions};
use rations::Number;
use support::{empty, in_dir, label, loaded, mix, sizes, snapshot_into, Generator};

fn num(v: f64) -> Number {
    Number::new(v).expect("finite")
}

fn configure(c: &mut Criterion) -> Criterion {
    let _ = c;
    Criterion::default()
        .warm_up_time(Duration::from_millis(500))
        .measurement_time(Duration::from_secs(2))
        .sample_size(10)
}

/// Runs a `count_only` query so the benchmark times the filter, not row building.
fn count(items: &Collection, filter: Filter) -> u64 {
    items
        .query(&Query::new().filter(filter).count_only())
        .expect("query")
        .total
}

fn bulk_and_insert(c: &mut Criterion) {
    let mut group = c.benchmark_group("load");
    for n in sizes() {
        let gen = Generator::new(n);
        group.throughput(Throughput::Elements(n as u64));
        group.bench_function(format!("bulk_load/{}", label(n)), |b| {
            b.iter_custom(|iters| {
                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    let (_db, items) = empty(&gen);
                    let records: Vec<_> = gen.iter().collect();
                    let start = Instant::now();
                    let report = items.insert_batch(records, BatchOptions::default());
                    total += start.elapsed();
                    assert_eq!(report.loaded, n);
                }
                total
            })
        });
    }
    let dir = std::env::temp_dir().join(format!("rations-bench-open-{}", std::process::id()));
    for n in sizes() {
        snapshot_into(&loaded(&Generator::new(n)).0, &dir);
        group.throughput(Throughput::Elements(n as u64));
        group.bench_function(format!("open_snapshot/{}", label(n)), |b| {
            b.iter_custom(|iters| {
                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    let start = Instant::now();
                    let db = Database::open(in_dir(&dir)).expect("open");
                    total += start.elapsed();
                    assert_eq!(db.collection("items").expect("items").len(), n);
                }
                total
            })
        });
    }
    let _ = std::fs::remove_dir_all(&dir);
    // One-by-one inserts into an empty collection, once, at up to 100 K records.
    {
        let n = sizes().into_iter().min().unwrap_or(0).min(100_000);
        let one_by_one = n;
        group.throughput(Throughput::Elements(one_by_one as u64));
        group.bench_function(format!("insert_one_by_one/{}", label(one_by_one)), |b| {
            let small = Generator::new(one_by_one);
            let records: Vec<_> = small.pairs().collect();
            b.iter_custom(|iters| {
                let mut total = Duration::ZERO;
                for _ in 0..iters {
                    let (_db, items) = empty(&small);
                    let start = Instant::now();
                    for (key, fields) in &records {
                        let fields: Vec<(&str, &[u8])> = fields
                            .iter()
                            .map(|(k, v)| (k.as_str(), v.as_bytes()))
                            .collect();
                        items.insert(key, &fields).expect("insert");
                    }
                    total += start.elapsed();
                }
                total
            })
        });
    }
    group.finish();
}

fn single_insert(c: &mut Criterion) {
    let mut group = c.benchmark_group("insert_into_loaded");
    for n in sizes() {
        let gen = Generator::new(n);
        let (_db, items) = loaded(&gen);
        let mut next = n;
        group.bench_function(label(n), |b| {
            b.iter(|| {
                let fields = gen.record(next);
                let fields: Vec<(&str, &[u8])> = fields
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_bytes()))
                    .collect();
                items
                    .insert(&gen.key(next), black_box(&fields))
                    .expect("insert");
                next += 1;
            })
        });
    }
    group.finish();
}

fn filters(c: &mut Criterion) {
    let mut group = c.benchmark_group("filter");
    for n in sizes() {
        let gen = Generator::new(n);
        let (_db, items) = loaded(&gen);
        let v = |i: u64| format!("{i:0>12}");
        let cases: Vec<(&str, Filter)> = vec![
            ("eq", Filter::eq("t0", v(7))),
            ("eq_unique", Filter::eq("t2", v(n as u64 / 2))),
            (
                "and",
                Filter::and([Filter::eq("t0", v(7)), Filter::eq("t1", v(3))]),
            ),
            (
                "or",
                Filter::or([Filter::eq("t0", v(7)), Filter::eq("t1", v(3))]),
            ),
            ("not", Filter::eq("t0", v(7)).negated()),
            ("in_10", Filter::one_of("t0", (0..10).map(v))),
        ];
        for (name, filter) in cases {
            group.bench_function(format!("{name}/{}", label(n)), |b| {
                b.iter(|| black_box(count(&items, filter.clone())))
            });
        }
    }
    group.finish();
}

/// Tag patterns (T083): a prefix pattern reads only the matching range of a field's sorted
/// tags; a suffix pattern reads every distinct tag. `low`: 8 tags; `high`: one per record.
fn tag_patterns(c: &mut Criterion) {
    let mut group = c.benchmark_group("tag_pattern");
    for n in sizes() {
        let db = Database::new(Config::default());
        let items = db
            .create_collection(
                "tags",
                Schema::new()
                    .tag("low", TagOptions::default())
                    .tag("high", TagOptions::default()),
            )
            .expect("collection");
        for i in 0..n {
            let low = format!("cat{}", i % 8);
            let high = format!("item-{i:08}");
            items
                .insert(
                    &format!("k{i}"),
                    &[("low", low.as_bytes()), ("high", high.as_bytes())],
                )
                .expect("insert");
        }
        let pattern = |field: &str, p: Pattern| Filter::Pattern(field.into(), p);
        let cases: Vec<(&str, Filter)> = vec![
            ("exact_low", Filter::eq("low", "cat3")),
            (
                "prefix_low",
                pattern("low", Pattern::Prefix(b"cat".to_vec())),
            ),
            (
                "suffix_low",
                pattern("low", Pattern::Suffix(b"t3".to_vec())),
            ),
            (
                "exact_high",
                Filter::eq("high", format!("item-{:08}", n / 2)),
            ),
            // About 1% of the records (100 of every 10,000 ids).
            (
                "prefix_high",
                pattern("high", Pattern::Prefix(b"item-000012".to_vec())),
            ),
            (
                "suffix_high",
                pattern("high", Pattern::Suffix(b"42".to_vec())),
            ),
        ];
        for (name, filter) in cases {
            group.bench_function(format!("{name}/{}", label(n)), |b| {
                b.iter(|| black_box(count(&items, filter.clone())))
            });
        }
    }
    group.finish();
}

fn ranges(c: &mut Criterion) {
    let mut group = c.benchmark_group("range");
    for n in sizes() {
        let gen = Generator::new(n);
        let (_db, items) = loaded(&gen);
        // n0: 100 distinct values. n2: unique per record, values 0 .. 7n (high cardinality).
        let top = 7.0 * n as f64;
        let cases: Vec<(&str, Filter)> = vec![
            (
                "low_card_wide_50pct",
                Filter::range("n0", Included(num(0.0)), Excluded(num(50.0))),
            ),
            (
                "high_card_narrow_0.1pct",
                Filter::range("n2", Included(num(0.0)), Excluded(num(top * 0.001))),
            ),
            (
                "high_card_wide_10pct",
                Filter::range("n2", Included(num(0.0)), Excluded(num(top * 0.1))),
            ),
            (
                "high_card_wide_50pct",
                Filter::range("n2", Included(num(0.0)), Excluded(num(top * 0.5))),
            ),
            (
                "high_card_open_ended",
                Filter::range("n2", Included(num(top * 0.5)), Unbounded),
            ),
        ];
        for (name, filter) in cases {
            group.bench_function(format!("{name}/{}", label(n)), |b| {
                b.iter(|| black_box(count(&items, filter.clone())))
            });
        }
    }
    group.finish();
}

fn paging(c: &mut Criterion) {
    let mut group = c.benchmark_group("page");
    for n in sizes() {
        let gen = Generator::new(n);
        let (_db, items) = loaded(&gen);
        let queries: Vec<(&str, Query)> = vec![
            ("unsorted_top100", Query::new().limit(100)),
            (
                "unsorted_offset_10pct",
                Query::new().offset(n / 10).limit(100),
            ),
        ];
        for (name, query) in queries {
            group.bench_function(format!("{name}/{}", label(n)), |b| {
                b.iter(|| black_box(items.query(&query).expect("query").rows.len()))
            });
        }
    }
    group.finish();
}

/// A page of 10 of a sorted query: the first, and the one after 10,000 rows, reached by offset and
/// by the position of the last row before it (what a page token holds).
fn deep_paging(c: &mut Criterion) {
    const PAGE: usize = 10;
    let mut group = c.benchmark_group("deep_page");
    for n in sizes() {
        let gen = Generator::new(n);
        let (_db, items) = loaded(&gen);
        // The smoke run with a few records goes as deep as it can.
        let depth = 10_000.min(n - PAGE);
        let sorted = Query::new().sort_by("n1", Order::Asc);
        let before = items.query(&sorted.clone().limit(depth)).expect("query");
        let position = before.position.expect("the position of a full page");
        let queries = [
            ("first", sorted.clone().limit(PAGE)),
            ("offset_10k", sorted.clone().offset(depth).limit(PAGE)),
            ("token_10k", sorted.after(position).limit(PAGE)),
        ];
        let keys = |query: &Query| -> Vec<_> {
            let rows = items.query(query).expect("query").rows;
            rows.into_iter().map(|row| row.key).collect()
        };
        assert_eq!(keys(&queries[1].1), keys(&queries[2].1));
        for (name, query) in queries {
            group.bench_function(format!("{name}/{}", label(n)), |b| {
                b.iter(|| black_box(items.query(&query).expect("query").rows.len()))
            });
        }
    }
    group.finish();
}

fn sorting(c: &mut Criterion) {
    let mut group = c.benchmark_group("sort");
    for n in sizes() {
        let gen = Generator::new(n);
        let (_db, items) = loaded(&gen);
        let queries: Vec<(&str, Query)> = vec![
            (
                "numeric_high_card_top100",
                Query::new().sort_by("n2", Order::Desc).limit(100),
            ),
            (
                "text_low_card_top100",
                Query::new().sort_by("t0", Order::Asc).limit(100),
            ),
            (
                "two_keys_top100",
                Query::new()
                    .sort_by("n0", Order::Asc)
                    .sort_by("n2", Order::Desc)
                    .limit(100),
            ),
            (
                "filtered_top100",
                Query::new()
                    .filter(Filter::eq("t0", format!("{:0>12}", 7)))
                    .sort_by("n2", Order::Asc)
                    .limit(100),
            ),
            (
                "deep_page_offset_10pct",
                Query::new()
                    .sort_by("n2", Order::Asc)
                    .offset(n / 10)
                    .limit(100),
            ),
        ];
        for (name, query) in queries {
            group.bench_function(format!("{name}/{}", label(n)), |b| {
                b.iter(|| black_box(items.query(&query).expect("query").rows.len()))
            });
        }
    }
    group.finish();
}

fn grouping(c: &mut Criterion) {
    let mut group = c.benchmark_group("group");
    for n in sizes() {
        let gen = Generator::new(n);
        let (_db, items) = loaded(&gen);
        let queries: Vec<(&str, Query)> = vec![
            ("count_low_card", Query::new().group_by(["t0"])),
            (
                "count_low_card_filtered",
                Query::new()
                    .filter(Filter::eq("t1", format!("{:0>12}", 3)))
                    .group_by(["t0"]),
            ),
            ("count_two_fields", Query::new().group_by(["t0", "t1"])),
            (
                "reducers_low_card",
                Query::new().group_by(["t0"]).reduce([
                    Reducer::count(),
                    Reducer::sum("n1"),
                    Reducer::min("n1"),
                    Reducer::max("n1"),
                    Reducer::avg("n1"),
                ]),
            ),
            (
                "reducers_no_group",
                Query::new().reduce([Reducer::sum("n2"), Reducer::avg("n2")]),
            ),
        ];
        for (name, query) in queries {
            group.bench_function(format!("{name}/{}", label(n)), |b| {
                b.iter(|| black_box(items.query(&query).expect("query").groups.len()))
            });
        }
    }
    group.finish();
}

/// A record found by its key, the keys taken in no order: whether it is there, and its fields.
fn lookups(c: &mut Criterion) {
    let mut group = c.benchmark_group("lookup");
    for n in sizes() {
        let gen = Generator::new(n);
        let (_db, items) = loaded(&gen);
        let keys: Vec<String> = (0..n)
            .map(|i| gen.key((mix(i as u64) % n as u64) as usize))
            .collect();
        let mut next = keys.iter().cycle();
        group.bench_function(format!("exists/{}", label(n)), |b| {
            b.iter(|| black_box(next.next().is_some_and(|key| items.exists(key))))
        });
        group.bench_function(format!("get/{}", label(n)), |b| {
            b.iter(|| black_box(next.next().and_then(|key| items.get(key))))
        });
    }
    group.finish();
}

/// 4 reader threads running filter queries while 1 writer replaces records.
fn concurrent_mix(c: &mut Criterion) {
    const READERS: usize = 4;
    const READS: usize = 50;
    const WRITES: usize = 500;
    let mut group = c.benchmark_group("concurrent");
    for n in sizes() {
        let gen = Generator::new(n);
        let (_db, items) = loaded(&gen);
        group.bench_function(
            format!("{READERS}r{READS}x_1w{WRITES}x/{}", label(n)),
            |b| {
                b.iter(|| {
                    std::thread::scope(|scope| {
                        for r in 0..READERS {
                            let items = items.clone();
                            scope.spawn(move || {
                                for q in 0..READS {
                                    let value = format!("{:0>12}", (r * READS + q) % 100);
                                    black_box(count(&items, Filter::eq("t0", value)));
                                }
                            });
                        }
                        let items = items.clone();
                        let gen = &gen;
                        scope.spawn(move || {
                            for w in 0..WRITES {
                                let i = (w * 7919) % n;
                                let fields = gen.record(i + 1);
                                let fields: Vec<(&str, &[u8])> = fields
                                    .iter()
                                    .map(|(k, v)| (k.as_str(), v.as_bytes()))
                                    .collect();
                                items.insert(&gen.key(i), &fields).expect("insert");
                            }
                        });
                    });
                })
            },
        );
    }
    group.finish();
}

criterion_group! {
    name = benches;
    config = configure(&mut Criterion::default());
    targets = bulk_and_insert, single_insert, filters, tag_patterns, ranges, paging, deep_paging, sorting, grouping, lookups, concurrent_mix
}
criterion_main!(benches);
