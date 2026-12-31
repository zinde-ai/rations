//! The estimated size of a collection against the memory it really takes, for data that is spread
//! less evenly than that of `index_size.rs`. Each test measures in a process of its own, so that
//! no other test allocates meanwhile.
#![cfg(not(target_env = "msvc"))]

use std::num::NonZeroUsize;
use std::time::Duration;

use rations::bulk::BatchOptions;
use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations};
use rations::schema::{Schema, TagOptions};

#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Set in the process that measures.
const MEASURING: &str = "RATIONS_INDEX_SIZE_EDGE";

/// Bytes this process has allocated and not freed.
fn live_bytes() -> u64 {
    tikv_jemalloc_ctl::epoch::advance().unwrap();
    tikv_jemalloc_ctl::stats::allocated::read().unwrap() as u64
}

/// Runs `measure` in a process that runs only the test `name`.
fn alone(name: &str, measure: impl FnOnce()) {
    if std::env::var_os(MEASURING).is_some() {
        return measure();
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture"])
        .env(MEASURING, "1")
        // Threads keep no freed memory for their next allocations: it counts as allocated but is not
        // a part of the index, and there is more of it on a machine with more CPUs.
        .env("_RJEM_MALLOC_CONF", "tcache:false")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&output.stdout);
    let failed = String::from_utf8_lossy(&output.stderr);
    println!("{said}");
    assert!(output.status.success(), "{failed}");
}

/// The number `i` mixed up: distinct for distinct `i`, in no order.
fn mixed(i: u64) -> u64 {
    i.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 20
}

type Row = (String, Vec<(&'static str, String)>, Option<Duration>);

fn config(shards: usize) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(shards).unwrap(),
        ..Config::default()
    }
}

/// Fails unless the estimate is within `percent` of what a collection really takes that is given
/// `rows` and then changed by `change`.
fn check(
    shards: usize,
    percent: u64,
    schema: Schema,
    rows: impl Iterator<Item = Row>,
    change: impl FnOnce(&Collection),
) {
    let db = Database::new(config(shards));
    let before = live_bytes();
    let items = db.create_collection("items", schema).unwrap();
    let report = items.insert_batch(rows, BatchOptions::default());
    assert!(report.rejected.is_empty());
    drop(report);
    change(&items);
    let real = live_bytes() - before;
    let size = items.memory_estimate();
    let estimate = size.data_bytes + size.index_bytes;
    let off = (estimate as f64 / real as f64 - 1.0) * 100.0;
    let told = format!("really {real}, estimate {estimate} ({off:+.1}%): {size:?}");
    println!("{told}");
    assert!(
        estimate.abs_diff(real) * 100 <= real * percent,
        "more than {percent}% off: {told}"
    );
}

/// Half of the records have the price 0, which is the lowest and so the first value.
#[test]
fn a_frequent_first_number() {
    alone("a_frequent_first_number", || {
        let rows = (0..100_000).map(|i| {
            let price = if i % 2 == 0 { 0 } else { mixed(i) % 1_000_000 };
            (
                format!("item:{i}"),
                vec![("price", price.to_string())],
                None,
            )
        });
        check(1, 15, Schema::new().numeric("price"), rows, |_| {});
    });
}

/// The same in 8 shards, as in `index_size.rs`.
#[test]
fn a_frequent_first_number_in_8_shards() {
    alone("a_frequent_first_number_in_8_shards", || {
        let rows = (0..100_000).map(|i| {
            let price = if i % 2 == 0 { 0 } else { mixed(i) % 1_000_000 };
            (
                format!("item:{i}"),
                vec![("price", price.to_string())],
                None,
            )
        });
        check(8, 15, Schema::new().numeric("price"), rows, |_| {});
    });
}

/// Every text holds the same word besides one of its own, and that word is the first.
#[test]
fn a_word_in_every_text() {
    alone("a_word_in_every_text", || {
        let words = TagOptions {
            words: true,
            stem: true,
            ..TagOptions::default()
        };
        let rows = (0..100_000).map(|i| {
            let body = format!("aaa w{:x}", mixed(i));
            (format!("item:{i}"), vec![("body", body)], None)
        });
        check(1, 15, Schema::new().tag("body", words), rows, |_| {});
    });
}

/// One record out of 100,000 holds a text of 1 MiB. The sample can pass it by, but one that is
/// there once must not be counted for many.
#[test]
fn one_large_first_value() {
    alone("one_large_first_value", || {
        let rows = (0..100_000).map(|i| {
            let note = if i == 0 {
                "x".repeat(1 << 20)
            } else {
                format!("note {}", mixed(i))
            };
            (format!("item:{i}"), vec![("note", note)], None)
        });
        check(1, 15, Schema::new(), rows, |_| {});
    });
}

/// A text of 1 MiB at each of 98 neighbouring positions in turn. The sample takes one or two of
/// these, so it meets the text at least once.
#[test]
fn one_large_value_in_the_middle() {
    alone("one_large_value_in_the_middle", || {
        let note = |i: usize| format!("note {i:06} {}", mixed(i as u64));
        let rows = (0..100_000).map(|i| (format!("item:{i}"), vec![("note", note(i))], None));
        let huge = "x".repeat(1 << 20);
        check(1, 15, Schema::new(), rows, |items| {
            // A value written right after a delete takes the slot of the deleted one.
            let write = |i: usize, value: &str| {
                let key = format!("item:{i}");
                assert!(items.delete(&key));
                items.insert(&key, &[("note", value.as_bytes())]).unwrap();
            };
            let plain = items.memory_estimate().data_bytes;
            let mut met = 0;
            for i in 50_000..50_098 {
                write(i, &huge);
                let more = items.memory_estimate().data_bytes.saturating_sub(plain);
                assert!(more < 3 << 19, "{more} more at {i}");
                met += usize::from(more > 1 << 19);
                write(i, &note(i));
            }
            assert!((1..=2).contains(&met), "{met}");
        });
    });
}

/// One record in 200 holds a text of 100 KB: too many to be taken for rare ones.
/// In one shard, as the keys are spread over more by a random seed and the sample with them.
#[test]
fn some_large_values() {
    alone("some_large_values", || {
        let rows = (0..100_000).map(|i| {
            let mut note = format!("note {}", mixed(i));
            if mixed(i).is_multiple_of(200) {
                note.push_str(&"x".repeat(100_000));
            }
            (format!("item:{i}"), vec![("note", note)], None)
        });
        check(1, 15, Schema::new(), rows, |_| {});
    });
}

/// Only the newest 3 of 100 records are left, as with an expiry time on each.
#[test]
fn only_the_newest_records_are_left() {
    alone("only_the_newest_records_are_left", || {
        let rows = (0..100_000).map(|i| {
            let length = if i % 2 == 0 { 10 } else { 200 };
            let note = format!("{:0length$}", mixed(i));
            let fields = vec![("note", note), ("at", (1_700_000_000 + i).to_string())];
            (format!("item:{i}"), fields, None)
        });
        let schema = Schema::new().text("note").numeric("at");
        check(8, 15, schema, rows, |items| {
            for i in 0..97_000 {
                assert!(items.delete(&format!("item:{i}")));
            }
        });
    });
}

/// Nothing is left, but the tables and slabs keep their size.
#[test]
fn all_records_are_deleted() {
    alone("all_records_are_deleted", || {
        let rows = (0..100_000).map(|i| {
            let fields = vec![("note", format!("n{i}")), ("at", i.to_string())];
            (
                format!("item:{i}"),
                fields,
                Some(Duration::from_secs(9000 + i)),
            )
        });
        let schema = Schema::new().text("note").numeric("at");
        check(8, 25, schema, rows, |items| {
            for i in 0..100_000 {
                assert!(items.delete(&format!("item:{i}")));
            }
        });
    });
}

/// Tags that sort and group without case, several a record, with empty ones.
#[test]
fn folded_tags() {
    alone("folded_tags", || {
        let tags = TagOptions {
            fold_sort: true,
            keep_empty: true,
            ..TagOptions::default()
        };
        let rows = (0..100_000).map(|i| {
            let m = mixed(i);
            let value = format!("Tag{},,\u{dc}ber{}", m % 5000, m % 77);
            (format!("item:{i}"), vec![("tags", value)], None)
        });
        check(8, 15, Schema::new().tag("tags", tags), rows, |_| {});
    });
}

/// Every one of 100,000 records is written ten times, each time with other values.
#[test]
fn records_written_again_and_again() {
    alone("records_written_again_and_again", || {
        let rows = (0..1_000_000).map(|i| {
            let fields = vec![
                ("note", format!("note {}", mixed(i))),
                ("price", (mixed(i) % 100_000).to_string()),
            ];
            (format!("item:{}", i % 100_000), fields, None)
        });
        let schema = Schema::new().text("note").numeric("price");
        check(1, 15, schema, rows, |_| {});
    });
}

/// A text in two languages, and a field that was added to the index later.
#[test]
fn languages_and_an_added_field() {
    alone("languages_and_an_added_field", || {
        let before = live_bytes();
        let engine = Rations::new(config(8));
        let body = IndexField::text("body").languages(&[("en", "english"), ("es", "standard")]);
        let index = IndexDefinition::new("idx").prefix("item:").field(body);
        engine.create_index(&index).unwrap();
        for i in 0..40_000 {
            let text = format!("running w{} w{}", mixed(i) % 9000, mixed(i + 7) % 900);
            let name = if i % 3 == 0 { "body.es" } else { "body.en" };
            let price = (mixed(i) % 1000).to_string();
            let fields = [(name, text.as_bytes()), ("price", price.as_bytes())];
            engine.hash_set(&format!("item:{i}"), &fields).unwrap();
        }
        let first = engine.index_info("idx").unwrap();
        engine
            .alter_index("idx", &[IndexField::numeric("price")])
            .unwrap();
        let real = live_bytes() - before;
        let info = engine.index_info("idx").unwrap();
        assert!(info.index_bytes > first.index_bytes, "{first:?} {info:?}");
        let estimate = info.data_bytes + info.index_bytes;
        println!("really {real}, estimate {estimate}");
        assert!(
            estimate.abs_diff(real) * 100 <= real * 15,
            "really {real}, estimate {estimate}"
        );
    });
}
