//! The estimated size of an index against the memory it really takes.
#![cfg(not(target_env = "msvc"))]

use std::time::{Duration, Instant};

use rations::collection::RecordInput;
use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, IndexInfo, Rations};

#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const RECORDS: u64 = 100_000;

/// Set in the process that measures.
const MEASURING: &str = "RATIONS_INDEX_SIZE";

/// Bytes this process has allocated and not freed.
fn live_bytes() -> u64 {
    tikv_jemalloc_ctl::epoch::advance().unwrap();
    tikv_jemalloc_ctl::stats::allocated::read().unwrap() as u64
}

/// The next number of a fixed, evenly spread sequence (SplitMix64).
fn next(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// A text of `words` words out of 50,000, some of them far more frequent than others.
fn text(random: &mut u64, words: usize) -> String {
    let word = |random: &mut u64| {
        let share = (next(random) >> 11) as f64 / (1u64 << 53) as f64;
        format!("w{:x}", (50_000.0 * share * share) as u64 * 7919)
    };
    let words: Vec<String> = (0..words).map(|_| word(random)).collect();
    words.join(" ")
}

type Row = Vec<(&'static str, String)>;

/// What an index with 100,000 rows of `row`, then changed by `change`, says of itself, and the
/// bytes it really takes.
fn measure(
    name: &str,
    fields: Vec<IndexField>,
    row: impl Fn(u64, &mut u64) -> Row,
    change: impl Fn(&Rations, u64),
) -> (IndexInfo, u64) {
    let engine = Rations::new(Config {
        shards_per_collection: std::num::NonZeroUsize::new(8).unwrap(),
        ..Config::default()
    });
    let empty = live_bytes();
    let index = IndexDefinition::new("idx").prefix("item:");
    let index = fields.into_iter().fold(index, IndexDefinition::field);
    engine.create_index(&index).unwrap();
    let mut random = 7;
    for from in (0..RECORDS).step_by(1000) {
        let rows: Vec<(String, Row)> = (from..from + 1000)
            .map(|i| (format!("item:{i}"), row(i, &mut random)))
            .collect();
        let fields: Vec<Vec<(&str, &[u8])>> = rows
            .iter()
            .map(|(_, row)| row.iter().map(|(n, v)| (*n, v.as_bytes())).collect())
            .collect();
        let entries: Vec<RecordInput> = rows
            .iter()
            .zip(&fields)
            .map(|((key, _), fields)| (key.as_str(), fields.as_slice()))
            .collect();
        let written = engine.hash_set_many(&entries).unwrap().written;
        assert_eq!(written, 1000);
    }
    for i in 0..RECORDS {
        change(&engine, i);
    }
    let real = live_bytes() - empty;
    let started = Instant::now();
    let info = engine.index_info("idx").unwrap();
    let took = started.elapsed();
    let estimate = info.data_bytes + info.index_bytes;
    println!(
        "{name}: {:.1} MiB really, estimate {:+.1}% (data {:.1} MiB, index {:.1} MiB) in {:.2} ms",
        real as f64 / 1048576.0,
        (estimate as f64 / real as f64 - 1.0) * 100.0,
        info.data_bytes as f64 / 1048576.0,
        info.index_bytes as f64 / 1048576.0,
        took.as_secs_f64() * 1000.0,
    );
    (info, real)
}

fn assert_close(name: &str, estimate: u64, real: u64) {
    let off = estimate.abs_diff(real);
    assert!(
        off * 100 <= real * 15,
        "{name}: estimate {estimate}, really {real}"
    );
}

/// The test starts itself again, so that no other test allocates meanwhile.
#[test]
fn the_estimate_is_close_to_the_real_memory() {
    if std::env::var_os(MEASURING).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "the_estimate_is_close_to_the_real_memory"])
            .arg("--nocapture")
            .env(MEASURING, "1")
            .status();
        assert!(status.unwrap().success());
        return;
    }
    let numbers = || {
        let number = |name| IndexField::numeric(name).sortable();
        vec![IndexField::tag("tag"), number("price"), number("stock")]
    };
    let number_row = |_: u64, random: &mut u64| {
        let price = (next(random) % 1_000_000) as f64 / 100.0;
        vec![
            ("tag", format!("tag{}", next(random) % 100)),
            ("price", price.to_string()),
            ("stock", (next(random) % 1000).to_string()),
        ]
    };
    let texts = || vec![IndexField::text("body"), IndexField::tag("tag")];
    let text_row = |i: u64, random: &mut u64, long: usize| {
        let words = if i.is_multiple_of(100) { long } else { 12 };
        let tag = format!("tag{}", next(random) % 100);
        vec![("body", text(random, words)), ("tag", tag)]
    };
    let short = |i: u64, random: &mut u64| text_row(i, random, 12);
    let some_long = |i: u64, random: &mut u64| text_row(i, random, 400);
    let nothing = |_: &Rations, _: u64| {};
    let delete = |engine: &Rations, i: u64| {
        if i % 10 < 7 {
            engine.delete(&format!("item:{i}"));
        }
    };
    let expire = |engine: &Rations, i: u64| {
        let ttl = Duration::from_secs(3600 + i % 5000);
        engine.expire(&format!("item:{i}"), ttl);
    };

    let close = |name: &str, (info, real): (IndexInfo, u64)| {
        assert_close(name, info.data_bytes + info.index_bytes, real);
        (info, real)
    };
    let name = "a tag and two numbers";
    close(name, measure(name, numbers(), number_row, nothing));
    let name = "a text and a tag";
    let (info, real) = close(name, measure(name, texts(), short, nothing));
    let name = "1 text in 100 long";
    close(name, measure(name, texts(), some_long, nothing));
    let name = "70% deleted";
    close(name, measure(name, texts(), short, delete));
    let name = "an expiry time on each";
    close(name, measure(name, numbers(), number_row, expire));

    // The same rows with no field indexed: what indexing them adds.
    let plain = texts().into_iter().map(IndexField::no_index).collect();
    let (_, unindexed) = measure("a text and a tag, no_index", plain, short, nothing);
    let added = real - unindexed;
    let off = (info.index_bytes as f64 / added as f64 - 1.0) * 100.0;
    println!("the index alone: {added} bytes really, estimate {off:+.1}%");
    assert_close("the index alone", info.index_bytes, added);
}
