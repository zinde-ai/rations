//! A query that is refused for its size takes little memory. A counting global allocator measures
//! the whole process, so this file holds one test only.

use std::alloc::System;

use rations::collection::Collection;
use rations::db::{Config, Database};
use rations::query::{filter::Filter, Order, Query, ScoreSpec};
use rations::schema::{Schema, TagOptions};
use rations::Error;
use stats_alloc::{StatsAlloc, INSTRUMENTED_SYSTEM};
use support::peak_while;

#[path = "../benches/support/mod.rs"]
mod support;

#[global_allocator]
static ALLOC: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

fn live_bytes() -> isize {
    let s = ALLOC.stats();
    s.bytes_allocated as isize - s.bytes_deallocated as isize
}

/// Every query is refused at `limit`, taking less than twice that.
fn refused_within(c: &Collection, limit: usize, queries: Vec<Query>) {
    for query in queries {
        // What the first query of a kind allocates once is not measured.
        assert!(c.query_parts_within(&query, 0).is_err());
        let before = live_bytes();
        let (refused, peak) = peak_while(live_bytes, || c.query_parts_within(&query, limit));
        assert!(matches!(refused, Err(Error::ReplyTooLarge(at)) if at == limit));
        let used = peak - before;
        assert!(used < 2 * limit as isize, "{used} bytes for {query:?}");
    }
}

/// `records` records with a number, one word, and `filler` bytes of data if that is above 0,
/// and the queries over them: unsorted, sorted and scored, with and without a limit of rows.
fn loaded(records: usize, filler: usize) -> (Collection, Vec<Query>) {
    let db = Database::new(Config::default());
    let words = TagOptions {
        words: true,
        ..TagOptions::default()
    };
    let schema = Schema::new().numeric("n").tag("body", words);
    let c = db.create_collection("items", schema).expect("create");
    let data = "x".repeat(filler);
    for i in 0..records {
        let n = (i % 100).to_string();
        let mut fields: Vec<(&str, &[u8])> = vec![("n", n.as_bytes()), ("body", b"fox")];
        let data = format!("{i}{data}");
        if filler > 0 {
            fields.push(("data", data.as_bytes()));
        }
        c.insert(&format!("k{i}"), &fields).expect("insert");
    }
    let scored = Query::new()
        .filter(Filter::eq("body", "fox"))
        .scored(ScoreSpec::new([("body", 1.0)]));
    let sorted = Query::new().sort_by("n", Order::Asc);
    let queries = vec![
        Query::new(),
        Query::new().limit(records / 2),
        sorted.clone(),
        sorted.limit(records / 2),
        scored.clone(),
        scored.limit(records / 2),
    ];
    (c, queries)
}

#[test]
fn a_refused_query_takes_little_memory() {
    // Large values: 20 times the limit.
    let limit = 4 << 20;
    let value = 8 << 10;
    let (c, queries) = loaded(20 * limit / value, value);
    refused_within(&c, limit, queries);
    drop(c);
    // Many tiny records, where what is held per match would show.
    let (c, queries) = loaded(500_000, 0);
    refused_within(&c, 1 << 20, queries);
}
