//! `Database::free_unused_memory` gives back what deleted records left in the tables. A counting
//! global allocator measures the whole process, so the tests of this file run one at a time.

use std::alloc::System;
use std::num::NonZeroUsize;
use std::sync::{Mutex, PoisonError};

use rations::db::{Config, Database};
use rations::schema::{Schema, TagOptions};
use stats_alloc::{StatsAlloc, INSTRUMENTED_SYSTEM};
use support::{mix, peak_while};

#[path = "../benches/support/mod.rs"]
mod support;

#[global_allocator]
static ALLOC: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const RECORDS: u64 = 60_000;

/// Held by each test while it runs, so that no other allocates meanwhile.
static ALONE: Mutex<()> = Mutex::new(());

fn live_bytes() -> isize {
    let s = ALLOC.stats();
    s.bytes_allocated as isize - s.bytes_deallocated as isize
}

fn key(i: u64) -> String {
    format!("item:{i}")
}

/// The estimated bytes of the data and of what only searches use.
fn estimate(db: &Database) -> (u64, u64) {
    let size = db.collection("items").expect("items").memory_estimate();
    (size.data_bytes, size.index_bytes)
}

/// Whether record `i` stays: half of them, spread over all.
fn stays(i: u64) -> bool {
    mix(i ^ 0x5EED).is_multiple_of(2)
}

/// A database with the records that `wanted` names.
fn filled(shards: usize, wanted: fn(u64) -> bool) -> Database {
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("shards"),
        ..Config::default()
    });
    let words = TagOptions {
        words: true,
        ..TagOptions::default()
    };
    let schema = Schema::new()
        .text("sku")
        .tag("title", words)
        .numeric("price")
        .numeric("created");
    let items = db.create_collection("items", schema).expect("create");
    for i in (0..RECORDS).filter(|&i| wanted(i)) {
        let h = mix(i);
        let fields = [
            ("sku", format!("sku-{i}")),
            ("title", format!("w{} w{}", h % 997, h % 1009)),
            ("price", (h % 5000).to_string()),
            ("created", (1_700_000_000 + i).to_string()),
            ("note", format!("a note on {h}")),
            ("size", (h % 7).to_string()),
        ];
        let fields = fields.each_ref().map(|(name, v)| (*name, v.as_bytes()));
        items.insert(&key(i), &fields).expect("insert");
    }
    db
}

#[test]
fn freeing_leaves_what_a_new_database_takes() {
    let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
    for shards in [2, 8] {
        let empty = live_bytes();
        let new = filled(shards, stays);
        let wanted = live_bytes() - empty;
        let new_size = estimate(&new);
        drop(new);

        let empty = live_bytes();
        let db = filled(shards, |_| true);
        let start = live_bytes() - empty;
        let items = db.collection("items").expect("items");
        assert!(!db.has_unused_memory() && !db.free_unused_memory());
        for i in (0..RECORDS).filter(|&i| !stays(i)) {
            assert!(items.delete(&key(i)));
        }
        let deleted = live_bytes() - empty;
        assert!(db.has_unused_memory());
        let full_size = estimate(&db);
        let free = || (0..).take_while(|_| db.free_unused_memory()).count();
        let (freed, peak) = peak_while(live_bytes, free);
        let (left, peak) = (live_bytes() - empty, peak - empty);
        println!("{shards} shards: {start} bytes, {deleted} after the deletes, {peak} at most, {left} left, {wanted} new");
        assert_eq!(freed, shards, "each shard once");
        assert!(!db.has_unused_memory());
        assert!(deleted > wanted * 12 / 10, "{deleted}, new {wanted}");
        assert!(left < wanted * 11 / 10, "{left}, new {wanted}");
        assert!(left > wanted / 2, "{left}, new {wanted}");
        // The estimate reads the new tables: it falls with them, and tells what they take.
        let size = estimate(&db);
        println!("estimated {full_size:?} after the deletes, {size:?} left, {new_size:?} new");
        for (is, new) in [(size.0, new_size.0), (size.1, new_size.1)] {
            assert!(is.abs_diff(new) < new / 10, "{is}, new {new}");
        }
        assert!(size.0 < full_size.0 && size.1 <= full_size.1);
        let real = left as u64;
        assert!(
            (size.0 + size.1).abs_diff(real) < real / 5,
            "{size:?}, {real}"
        );
        assert!(peak < deleted + start / shards as isize, "{peak}");
        assert_eq!(
            items.len(),
            (0..RECORDS).filter(|&i| stays(i)).count(),
            "no record is lost"
        );
    }
}

/// The room that a table makes when it grows is not unused room: else a server would copy every
/// shard that just grew, again and again while data is loaded.
#[test]
fn a_shard_that_only_grew_is_not_copied() {
    let _alone = ALONE.lock().unwrap_or_else(PoisonError::into_inner);
    let db = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(2).expect("shards"),
        ..Config::default()
    });
    let schema = Schema::new().text("sku").numeric("price");
    let items = db.create_collection("items", schema).expect("create");
    for i in 0..10_000u64 {
        let (sku, price) = (format!("sku-{i}"), i.to_string());
        let fields: [(&str, &[u8]); 2] = [("sku", sku.as_bytes()), ("price", price.as_bytes())];
        items.insert(&key(i), &fields).expect("insert");
        assert!(!db.has_unused_memory(), "after {i}");
    }
    assert!(!db.free_unused_memory());
}
