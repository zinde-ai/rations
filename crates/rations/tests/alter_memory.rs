//! Checking an alter takes little memory beside the index, however many keys it holds. A counting
//! global allocator measures the whole process, so this file holds one test only.

use std::alloc::System;
use std::num::NonZeroUsize;

use rations::db::Config;
use rations::engine::{IndexDefinition, IndexField, Rations};
use rations::registry;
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

#[test]
fn checking_an_alter_does_not_hold_all_keys_at_once() {
    const RECORDS: usize = 100_000;
    let engine = Rations::new(Config {
        shards_per_collection: NonZeroUsize::new(8).unwrap(),
        ..Config::default()
    });
    let index = |name: &str| IndexDefinition::new(name).prefix(&format!("{name}:"));
    let a = || IndexField::tag("a");
    engine.create_index(&index("i").field(a())).unwrap();
    // The definition of an empty index gives the field to add in the form that the registry takes.
    let wide = index("wide").field(a()).field(IndexField::numeric("n"));
    engine.create_index(&wide).unwrap();
    let added = engine.definition("wide").unwrap().attributes.split_off(1);

    let filler = "x".repeat(190);
    let mut key_bytes = 0;
    for n in 0..RECORDS {
        let key = format!("i:{filler}{n:08}");
        key_bytes += key.len();
        engine.hash_set(&key, &[("a", b"1")]).unwrap();
    }
    let collection = engine.db().collection("i").unwrap();
    assert_eq!(collection.shard_count(), 8);
    assert_eq!(collection.len(), RECORDS);

    let check = || registry::check_alter(engine.db(), "i", &added);
    // What the first check allocates once is not measured.
    check().unwrap();
    let before = live_bytes();
    let (checked, peak) = peak_while(live_bytes, check);
    checked.unwrap();
    let used = peak - before;
    assert!(
        used < key_bytes as isize / 2,
        "{used} bytes to check an index with {key_bytes} bytes of keys"
    );
}
