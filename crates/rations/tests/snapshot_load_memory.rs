//! Opening a snapshot with 16 threads needs little memory beside the database it builds. A counting
//! global allocator measures the whole process, so this file holds one test only.

use std::alloc::System;
use std::num::NonZeroUsize;
use std::path::Path;

use rations::db::{Config, Database};
use rations::schema::Schema;
use stats_alloc::{StatsAlloc, INSTRUMENTED_SYSTEM};
use support::{peak_while, Generator};

#[path = "../benches/support/mod.rs"]
mod support;

#[global_allocator]
static ALLOC: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const MIB: isize = 1 << 20;

fn live_bytes() -> isize {
    let s = ALLOC.stats();
    s.bytes_allocated as isize - s.bytes_deallocated as isize
}

fn config(dir: &Path, log: bool) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(16).unwrap(),
        log_enabled: log,
        snapshot_dir: Some(dir.to_owned()),
        snapshot_interval: None,
        ..Config::default()
    }
}

/// Leaves one snapshot of `db` in `dir`, with a write after each shard is read if `under_writes`.
fn snapshot_into(db: &Database, dir: &Path, under_writes: bool) {
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir).unwrap();
    let file = std::fs::File::create(dir.join("snapshot-00000000000000000001.rsnap")).unwrap();
    let items = db.collection("items").unwrap();
    db.snapshot_between_shards(file, |_, _| {
        if under_writes {
            items.insert("written", &[("n", b"1")]).unwrap();
        }
        Ok(())
    })
    .unwrap();
}

/// Opens the snapshot in `dir` and checks the peak against the loaded database.
fn assert_peak(what: &str, dir: &Path, log: bool, under_writes: bool, at_least: usize) {
    let before = live_bytes();
    let (db, peak) = peak_while(live_bytes, || Database::open(config(dir, log)).unwrap());
    let held = live_bytes() - before;
    let peak = peak - before;
    let base = db.recovered().unwrap().base_lsn;
    if log {
        assert_eq!(db.snapshot_reflects_past(base), under_writes, "{what}");
    }
    assert!(db.collection("items").unwrap().len() >= at_least, "{what}");
    assert!(held >= 200 * MIB, "{what}: only {held} bytes loaded");
    let most = held + held / 4 + 64 * MIB;
    println!("{what}: peak {} MiB, loaded {} MiB", peak / MIB, held / MIB);
    assert!(
        peak <= most,
        "{what}: peak {peak} bytes while loading, {held} bytes loaded"
    );
    std::mem::forget(db); // no final snapshot
}

/// `count` records with a value of `size` bytes each, all different.
fn blobs(dir: &Path, count: usize, size: usize) -> Database {
    let db = Database::new(config(dir, true));
    let schema = Schema::new().numeric("n");
    let items = db.create_collection("items", schema).unwrap();
    let mut blob = vec![7u8; size];
    for i in 0..count {
        let n = i.to_string();
        blob[..n.len()].copy_from_slice(n.as_bytes()); // equal values are stored once
        items
            .insert(&format!("k{i}"), &[("n", n.as_bytes()), ("blob", &blob)])
            .unwrap();
    }
    db
}

#[test]
fn opening_with_16_threads_peaks_at_most_a_quarter_and_64_mib_above_the_loaded_database() {
    rayon::ThreadPoolBuilder::new()
        .num_threads(16)
        .build_global()
        .unwrap();
    let dir = std::env::temp_dir().join(format!("rations-load-memory-{}", std::process::id()));
    // The source is gone before the load is measured.
    let check = |what: &str, records: usize, make: &dyn Fn() -> Database| {
        // A pod has the log on, which then starts anew where the snapshot ends.
        for (log, under_writes) in [(false, false), (true, false), (true, true)] {
            snapshot_into(&make(), &dir, under_writes);
            let what = format!("{what}, log: {log}, under writes: {under_writes}");
            assert_peak(&what, &dir, log, under_writes, records);
        }
    };

    // Small records, which take several times their size in the file once they are parsed.
    let gen = Generator::new(600_000);
    check("small records", gen.records, &|| {
        let db = Database::new(config(&dir, true));
        let items = db.create_collection("items", gen.schema()).unwrap();
        for (key, fields) in gen.pairs() {
            let fields: Vec<(&str, &[u8])> = fields
                .iter()
                .map(|(name, value)| (name.as_str(), value.as_bytes()))
                .collect();
            items.insert(&key, &fields).unwrap();
        }
        db
    });
    check("big records", 8_000, &|| blobs(&dir, 8_000, 32 << 10));
    // Each larger than a load batch: one for every thread at once would be too much.
    check("huge records", 16, &|| blobs(&dir, 16, 20 << 20));

    let _ = std::fs::remove_dir_all(&dir);
}
