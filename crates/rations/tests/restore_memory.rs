//! Loading a snapshot file needs little memory beside the database it builds. A counting
//! global allocator measures the whole process, so this file holds one test only.

use std::alloc::System;
use std::path::Path;

use rations::db::Database;
use rations::schema::Schema;
use stats_alloc::{StatsAlloc, INSTRUMENTED_SYSTEM};
use support::{in_dir, loaded, peak_while, snapshot_into, Generator};

#[path = "../benches/support/mod.rs"]
mod support;

#[global_allocator]
static ALLOC: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

fn live_bytes() -> isize {
    let s = ALLOC.stats();
    s.bytes_allocated as isize - s.bytes_deallocated as isize
}

/// Checks the peak of `load`, which builds a database of `records`, against that database plus 25%.
fn assert_within_a_quarter(what: &str, records: usize, load: impl FnOnce() -> Database) {
    let before = live_bytes();
    let (db, peak) = peak_while(live_bytes, load);
    let held = live_bytes() - before;
    let peak = peak - before;
    assert_eq!(db.collection("items").expect("items").len(), records);
    assert!(
        peak < held + held / 4,
        "{what}: peak {peak} bytes while loading, {held} bytes loaded"
    );
}

/// Opens the snapshot in `dir`, and restores it from its bytes in memory, which do not count.
fn assert_loads_within_a_quarter(what: &str, dir: &Path, records: usize) {
    assert_within_a_quarter(&format!("{what}, open"), records, || {
        Database::open(in_dir(dir)).expect("open")
    });
    // The database above wrote a final snapshot when it was dropped: any file will do.
    let file = std::fs::read_dir(dir).expect("directory").next();
    let bytes = std::fs::read(file.expect("a snapshot").expect("entry").path()).expect("read");
    assert_within_a_quarter(&format!("{what}, restore from bytes"), records, || {
        let db = Database::new(in_dir(dir));
        db.restore_bytes(&bytes, &[]).expect("restore");
        db
    });
}

#[test]
fn opening_a_snapshot_file_peaks_below_the_loaded_database_plus_a_quarter() {
    let dir = std::env::temp_dir().join(format!("rations-restore-memory-{}", std::process::id()));

    // Many small records, where parsed records take several times their size in the file.
    let gen = Generator::new(200_000);
    snapshot_into(&loaded(&gen).0, &dir);
    assert_loads_within_a_quarter("small records", &dir, gen.records);

    // Few big records, where the file is as large as the database.
    {
        let db = Database::new(in_dir(&dir));
        let schema = Schema::new().numeric("n");
        let items = db.create_collection("items", schema).expect("create");
        let mut blob = vec![7u8; 32 << 10];
        for i in 0..3_000 {
            let n = i.to_string();
            blob[..n.len()].copy_from_slice(n.as_bytes()); // equal values are stored once
            items
                .insert(&format!("k{i}"), &[("n", n.as_bytes()), ("blob", &blob)])
                .expect("insert");
        }
        snapshot_into(&db, &dir);
    }
    assert_loads_within_a_quarter("big records", &dir, 3_000);

    let _ = std::fs::remove_dir_all(&dir);
}
