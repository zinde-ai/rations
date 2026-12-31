//! Opening a directory whose newest snapshot has a damaged length needs little memory. A counting
//! global allocator measures the whole process, so this file holds one test only.

use std::alloc::System;
use std::path::Path;

use rations::db::Database;
use rations::schema::Schema;
use stats_alloc::{StatsAlloc, INSTRUMENTED_SYSTEM};
use support::{in_dir, peak_while, snapshot_into};

#[path = "../benches/support/mod.rs"]
mod support;

#[global_allocator]
static ALLOC: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

fn live_bytes() -> isize {
    let s = ALLOC.stats();
    s.bytes_allocated as isize - s.bytes_deallocated as isize
}

/// The peak of opening `dir`, which gives the `records` of the older snapshot.
fn peak_of_open(dir: &Path, records: usize) -> isize {
    let before = live_bytes();
    let (db, peak) = peak_while(live_bytes, || Database::open(in_dir(dir)).expect("open"));
    assert_eq!(db.collection("items").expect("items").len(), records);
    drop(db);
    // With the snapshot that the drop wrote, which would be the newest.
    std::fs::remove_dir_all(dir).expect("remove");
    peak - before
}

#[test]
fn a_damaged_length_does_not_multiply_the_memory() {
    let root = std::env::temp_dir().join(format!("rations-damaged-length-{}", std::process::id()));
    let snapshot_of = |name: &str, records: usize| {
        let db = Database::new(in_dir(&root));
        let items = db
            .create_collection("items", Schema::new().text("text"))
            .expect("create");
        let filler = "some words ".repeat(1_000);
        for i in 0..records {
            let text = format!("{i} {filler}");
            items
                .insert(&format!("k{i}"), &[("text", text.as_bytes())])
                .expect("insert");
        }
        let dir = root.join(name);
        snapshot_into(&db, &dir);
        std::fs::read(dir.join("snapshot-00000000000000000001.rsnap")).expect("read")
    };
    let (few, many) = (100, 4_000);
    let older = snapshot_of("older", few);
    let mut newest = snapshot_of("newest", many);

    // The value of the first record becomes most of the file. The first "text" is in the schema.
    let name = b"\x04\0\0\0text";
    let field = |from: usize| {
        let found = newest[from..].windows(name.len()).position(|w| w == name);
        from + found.expect("a field") + name.len()
    };
    let length = field(field(0));
    let huge = u32::try_from(newest.len() - length - 100).expect("small");
    newest[length..length + 4].copy_from_slice(&huge.to_le_bytes());

    let dir = root.join("open");
    let write = |number: usize, bytes: &[u8]| {
        std::fs::create_dir_all(&dir).expect("directory");
        std::fs::write(dir.join(format!("snapshot-{number:020}.rsnap")), bytes).expect("write");
    };
    write(1, &older);
    let alone = peak_of_open(&dir, few);
    write(1, &older);
    write(2, &newest);
    let both = peak_of_open(&dir, few);

    let _ = std::fs::remove_dir_all(&root);
    let file = isize::try_from(newest.len()).expect("small");
    assert!(
        both < file + alone,
        "peak {both} bytes with a damaged file of {file} bytes, {alone} bytes without it"
    );
}
