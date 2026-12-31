//! A damaged count of fields makes one record of many tiny fields, which take several times their
//! bytes in the file. Opening the directory still needs little memory. A counting global allocator
//! measures the whole process, so this file holds one test only.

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

/// The peak of opening `dir`, which gives the one record of the older snapshot.
fn peak_of_open(dir: &Path) -> isize {
    let before = live_bytes();
    let (db, peak) = peak_while(live_bytes, || Database::open(in_dir(dir)).expect("open"));
    assert_eq!(db.collection("items").expect("items").len(), 1);
    drop(db);
    std::fs::remove_dir_all(dir).expect("remove");
    peak - before
}

#[test]
fn a_damaged_count_does_not_multiply_the_memory() {
    let root = std::env::temp_dir().join(format!("rations-damaged-count-{}", std::process::id()));
    let snapshot_of = |name: &str, values: &[&[u8]]| {
        let db = Database::new(in_dir(&root));
        let items = db
            .create_collection("items", Schema::new())
            .expect("create");
        for (i, value) in values.iter().enumerate() {
            items
                .insert(&format!("k{i}"), &[("blob", value)])
                .expect("insert");
        }
        let dir = root.join(name);
        snapshot_into(&db, &dir);
        std::fs::read(dir.join("snapshot-00000000000000000001.rsnap")).expect("read")
    };
    let older = snapshot_of("older", &[b"old"]);
    // Zeros read as empty names and values of 8 bytes each.
    let zeros = vec![0; 24 << 20];
    let mut newest = snapshot_of("newest", &[&zeros, b"another"]);

    // The field count and the length of the value both come from the damaged bytes.
    let start = [&1u32.to_le_bytes()[..], b"\x04\0\0\0blob"].concat();
    let length = u32::try_from(zeros.len()).expect("small").to_le_bytes();
    let field = [start.as_slice(), &length].concat();
    let at = newest.windows(field.len()).position(|w| w == field);
    let at = at.expect("the field");
    let count = u32::try_from(zeros.len() / 8).expect("small");
    newest[at..at + 4].copy_from_slice(&count.to_le_bytes());
    newest[at + start.len()..at + field.len()].fill(0);

    let dir = root.join("open");
    let write = |number: usize, bytes: &[u8]| {
        std::fs::create_dir_all(&dir).expect("directory");
        std::fs::write(dir.join(format!("snapshot-{number:020}.rsnap")), bytes).expect("write");
    };
    write(1, &older);
    let alone = peak_of_open(&dir);
    write(1, &older);
    write(2, &newest);
    let both = peak_of_open(&dir);

    let _ = std::fs::remove_dir_all(&root);
    let file = isize::try_from(newest.len()).expect("small");
    assert!(
        both < file + alone,
        "peak {both} bytes with a damaged file of {file} bytes, {alone} bytes without it"
    );
}
