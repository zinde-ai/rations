//! How long `Database::open` takes for both kinds of snapshot a pod restarts from: a quiet one, and
//! one written while writes came in, whose shards reflect log entries past its base LSN. The records
//! are those of the `queries` bench (3 text and 3 numeric fields, all indexed) in 16 shards, and the
//! write log is on, as in a pod.
//!
//! Prints one line per kind. Run with `cargo bench -p rations --bench open_snapshot`;
//! `RATIONS_BENCH_RECORDS` (default 1 000 000) sets the number of records.

// A plain `main` bench: no criterion group.
#![allow(missing_docs)]

use std::fs::{self, File};
use std::path::Path;
use std::time::Instant;

use rations::collection::Collection;
use rations::db::{Config, Database};
use support::Generator;

mod support;

fn config(dir: &Path) -> Config {
    Config {
        log_enabled: true,
        ..support::in_dir(dir)
    }
}

/// Leaves one snapshot of `db` in `dir`, with a write after each shard is read if `under_writes`.
fn write_snapshot(db: &Database, items: &Collection, dir: &Path, under_writes: bool) {
    let _ = fs::remove_dir_all(dir);
    fs::create_dir_all(dir).expect("directory");
    let file = File::create(dir.join("snapshot-00000000000000000001.rsnap")).expect("file");
    let key = Generator::new(1).key(0);
    db.snapshot_between_shards(file, |_, _| {
        if under_writes {
            // A record that is there: both snapshots hold the same number.
            items.set_fields(&key, &[("n0", b"1")]).expect("write");
        }
        Ok(())
    })
    .expect("snapshot");
}

fn open(kind: &str, dir: &Path, under_writes: bool, records: usize) {
    let start = Instant::now();
    let db = Database::open(config(dir)).expect("open");
    let seconds = start.elapsed().as_secs_f64();
    assert_eq!(db.collection("items").expect("collection").len(), records);
    let base = db.recovered().expect("a snapshot").base_lsn;
    assert_eq!(db.snapshot_reflects_past(base), under_writes);
    println!(
        "{kind}: {seconds:.3} s, {:.0} records/s",
        records as f64 / seconds
    );
    // No final snapshot, and no time to free the memory: the process gets to its end.
    std::mem::forget(db);
}

fn main() {
    // `cargo bench` passes `--bench`; a plain `cargo test --benches` passes nothing.
    let args: Vec<String> = std::env::args().collect();
    if let [_, kind, dir, records] = &args[..] {
        let records = records.parse().expect("a number");
        open(kind, Path::new(dir), kind != "quiet", records);
        return;
    }
    if !args.iter().any(|a| a == "--bench") {
        return;
    }
    let records = std::env::var("RATIONS_BENCH_RECORDS")
        .map_or(1_000_000, |n| n.parse().expect("RATIONS_BENCH_RECORDS"))
        .max(1);
    let gen = Generator::new(records);
    println!("{records} records");
    let dir = std::env::temp_dir().join(format!("rations-open-{}", std::process::id()));
    let kinds = [("quiet", false), ("written under writes", true)];
    {
        let db = Database::new(config(&dir));
        let items = db
            .create_collection("items", gen.schema())
            .expect("collection");
        let report = items.insert_batch(gen.iter(), Default::default());
        assert_eq!(report.loaded, records);
        for (kind, under_writes) in kinds {
            write_snapshot(&db, &items, &dir.join(kind), under_writes);
        }
    }
    // Each in a process of its own: what one leaves in the allocator does not help or slow the next.
    for (kind, _) in kinds {
        let status = std::process::Command::new(&args[0])
            .arg(kind)
            .arg(dir.join(kind))
            .arg(records.to_string())
            .status()
            .expect("start");
        assert!(status.success(), "{kind}");
    }
    let _ = fs::remove_dir_all(&dir);
}
