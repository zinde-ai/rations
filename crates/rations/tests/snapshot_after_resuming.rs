//! A snapshot that is written once the resume is over says nothing any more about what the loaded
//! snapshot reflected past its base LSN.

mod resuming;

use std::path::Path;

use rations::db::Database;
use rations::log::LogEntry;
use resuming::{
    base, crash, log, open, records, resume, scratch, snapshot_under_writes, source, write_round,
};

/// A database that logged the entries, its log, and one opened from a snapshot written meanwhile,
/// with the newest LSN that this snapshot reflects.
fn opened(dir: &Path) -> (Database, Vec<LogEntry>, Database, u64) {
    let source = source();
    snapshot_under_writes(&source, dir, 8, |shard| write_round(&source, shard));
    write_round(&source, 1);
    let db = open(dir, 8);
    let mut newest = base(&db);
    assert!(db.snapshot_reflects_past(newest), "written under writes");
    while db.snapshot_reflects_past(newest) {
        newest += 1;
    }
    assert!(newest < source.latest_lsn(), "there are later entries");
    let log = log(&source);
    (source, log, db, newest)
}

/// Writes a snapshot of `db` and opens it. It carries no mark.
fn reopened(db: Database, dir: &Path) -> Database {
    db.snapshot().unwrap();
    let held = records(&db);
    crash(db);
    let again = open(dir, 8);
    assert!(!again.snapshot_reflects_past(base(&again)), "the old mark");
    assert_eq!(records(&again), held);
    again
}

#[test]
fn a_snapshot_after_the_last_reflected_entry_carries_no_mark() {
    // Exactly the last one, and one more.
    for more in 0..2 {
        let dir = scratch(&format!("last{more}"));
        let (source, log, db, newest) = opened(&dir);
        resume(&db, &log, base(&db), newest + more);
        let again = reopened(db, &dir);
        resume(&again, &log, base(&again), source.latest_lsn());
        assert_eq!(records(&again), records(&source), "{more} more");
        crash(again);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn a_snapshot_after_stop_resuming_carries_no_mark() {
    let dir = scratch("stopped");
    let (_source, log, db, _) = opened(&dir);
    let from = base(&db);
    resume(&db, &log, from, from + 2);
    db.stop_resuming();
    assert!(!db.snapshot_reflects_past(from));
    // It writes itself now, as a new master does.
    let items = db.collection("items").unwrap();
    items.insert("own", &[("n", b"1")]).unwrap();
    let again = reopened(db, &dir);
    assert!(again.collection("items").unwrap().exists("own"));
    crash(again);
    std::fs::remove_dir_all(dir).unwrap();
}
