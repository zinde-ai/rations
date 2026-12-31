//! A replica leaves out the records of its snapshot that have expired. A change to one of them brings
//! back no part of it, also after more restarts before the replica has caught up.

mod expired;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::Duration;

use expired::{
    at, crash, dir_with, fill, keys, open, origin, records, restart, resume, Origin, NOW,
};
use rations::db::Database;
use rations::log::LogOp;

/// Five entries about no expired record, then one `SetFields` for each expired one.
fn changes() -> (Origin, Vec<String>, Vec<String>) {
    let (mut of_aside, mut of_items) = (Vec::new(), Vec::new());
    let origin = origin(|source, aside, items| {
        fill(source, 5);
        for (name, keys) in [("aside", aside), ("items", items)] {
            for key in keys {
                let collection = source.collection(name).unwrap();
                collection.set_fields(key, &[("t", b"late")]).unwrap();
            }
        }
        (of_aside, of_items) = (aside.to_vec(), items.to_vec());
    });
    let changes = &origin.log[origin.base as usize + 5..origin.newest as usize];
    assert_eq!(changes.len(), of_aside.len() + of_items.len());
    for entry in changes {
        assert!(matches!(entry.op, LogOp::SetFields { .. }), "{entry:?}");
    }
    (origin, of_aside, of_items)
}

fn assert_only_stays(db: &Database, what: &str) {
    for name in ["aside", "items", "rest"] {
        assert_eq!(keys(db, name), ["stays"], "{name}, {what}");
    }
}

fn holds(snapshot: &[u8], key: &str) -> bool {
    snapshot
        .windows(key.len())
        .any(|part| part == key.as_bytes())
}

#[test]
fn an_expired_record_stays_away_after_a_second_restart() {
    let (origin, _, of_items) = changes();
    let dir = dir_with("second", &origin.snapshot);
    let once = open(&dir, 8, false);
    assert_eq!(once.recovered().unwrap().base_lsn, origin.base);
    resume(&once, &origin.log, origin.base + 2);

    let twice = restart(once, &dir, 8, false);
    resume(&twice, &origin.log, origin.newest);
    let items = twice.collection("items").unwrap();
    for key in &of_items {
        assert_eq!(items.get(key).map(|fields| fields.len()), None, "{key}");
    }
    assert_only_stays(&twice, "after all entries");
    crash(twice);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Of `aside` no shard reflects entries past the base LSN; `items` and `rest` do.
#[test]
fn it_also_does_in_a_collection_that_reflects_nothing_past_the_base() {
    let (origin, of_aside, _) = changes();
    let dir = dir_with("aside", &origin.snapshot);
    let once = open(&dir, 8, false);
    resume(&once, &origin.log, origin.base + 2);
    let twice = restart(once, &dir, 8, false);
    resume(&twice, &origin.log, origin.newest);
    let aside = twice.collection("aside").unwrap();
    for key in &of_aside {
        assert!(!aside.exists(key), "{key}");
    }
    crash(twice);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn it_also_does_after_more_restarts_and_with_another_number_of_shards() {
    let (origin, ..) = changes();
    for shards in [[8, 8, 8, 8], [3, 13, 1, 5], [16, 2, 8, 3]] {
        let dir = dir_with("more", &origin.snapshot);
        let mut db = open(&dir, shards[0], false);
        for (restarts, shards) in shards.into_iter().enumerate().skip(1) {
            resume(&db, &origin.log, origin.base + restarts as u64);
            db = restart(db, &dir, shards, false);
            assert_only_stays(&db, "just opened");
        }
        resume(&db, &origin.log, origin.newest);
        assert_only_stays(&db, &format!("shards {shards:?}"));
        crash(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// The restart comes between the changes of one record: a new expiry, or none, is ignored as well.
#[test]
fn a_new_expiry_does_not_bring_it_back_either() {
    let origin = origin(|source, aside, items| {
        fill(source, 1);
        for (name, key) in [("aside", &aside[0]), ("items", &items[0])] {
            let collection = source.collection(name).unwrap();
            assert!(collection.expire_at(key, at(NOW + 1000)));
            collection.set_fields(key, &[("t", b"late")]).unwrap();
            assert!(collection.persist(key));
            collection.set_fields(key, &[("n", b"2")]).unwrap();
        }
    });
    for cut in origin.base..origin.newest {
        let dir = dir_with("expiry", &origin.snapshot);
        let once = open(&dir, 8, false);
        resume(&once, &origin.log, cut);
        let twice = restart(once, &dir, 8, false);
        resume(&twice, &origin.log, origin.newest);
        assert_only_stays(&twice, &format!("second snapshot at {cut}"));
        crash(twice);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn a_filtered_snapshot_keeps_only_the_expired_keys_that_were_asked_for() {
    let (origin, _, of_items) = changes();
    let dir = dir_with("filter", &origin.snapshot);
    let once = open(&dir, 8, false);
    resume(&once, &origin.log, origin.base + 2);
    let (left_out, kept) = (&of_items[0], &of_items[1]);
    let mut bytes = Vec::new();
    once.snapshot_where(&mut bytes, |_, key| key != left_out)
        .unwrap();
    crash(once);
    assert!(holds(&bytes, kept), "{kept} is asked for");
    assert!(!holds(&bytes, left_out), "{left_out} is not");
    std::fs::remove_dir_all(dir).unwrap();
}

/// Otherwise the snapshots would hold the expired keys for good.
#[test]
fn a_snapshot_after_the_resume_holds_no_expired_keys() {
    let (origin, of_aside, of_items) = changes();
    let past_newest = origin.newest + 1;
    for by_itself in [true, false] {
        let dir = dir_with("over", &origin.snapshot);
        let db = open(&dir, 8, false);
        resume(&db, &origin.log, origin.base + 2);
        let mut during = Vec::new();
        db.snapshot_to(&mut during).unwrap();
        if by_itself {
            resume(&db, &origin.log, past_newest);
        } else {
            db.stop_resuming();
        }
        let mut after = Vec::new();
        db.snapshot_to(&mut after).unwrap();
        for key in of_aside.iter().chain(&of_items) {
            assert!(holds(&during, key), "{key} while resuming");
            assert!(!holds(&after, key), "{key}, by itself: {by_itself}");
        }
        crash(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// Snapshots that another thread writes, while expired records are changed and written anew, are right
/// at every moment, and neither side waits for the other for good.
#[test]
fn snapshots_from_another_thread_know_the_expired_records_too() {
    let origin = origin(|source, aside, items| {
        for (name, keys) in [("aside", aside), ("items", items)] {
            let collection = source.collection(name).unwrap();
            for (i, key) in keys.iter().enumerate() {
                fill(source, 20);
                collection.set_fields(key, &[("t", b"late")]).unwrap();
                if i % 2 == 0 {
                    let anew: [(&str, &[u8]); 2] = [("n", b"5"), ("t", b"anew")];
                    collection.insert(key, &anew).unwrap();
                    fill(source, 5);
                    collection.set_fields(key, &[("n", b"6")]).unwrap();
                }
            }
        }
    });
    let dir = dir_with("threads", &origin.snapshot);
    let db = Arc::new(open(&dir, 8, false));
    let done = Arc::new(AtomicBool::new(false));
    let (finished, wait) = mpsc::channel();
    let snapshots = {
        let (db, done, finished) = (Arc::clone(&db), Arc::clone(&done), finished.clone());
        std::thread::spawn(move || {
            let mut snapshots = Vec::new();
            while !done.load(Ordering::Acquire) {
                let mut bytes = Vec::new();
                db.snapshot_to(&mut bytes).unwrap();
                snapshots.push(bytes);
            }
            finished.send(()).unwrap();
            snapshots
        })
    };
    let resuming = {
        let (db, log) = (Arc::clone(&db), origin.log.clone());
        std::thread::spawn(move || {
            resume(&db, &log, log.len() as u64);
            done.store(true, Ordering::Release);
            finished.send(()).unwrap();
        })
    };
    for _ in 0..2 {
        wait.recv_timeout(Duration::from_secs(60))
            .expect("the snapshots and the resume block each other");
    }
    resuming.join().unwrap();
    let expected = records(&db);
    std::mem::forget(db);
    std::fs::remove_dir_all(dir).unwrap();
    for snapshot in snapshots.join().unwrap() {
        let dir = dir_with("thread", &snapshot);
        let twice = open(&dir, 8, false);
        resume(&twice, &origin.log, origin.log.len() as u64);
        assert_eq!(records(&twice), expected);
        crash(twice);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
