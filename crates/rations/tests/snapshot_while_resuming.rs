//! A snapshot that is written before every entry is applied that the loaded snapshot reflects. It
//! holds those changes too, says so, and a database opened from it goes on without applying one twice.

mod resuming;

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use rations::db::{Config, Database};
use rations::expiry::ManualClock;
use resuming::{
    base, crash, give, log, open, records, resume, save, schema, scratch, snapshot_under_writes,
    source, write_round,
};

/// The database opened first has `first` shards and the one opened from its snapshot `second`.
fn a_second_snapshot_says_what_it_holds(name: &str, first: usize, second: usize) {
    // How many entries are applied before the second snapshot: one, about half, all but one.
    for part in 0..3 {
        let what = format!("part {part}");
        let dir = scratch(name);
        let source = source();
        snapshot_under_writes(&source, &dir, 8, |shard| write_round(&source, shard));
        let log = log(&source);

        let once = open(&dir, first);
        let from = base(&once);
        assert!(once.snapshot_reflects_past(from), "{what}");
        let mut end = from;
        while once.snapshot_reflects_past(end) {
            end += 1;
        }
        assert!(end > from + 20, "it reflects many entries");
        let to = [from + 1, (from + end) / 2, end - 1][part];
        resume(&once, &log, from, to);
        assert!(once.snapshot_reflects_past(to), "still resuming, {what}");
        let held = records(&once);
        once.snapshot().unwrap();
        crash(once);

        let twice = open(&dir, second);
        assert!(records(&twice) == held, "the snapshot holds it all, {what}");
        let from = base(&twice);
        assert!(from <= to, "{what}");
        assert!(
            twice.snapshot_reflects_past(from),
            "it does not say that it holds newer changes, {what}"
        );
        resume(&twice, &log, from, source.latest_lsn());
        assert_eq!(records(&twice), records(&source), "{what}");
        crash(twice);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn a_snapshot_written_while_resuming_says_what_it_holds_and_nothing_is_applied_twice() {
    a_second_snapshot_says_what_it_holds("same", 8, 8);
}

/// The default follows the number of CPUs, so a pod may come back with another one.
#[test]
fn it_also_does_when_the_number_of_shards_changes_at_a_restart() {
    a_second_snapshot_says_what_it_holds("fewer", 3, 8);
    a_second_snapshot_says_what_it_holds("more", 13, 5);
}

/// A third restart needs what the first snapshot reflects as much as the second one does.
#[test]
fn it_also_does_after_several_restarts_while_resuming() {
    let dir = scratch("several");
    let source = source();
    snapshot_under_writes(&source, &dir, 8, |shard| write_round(&source, shard));
    let log = log(&source);
    for _ in 0..4 {
        let db = open(&dir, 8);
        let from = base(&db);
        assert!(db.snapshot_reflects_past(from), "from {from}");
        resume(&db, &log, from, from + 3);
        db.snapshot().unwrap();
        crash(db);
    }
    let db = open(&dir, 8);
    assert!(db.snapshot_reflects_past(base(&db)));
    resume(&db, &log, base(&db), source.latest_lsn());
    assert_eq!(records(&db), records(&source));
    crash(db);
    std::fs::remove_dir_all(dir).unwrap();
}

/// What the loaded snapshot reflects is about the collection that was dropped, not about the new one.
#[test]
fn a_collection_created_again_under_the_same_name_gets_all_its_entries() {
    let dir = scratch("again");
    let source = source();
    let swap = source.create_collection("swap", schema()).unwrap();
    swap.insert("old", &[("n", b"1")]).unwrap();
    let mut created = 0;
    snapshot_under_writes(&source, &dir, 8, |shard| {
        if shard == 0 {
            write_round(&source, 0);
            source.drop_collection("swap").unwrap();
            let swap = source.create_collection("swap", schema()).unwrap();
            created = source.latest_lsn();
            for i in 0..50 {
                swap.insert(&format!("k{i}"), &[("n", b"2")]).unwrap();
            }
        }
    });
    let log = log(&source);

    let once = open(&dir, 8);
    resume(&once, &log, base(&once), created + 5);
    assert!(once.snapshot_reflects_past(created + 5), "still resuming");
    once.snapshot().unwrap();
    crash(once);

    let twice = open(&dir, 8);
    resume(&twice, &log, base(&twice), source.latest_lsn());
    assert_eq!(records(&twice), records(&source));
    crash(twice);
    std::fs::remove_dir_all(dir).unwrap();
}

/// The resume goes on, and in the end is over, between the shards of the second snapshot.
#[test]
fn a_snapshot_during_which_the_resume_goes_on_or_ends_is_right_too() {
    for step in [2, 1000] {
        let dir = scratch("goes-on");
        let source = source();
        snapshot_under_writes(&source, &dir, 8, |shard| write_round(&source, shard));
        write_round(&source, 1);
        let log = log(&source);

        let once = open(&dir, 8);
        let mut applied = base(&once) + 1;
        resume(&once, &log, applied - 1, applied);
        let mut bytes = Vec::new();
        once.snapshot_between_shards(&mut bytes, |_, _| {
            let to = (applied + step).min(source.latest_lsn());
            resume(&once, &log, applied, to);
            applied = to;
            Ok(())
        })
        .unwrap();
        crash(once);
        save(&dir, &bytes);

        let twice = open(&dir, 8);
        let from = base(&twice);
        assert!(twice.snapshot_reflects_past(from), "step {step}");
        resume(&twice, &log, from, source.latest_lsn());
        assert_eq!(records(&twice), records(&source), "step {step}");
        crash(twice);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// Snapshots from another thread neither block the resume nor say something wrong at any moment of it.
#[test]
fn snapshots_from_another_thread_do_not_block_the_resume() {
    let dir = scratch("threads");
    let source = source();
    snapshot_under_writes(&source, &dir, 8, |shard| {
        for round in 0..20 {
            write_round(&source, 8 * round + shard);
        }
    });
    let log = Arc::new(log(&source));
    let once = Arc::new(open(&dir, 8));
    let from = base(&once);

    let (finished, wait) = mpsc::channel();
    let done = Arc::new(AtomicBool::new(false));
    let resuming = {
        let (once, log, done) = (Arc::clone(&once), Arc::clone(&log), Arc::clone(&done));
        let finished = finished.clone();
        std::thread::spawn(move || {
            for entry in &log[from as usize..] {
                give(&once, entry);
            }
            done.store(true, Ordering::Release);
            finished.send(()).unwrap();
        })
    };
    let snapshots = {
        let once = Arc::clone(&once);
        std::thread::spawn(move || {
            let mut snapshots = Vec::new();
            loop {
                let last = done.load(Ordering::Acquire);
                let mut bytes = Vec::new();
                once.snapshot_to(&mut bytes).unwrap();
                snapshots.push(bytes);
                if last {
                    break;
                }
            }
            finished.send(()).unwrap();
            snapshots
        })
    };
    for _ in 0..2 {
        wait.recv_timeout(Duration::from_secs(60))
            .expect("the snapshots and the resume block each other");
    }
    resuming.join().unwrap();
    assert_eq!(records(&once), records(&source));
    for bytes in snapshots.join().unwrap() {
        save(&dir, &bytes);
        let twice = open(&dir, 8);
        resume(&twice, &log, base(&twice), source.latest_lsn());
        assert_eq!(records(&twice), records(&source));
        crash(twice);
    }
    std::mem::forget(once);
    std::fs::remove_dir_all(dir).unwrap();
}

/// The second snapshot names the records that were left out of the first one because they had expired.
#[test]
fn an_expired_record_stays_away_after_a_second_restart() {
    let at = |seconds| Arc::new(ManualClock::new(UNIX_EPOCH + Duration::from_secs(seconds)));
    let config = |clock| Config {
        shards_per_collection: NonZeroUsize::MIN,
        log_enabled: true,
        snapshot_interval: None,
        clock,
        ..Config::default()
    };
    let source = Database::new(config(at(1_000)));
    let a = source.create_collection("a", schema()).unwrap();
    let b = source.create_collection("b", schema()).unwrap();
    a.insert_with_ttl("lamp", &[("n", b"1")], Duration::from_secs(10))
        .unwrap();
    b.insert("desk", &[("n", b"1")]).unwrap();
    let base = source.latest_lsn();
    let mut snapshot = Vec::new();
    let mut read = 0;
    // Written after `a` is read and before `b` is, so the snapshot reflects up to the last of these.
    source
        .snapshot_between_shards(&mut snapshot, |_, _| {
            read += 1;
            if read == 1 {
                b.set_fields("desk", &[("n", b"2")]).unwrap();
                a.set_fields("lamp", &[("n", b"2")]).unwrap();
                b.set_fields("desk", &[("n", b"3")]).unwrap();
            }
            Ok(())
        })
        .unwrap();
    let dir = scratch("expired");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("snapshot-00000000000000000001.rsnap"), snapshot).unwrap();
    let open = || {
        Database::open(Config {
            snapshot_dir: Some(dir.clone()),
            ..config(at(2_000))
        })
        .unwrap()
    };
    let log = source.log_from(base + 1).expect("buffered");

    let once = open();
    once.apply_resuming(&log[0]).unwrap();
    assert!(once.snapshot_reflects_past(base + 1), "still resuming");
    once.snapshot().unwrap();
    crash(once);

    let twice = open();
    assert_eq!(twice.recovered().unwrap().base_lsn, base + 1);
    for entry in &log[1..] {
        twice.apply_resuming(entry).unwrap();
    }
    assert!(!twice.collection("a").unwrap().exists("lamp"));
    crash(twice);
    std::fs::remove_dir_all(dir).unwrap();
}
