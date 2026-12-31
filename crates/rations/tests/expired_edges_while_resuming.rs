//! Expired records across restarts while a replica resumes, in cases that are rare: strange keys, a
//! database that begins or stops to keep due records, and an index that is altered meanwhile.

mod expired;

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use expired::{at, crash, dir_with, fill, keys, open, origin, records, restart, resume, NOW};
use rations::db::{Config, Database};
use rations::engine::{IndexDefinition, IndexField, Rations};
use rations::expiry::ManualClock;

/// An empty key, others that are not ASCII or hold a zero byte, and a very long one.
#[test]
fn any_key_stays_away() {
    let odd = [
        "",
        "ключ-🔑",
        "e\u{301}",
        "é",
        "a\0b",
        &"long".repeat(50_000),
    ];
    let source = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(4).unwrap(),
        log_enabled: true,
        clock: Arc::new(ManualClock::new(at(1000))),
        ..Config::default()
    });
    let items = source
        .create_collection("предметы", expired::schema())
        .unwrap();
    let last = source.create_collection("я", expired::schema()).unwrap();
    for key in odd {
        let ttl = Duration::from_secs(10);
        items.insert_with_ttl(key, &[("n", b"1")], ttl).unwrap();
    }
    last.insert("stays", &[("n", b"1")]).unwrap();
    let mut snapshot = Vec::new();
    let mut read = 0;
    source
        .snapshot_between_shards(&mut snapshot, |_, _| {
            read += 1;
            // `items` has been read, `last` has not.
            if read == 5 {
                last.set_fields("stays", &[("n", b"2")]).unwrap();
                for key in odd {
                    items.set_fields(key, &[("t", b"late")]).unwrap();
                }
            }
            Ok(())
        })
        .unwrap();
    let log = source.log_from(1).unwrap();
    let dir = dir_with("odd", &snapshot);
    let once = open(&dir, 4, false);
    resume(&once, &log, once.latest_lsn() + 1);
    let twice = restart(once, &dir, 3, false);
    resume(&twice, &log, source.latest_lsn());
    assert_eq!(
        records(&twice).len(),
        1,
        "only the record that never expires"
    );
    assert_eq!(twice.collection("предметы").unwrap().len(), 0);
    crash(twice);
    std::fs::remove_dir_all(dir).unwrap();
}

/// The first database keeps the due records, the second one does not.
#[test]
fn records_that_only_the_first_database_kept_stay_away_from_the_second() {
    let origin = origin(|source, aside, items| {
        fill(source, 3);
        for (name, keys) in [("aside", aside), ("items", items)] {
            let collection = source.collection(name).unwrap();
            for key in keys {
                collection.set_fields(key, &[("t", b"late")]).unwrap();
            }
        }
    });
    // Also in the middle of the changes: then some are in the kept records.
    for cut in [origin.base, origin.base + 7, origin.newest - 1] {
        let dir = dir_with("kept", &origin.snapshot);
        let once = open(&dir, 8, true);
        resume(&once, &origin.log, cut);
        let twice = restart(once, &dir, 8, false);
        let thrice = restart(twice, &dir, 5, false);
        resume(&thrice, &origin.log, origin.newest);
        for name in ["aside", "items", "rest"] {
            assert_eq!(keys(&thrice, name), ["stays"], "{name}, cut at {cut}");
        }
        crash(thrice);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// The due records are still in the shards when the snapshot is written, but it does not hold them.
#[test]
fn records_stay_away_when_the_database_has_just_stopped_to_keep_due_ones() {
    let origin = origin(|source, aside, _| {
        fill(source, 3);
        let collection = source.collection("aside").unwrap();
        collection.set_fields(&aside[0], &[("t", b"late")]).unwrap();
        fill(source, 1);
        source.collection("rest").unwrap().delete("bare");
    });
    let dir = dir_with("stopped", &origin.snapshot);
    let once = Database::open(Config {
        log_enabled: true,
        clock: Arc::new(ManualClock::new(at(NOW))),
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        keep_due: true,
        // The thread that removes due records does not come first.
        expiry_tick: Duration::from_secs(3600),
        ..Config::default()
    })
    .unwrap();
    once.keep_due(false);
    let twice = restart(once, &dir, 8, false);
    resume(&twice, &origin.log, origin.newest);
    assert_eq!(keys(&twice, "aside"), ["stays"]);
    crash(twice);
    std::fs::remove_dir_all(dir).unwrap();
}

/// The second snapshot is written at any point of the resume: before, inside and after the alter.
#[test]
fn an_index_that_is_altered_meanwhile_ends_as_after_one_restart() {
    for index in ["Shop", "shop"] {
        for altered in [1, 6, 10] {
            let source = Database::new(Config {
                shards_per_collection: NonZeroUsize::new(4).unwrap(),
                log_enabled: true,
                clock: Arc::new(ManualClock::new(at(1000))),
                ..Config::default()
            });
            let master = Rations::over(source);
            let definition = IndexDefinition::new(index)
                .prefix("i:")
                .field(IndexField::tag("a"));
            master.create_index(&definition).unwrap();
            for i in 0..12 {
                master.hash_set(&format!("i:{i}"), &[("a", b"1")]).unwrap();
            }
            // Every second record expires.
            for name in master.db().list_collections() {
                let collection = master.db().collection(&name).unwrap();
                for i in (0..12).step_by(2) {
                    collection.expire_at(&format!("i:{i}"), at(1010));
                }
            }
            let mut shard = 0;
            let mut snapshot = Vec::new();
            master
                .db()
                .snapshot_between_shards(&mut snapshot, |_, _| {
                    shard += 1;
                    if shard == altered {
                        master.alter_index(index, &[IndexField::tag("b")]).unwrap();
                    }
                    let key = format!("i:{}", shard % 12);
                    master.hash_set(&key, &[("b", b"late")]).unwrap();
                    Ok(())
                })
                .unwrap();
            let log = master.db().log_from(1).unwrap();

            let dir = dir_with("alter", &snapshot);
            let once = open(&dir, 4, false);
            let (base, mut newest) = (once.latest_lsn(), once.latest_lsn());
            while once.snapshot_reflects_past(newest) {
                newest += 1;
            }
            resume(&once, &log, newest);
            let expected = records(&once);
            crash(once);
            for cut in base..newest {
                let dir = dir_with("alter", &snapshot);
                let once = open(&dir, 4, false);
                resume(&once, &log, cut);
                once.snapshot().unwrap();
                crash(once);
                let twice = open(&dir, 4, false);
                resume(&twice, &log, newest);
                let what = format!("{index} altered at {altered}, cut {cut} of {base} to {newest}");
                assert_eq!(records(&twice), expected, "{what}");
                crash(twice);
            }
            std::fs::remove_dir_all(dir).unwrap();
        }
    }
}
