//! What a snapshot keeps about expired records while a replica resumes stands in the way of nothing: not
//! of a record that is written anew, nor of a new collection, and it is never seen as a record.

mod expired;

use std::time::Duration;

use expired::{
    at, crash, dir_with, fill, keys, open, origin, records, restart, resume, schema, Origin, NOW,
};
use rations::log::LogOp;

/// Restarts a replica a second time after each of the entries. After every later one it must hold what
/// a replica holds that was opened only once.
fn assert_a_second_restart_changes_nothing(name: &str, origin: &Origin) {
    let lsns = origin.base..=origin.newest;
    let dir = dir_with(name, &origin.snapshot);
    let once = open(&dir, 8, false);
    let expected: Vec<_> = lsns
        .clone()
        .map(|lsn| {
            resume(&once, &origin.log, lsn);
            records(&once)
        })
        .collect();
    crash(once);
    for shards in [8, 3] {
        for cut in origin.base..origin.newest {
            let dir = dir_with(name, &origin.snapshot);
            let once = open(&dir, 8, false);
            resume(&once, &origin.log, cut);
            let twice = restart(once, &dir, shards, false);
            for (lsn, expected) in lsns.clone().zip(&expected).filter(|(lsn, _)| *lsn >= cut) {
                resume(&twice, &origin.log, lsn);
                let what = format!("second snapshot at {cut}, applied {lsn}, {shards} shards");
                assert_eq!(&records(&twice), expected, "{what}");
            }
            crash(twice);
        }
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_record_written_anew_is_there_with_all_its_later_changes() {
    let mut written = Vec::new();
    let origin = origin(|source, aside, items| {
        for (name, key) in [("aside", &aside[0]), ("items", &items[0])] {
            let collection = source.collection(name).unwrap();
            fill(source, 1);
            collection.set_fields(key, &[("t", b"late")]).unwrap();
            let anew: [(&str, &[u8]); 2] = [("n", b"5"), ("t", b"anew")];
            collection.insert(key, &anew).unwrap();
            collection.set_fields(key, &[("n", b"6")]).unwrap();
            assert!(collection.expire_at(key, at(NOW + 1000)));
            assert!(collection.persist(key));
            collection.set_fields(key, &[("extra", b"x")]).unwrap();
            assert!(collection.expire_at(key, at(NOW + 2000)));
            written.push((name.to_owned(), key.clone()));
        }
    });
    let dir = dir_with("anew-once", &origin.snapshot);
    let once = open(&dir, 8, false);
    resume(&once, &origin.log, origin.newest);
    let held = records(&once);
    for record in &written {
        let (fields, left) = &held[record];
        assert_eq!(fields, &["extra=x", "n=6", "t=anew"], "{record:?}");
        assert_eq!(*left, Some(Duration::from_secs(2000)), "{record:?}");
    }
    crash(once);
    std::fs::remove_dir_all(dir).unwrap();
    assert_a_second_restart_changes_nothing("anew", &origin);
}

#[test]
fn a_collection_created_again_takes_over_nothing_about_expired_records() {
    for name in ["aside", "items"] {
        let mut key = String::new();
        let mut created = 0;
        let mut origin = origin(|source, aside, items| {
            key.clone_from(if name == "aside" {
                &aside[0]
            } else {
                &items[0]
            });
            let old = source.collection(name).unwrap();
            old.set_fields(&key, &[("t", b"late")]).unwrap();
            source.drop_collection(name).unwrap();
            let new = source.create_collection(name, schema()).unwrap();
            created = source.latest_lsn();
            new.insert("other", &[("n", b"1")]).unwrap();
            new.insert(&key, &[("n", b"7")]).unwrap();
            assert!(new.expire_at(&key, at(NOW + 1000)));
            assert!(new.persist(&key));
            new.set_fields(&key, &[("t", b"new")]).unwrap();
        });
        // Applied where there is no record, a `SetFields` creates it. Unlike a `Put` it would be
        // ignored if the key still counted as expired.
        for entry in &mut origin.log[created as usize..] {
            if let LogOp::Put {
                collection,
                key: of_entry,
                fields,
                ..
            } = &entry.op
            {
                if *of_entry == key {
                    entry.op = LogOp::SetFields {
                        collection: collection.clone(),
                        key: key.clone(),
                        fields: fields.clone(),
                    };
                }
            }
        }
        let dir = dir_with("again-once", &origin.snapshot);
        let once = open(&dir, 8, false);
        resume(&once, &origin.log, origin.newest);
        let held = records(&once);
        assert_eq!(keys(&once, name), [key.as_str(), "other"], "{name}");
        assert_eq!(held[&(name.to_owned(), key)].0, ["n=7", "t=new"]);
        crash(once);
        std::fs::remove_dir_all(dir).unwrap();
        assert_a_second_restart_changes_nothing("again", &origin);
    }
}

/// The second database also keeps due records, or not. Were the key stored as a record that is due, an
/// entry that takes away its expiry would show it.
#[test]
fn what_is_kept_about_an_expired_record_is_never_seen() {
    let origin = origin(|source, aside, items| {
        fill(source, 3);
        for (name, keys) in [("aside", aside), ("items", items)] {
            let collection = source.collection(name).unwrap();
            assert!(collection.persist(&keys[0]));
            assert!(collection.expire_at(&keys[1], at(NOW + 1000)));
        }
    });
    for keep_due in [false, true] {
        let dir = dir_with("seen", &origin.snapshot);
        let once = open(&dir, 8, false);
        resume(&once, &origin.log, origin.base + 1);
        let twice = restart(once, &dir, 8, keep_due);
        for to in [origin.base + 1, origin.newest] {
            resume(&twice, &origin.log, to);
            for name in ["aside", "items", "rest"] {
                let what = format!("{name} up to {to}, keep_due {keep_due}");
                assert_eq!(keys(&twice, name), ["stays"], "{what}");
            }
        }
        crash(twice);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[test]
fn a_real_record_without_fields_that_is_due_is_kept_across_the_restarts() {
    let origin = origin(|source, _, items| {
        fill(source, 3);
        assert!(source.collection("aside").unwrap().persist("bare"));
        // For the end of what the snapshot reflects.
        assert!(source.collection("items").unwrap().persist(&items[0]));
    });
    let dir = dir_with("bare", &origin.snapshot);
    let mut db = open(&dir, 8, true);
    for lsn in [origin.base + 1, origin.base + 2] {
        resume(&db, &origin.log, lsn);
        db = restart(db, &dir, 5, true);
        assert_eq!(keys(&db, "aside"), ["stays"], "due, so not visible");
    }
    resume(&db, &origin.log, origin.newest);
    let held = records(&db);
    assert_eq!(keys(&db, "aside"), ["bare", "stays"]);
    assert_eq!(held[&("aside".into(), "bare".into())], (vec![], None));
    crash(db);
    std::fs::remove_dir_all(dir).unwrap();
}
