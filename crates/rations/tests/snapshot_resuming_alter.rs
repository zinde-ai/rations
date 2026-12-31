//! An index is altered while the first snapshot is written, and the second snapshot is written at any
//! point of the resume: before, inside and after the entries of the alter.

mod resuming;

use rations::engine::{IndexDefinition, IndexField, Rations};
use rations::registry::undo_unfinished_alters;
use resuming::{
    base, crash, log, open, records, resume, scratch, snapshot_under_writes, source, write_round,
};

/// `index` sorts before or after the definitions of the indexes, and is altered before the snapshot
/// writes the shard `at`. The databases that are opened have `first` and then `second` shards.
fn altered_while_resuming(index: &str, at: usize, first: usize, second: usize) {
    let dir = scratch(&format!("alter-{index}-{at}-{first}"));
    let master = Rations::over(source());
    let definition = IndexDefinition::new(index)
        .prefix("i:")
        .field(IndexField::tag("a"));
    master.create_index(&definition).unwrap();
    for i in 0..12 {
        master.hash_set(&format!("i:{i}"), &[("a", b"1")]).unwrap();
    }
    snapshot_under_writes(master.db(), &dir, 4, |shard| {
        write_round(master.db(), shard);
        if shard == at {
            master.alter_index(index, &[IndexField::tag("b")]).unwrap();
        }
        let key = format!("i:{}", shard % 12);
        let value = format!("later{shard}");
        master.hash_set(&key, &[("b", value.as_bytes())]).unwrap();
    });
    let first_snapshot = std::fs::read_dir(&dir).unwrap().next().unwrap().unwrap();
    let first_snapshot = std::fs::read(first_snapshot.path()).unwrap();
    let log = log(master.db());
    let last = master.db().latest_lsn();
    let expected = records(master.db());

    let mut cut = 0;
    loop {
        resuming::save(&dir, &first_snapshot);
        let once = open(&dir, first);
        let from = base(&once);
        cut = cut.max(from);
        let what = format!("{index}, altered at shard {at}, applied {cut} of {from} to {last}");
        resume(&once, &log, from, cut);
        once.snapshot().unwrap();
        // The resume without a second restart, to compare with.
        resume(&once, &log, cut, last);
        assert_eq!(records(&once), expected, "without a restart: {what}");
        crash(once);

        let twice = open(&dir, second);
        assert!(base(&twice) <= cut, "{what}");
        resume(&twice, &log, base(&twice), last);
        assert_eq!(records(&twice), expected, "{what}");
        assert!(!undo_unfinished_alters(&twice), "{what}");
        assert_eq!(records(&twice), expected, "after a takeover: {what}");
        crash(twice);
        if cut == last {
            break;
        }
        cut += 1;
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn a_second_restart_at_any_point_of_an_alter_loses_and_repeats_nothing() {
    for index in ["Shop", "shop"] {
        for at in [0, 5, 9] {
            altered_while_resuming(index, at, 4, 4);
        }
    }
}

#[test]
fn it_also_does_when_the_number_of_shards_changes_at_a_restart() {
    for index in ["Shop", "shop"] {
        altered_while_resuming(index, 5, 3, 7);
    }
}
