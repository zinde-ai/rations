//! A database that logs entries, and a replica of it whose snapshot was written while those entries
//! arrived: it reflects some of them past its base LSN, each shard up to another one.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

use rations::db::{Config, Database};
use rations::log::LogEntry;
use rations::schema::Schema;

/// How many counters there are, and how many records that are deleted in the end.
const COUNTERS: usize = 60;
const GOING: usize = 40;

/// Every record with its fields, by collection and key.
pub type Records = BTreeMap<String, BTreeMap<String, String>>;

pub fn schema() -> Schema {
    Schema::new().text("t").numeric("n")
}

/// A directory of its own for the snapshots of the test `name`. It does not exist yet.
pub fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rations-resuming-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

pub fn open(dir: &Path, shards: usize) -> Database {
    Database::open(Config {
        shards_per_collection: NonZeroUsize::new(shards).unwrap(),
        log_enabled: true,
        snapshot_dir: Some(dir.to_path_buf()),
        snapshot_interval: None,
        ..Config::default()
    })
    .unwrap()
}

/// A crash: no final snapshot is written.
pub fn crash(db: Database) {
    std::mem::forget(db);
}

/// The LSN that the snapshot reaches from which `db` was opened.
pub fn base(db: &Database) -> u64 {
    db.recovered().expect("opened from a snapshot").base_lsn
}

/// Gives `db` the entries after `from` up to `to`, numbered as a replica does it. A counter must not
/// go back and a record that is gone must not come back: then a change was applied twice.
pub fn resume(db: &Database, log: &[LogEntry], from: u64, to: u64) {
    for entry in &log[from as usize..to as usize] {
        let before = entry
            .op
            .target()
            .map(|(c, key)| (c, key, value(db, c, key)));
        give(db, entry);
        let Some((collection, key, before)) = before else {
            continue;
        };
        let after = value(db, collection, key);
        if key.starts_with("counter") {
            assert!(after >= before, "{key} went back at {}", entry.lsn);
        }
        if key.starts_with("going") && before.is_none() {
            assert_eq!(after, None, "{key} came back at {}", entry.lsn);
        }
    }
}

/// Gives `db` one entry, numbered as a replica does it.
pub fn give(db: &Database, entry: &LogEntry) {
    db.align_log(entry.lsn - 1);
    db.apply_resuming(entry).unwrap();
}

fn value(db: &Database, collection: &str, key: &str) -> Option<u64> {
    let fields = db.collection(collection).ok()?.get(key)?;
    let (_, n) = fields.into_iter().find(|(name, _)| &**name == "n")?;
    Some(String::from_utf8(n).unwrap().parse().unwrap())
}

pub fn records(db: &Database) -> Records {
    let mut records = Records::new();
    for name in db.list_collections() {
        let collection = db.collection(&name).unwrap();
        let of_collection = records.entry(name).or_default();
        for shard in 0..collection.shard_count() {
            let (keys, _) = collection
                .scan_keys(shard, Default::default(), usize::MAX)
                .unwrap();
            for key in keys {
                let mut fields: Vec<_> = collection
                    .get(&key)
                    .unwrap()
                    .into_iter()
                    .map(|(field, value)| format!("{field}={}", String::from_utf8_lossy(&value)))
                    .collect();
                fields.sort();
                of_collection.insert(key.to_string(), fields.join(" "));
            }
        }
    }
    records
}

/// Writes of `source`: it counts up, changes records that it deletes later, and adds new ones.
pub fn write_round(source: &Database, round: usize) {
    let items = source.collection("items").unwrap();
    for i in (round % 3..COUNTERS).step_by(3) {
        let key = format!("counter{i}");
        let next = value(source, "items", &key).unwrap() + 1;
        items
            .set_fields(&key, &[("n", next.to_string().as_bytes())])
            .unwrap();
    }
    for i in (round..GOING).step_by(8) {
        let key = format!("going{i}");
        items.set_fields(&key, &[("t", b"last")]).unwrap();
        assert!(items.delete(&key));
    }
    items
        .insert(&format!("new{round}"), &[("n", b"1")])
        .unwrap();
}

/// The database that logs the entries, with the records from before the snapshot.
pub fn source() -> Database {
    let source = Database::new(Config {
        log_enabled: true,
        ..Config::default()
    });
    let items = source.create_collection("items", schema()).unwrap();
    for i in 0..COUNTERS {
        items
            .insert(&format!("counter{i}"), &[("n", b"1"), ("t", b"early")])
            .unwrap();
    }
    for i in 0..GOING {
        items
            .insert(&format!("going{i}"), &[("n", b"1"), ("t", b"early")])
            .unwrap();
    }
    source
}

/// All entries of `source`: the one with LSN `n` is at `n - 1`.
pub fn log(source: &Database) -> Vec<LogEntry> {
    source.log_from(1).expect("buffered")
}

/// Leaves a snapshot in `dir` that a replica of `source` with `shards` shards wrote while it applied
/// what `write` does. `write` gets the number of the shard that is written next, from 0. Returns the
/// newest LSN that the replica had applied.
pub fn snapshot_under_writes(
    source: &Database,
    dir: &Path,
    shards: usize,
    mut write: impl FnMut(usize),
) -> u64 {
    let replica = open(dir, shards);
    let mut applied = 0;
    let mut catch_up = || {
        for entry in source.log_from(applied + 1).expect("buffered") {
            replica.align_log(applied);
            replica.apply(&entry).unwrap();
            applied = entry.lsn;
        }
        applied
    };
    catch_up();
    let mut shard = 0;
    let mut bytes = Vec::new();
    replica
        .snapshot_between_shards(&mut bytes, |_, _| {
            write(shard);
            shard += 1;
            catch_up();
            Ok(())
        })
        .unwrap();
    let applied = catch_up();
    save(dir, &bytes);
    crash(replica);
    applied
}

/// Makes `bytes` the only snapshot in `dir`.
pub fn save(dir: &Path, bytes: &[u8]) {
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join("snapshot-00000000000000000001.rsnap"), bytes).unwrap();
}
