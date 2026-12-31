//! A snapshot with records that have expired when a replica opens it, and the entries that change them
//! while the replica resumes.

use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rations::db::{Config, Database};
use rations::expiry::ManualClock;
use rations::log::LogEntry;
use rations::schema::Schema;

/// The shards of each collection in the first snapshot.
const SHARDS: usize = 8;
/// When the records are written, in seconds since the Unix epoch. They expire ten seconds later.
const WRITTEN: u64 = 1_000_000;
/// When the replicas run.
pub const NOW: u64 = 2_000_000;

pub fn at(seconds: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(seconds)
}

pub fn schema() -> Schema {
    Schema::new().text("t").numeric("n")
}

/// What a snapshot was written from, and what followed.
pub struct Origin {
    /// All entries: the one with LSN `n` is at `n - 1`. The last one is past what the snapshot
    /// reflects.
    pub log: Vec<LogEntry>,
    pub snapshot: Vec<u8>,
    /// The base LSN of the snapshot, and the newest one it reflects.
    pub base: u64,
    pub newest: u64,
}

/// Writes a snapshot of three collections in which every record but `stays` expires soon, and calls
/// `write` in the middle of it, with keys of records whose shard the snapshot has read before: some of
/// `aside`, of which no shard reflects what `write` does, and some of `items`, of which the other shards
/// do. Those of `rest`, the last one, do too.
pub fn origin(write: impl FnOnce(&Database, &[String], &[String])) -> Origin {
    let source = Database::new(Config {
        shards_per_collection: NonZeroUsize::new(SHARDS).unwrap(),
        log_enabled: true,
        clock: Arc::new(ManualClock::new(at(WRITTEN))),
        ..Config::default()
    });
    for name in ["aside", "items", "rest"] {
        let collection = source.create_collection(name, schema()).unwrap();
        collection.insert("stays", &[("n", b"0")]).unwrap();
        let ttl = Duration::from_secs(10);
        for i in 0..200 {
            let fields: [(&str, &[u8]); 2] = [("n", b"1"), ("t", b"early")];
            let key = format!("mortal{i:03}");
            collection.insert_with_ttl(&key, &fields, ttl).unwrap();
        }
        collection.insert_with_ttl("bare", &[], ttl).unwrap();
    }
    let aside = (0..10).map(|i| format!("mortal{i:03}")).collect::<Vec<_>>();
    let (mut items, _) = source
        .collection("items")
        .unwrap()
        .scan_keys(0, Default::default(), usize::MAX)
        .unwrap();
    items.retain(|key| key.starts_with("mortal"));
    assert!(items.len() >= 2, "the first shard has some of 200 keys");

    let base = source.latest_lsn();
    let mut write = Some(write);
    let mut read = 0;
    let mut snapshot = Vec::new();
    source
        .snapshot_between_shards(&mut snapshot, |_, _| {
            read += 1;
            // All of `aside`, and the first shard of `items`.
            if read == SHARDS + 1 {
                write.take().unwrap()(&source, &aside, &items);
            }
            Ok(())
        })
        .unwrap();
    let newest = source.latest_lsn();
    fill(&source, 1);
    Origin {
        log: source.log_from(1).expect("buffered"),
        snapshot,
        base,
        newest,
    }
}

/// Writes `count` entries that are about no expired record.
pub fn fill(source: &Database, count: usize) {
    let aside = source.collection("aside").unwrap();
    for i in 0..count {
        let n = i.to_string();
        aside.set_fields("stays", &[("n", n.as_bytes())]).unwrap();
    }
}

/// A directory of its own that holds nothing but `snapshot`.
pub fn dir_with(name: &str, snapshot: &[u8]) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("rations-expired-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("snapshot-00000000000000000001.rsnap"), snapshot).unwrap();
    dir
}

pub fn open(dir: &Path, shards: usize, keep_due: bool) -> Database {
    Database::open(Config {
        shards_per_collection: NonZeroUsize::new(shards).unwrap(),
        log_enabled: true,
        clock: Arc::new(ManualClock::new(at(NOW))),
        snapshot_dir: Some(dir.to_path_buf()),
        snapshot_interval: None,
        keep_due,
        ..Config::default()
    })
    .unwrap()
}

/// A crash: no final snapshot is written.
pub fn crash(db: Database) {
    std::mem::forget(db);
}

/// `db` writes a snapshot while it still resumes and crashes; it is opened again.
pub fn restart(db: Database, dir: &Path, shards: usize, keep_due: bool) -> Database {
    let applied = db.latest_lsn();
    assert!(db.snapshot_reflects_past(applied), "still resuming");
    db.snapshot().unwrap();
    crash(db);
    let db = open(dir, shards, keep_due);
    assert_eq!(db.recovered().unwrap().base_lsn, applied);
    assert!(db.snapshot_reflects_past(applied), "resuming again");
    db
}

/// Gives `db` the entries that follow its log, up to the LSN `to`, numbered as a replica does it.
pub fn resume(db: &Database, log: &[LogEntry], to: u64) {
    for entry in &log[db.latest_lsn() as usize..to as usize] {
        db.align_log(entry.lsn - 1);
        db.apply_resuming(entry).unwrap();
    }
}

/// Every visible record, by collection and key, with its fields and the time it has left.
pub type Records = BTreeMap<(String, String), (Vec<String>, Option<Duration>)>;

/// The records of `db`. Every way to look at them has to tell the same.
pub fn records(db: &Database) -> Records {
    let mut records = Records::new();
    for name in db.list_collections() {
        let collection = db.collection(&name).unwrap();
        let mut keys = Vec::new();
        for shard in 0..collection.shard_count() {
            let scanned = collection.scan_keys(shard, Default::default(), usize::MAX);
            keys.extend(scanned.unwrap().0);
        }
        assert_eq!(collection.len(), keys.len(), "len of {name}");
        for i in 0..200 {
            let key = format!("mortal{i:03}");
            let there = keys.contains(&key);
            assert_eq!(collection.exists(&key), there, "exists {name} {key}");
            assert_eq!(collection.get(&key).is_some(), there, "get {name} {key}");
        }
        for key in keys {
            let fields = collection.get(&key).unwrap().into_iter();
            let mut fields: Vec<_> = fields
                .map(|(field, value)| format!("{field}={}", String::from_utf8_lossy(&value)))
                .collect();
            fields.sort();
            let left = collection.ttl(&key).unwrap();
            records.insert((name.clone(), key), (fields, left));
        }
    }
    records
}

/// The keys of the visible records of `db` in the collection `name`.
pub fn keys(db: &Database, name: &str) -> Vec<String> {
    let records = records(db).into_keys();
    records
        .filter_map(|(collection, key)| (collection == name).then_some(key))
        .collect()
}
