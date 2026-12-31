//! Edges of loading a snapshot with a record above the size from which the whole file is checked
//! first: every length and count damaged, old format versions, the exact limit, a huge tag, and log
//! entries between the shards that are legal but odd.

use std::fs;
use std::io;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc;

use rations::db::{Config, Database, SnapshotPart, SnapshotTag};
use rations::log::LogEntry;
use rations::schema::Schema;
use rations::{Error, Result};

/// What a load holds of parsed records before the whole file is checked.
const LIMIT: usize = 8 << 20;

/// A scratch directory that is removed when dropped.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let name = format!("rations-length-edges-{}-{name}", std::process::id());
        let path = std::env::temp_dir().join(name);
        let _ = fs::remove_dir_all(&path);
        Self(path)
    }

    /// Makes `files` the only snapshots, the newest last.
    fn hold(&self, files: &[&[u8]]) {
        let _ = fs::remove_dir_all(&self.0);
        fs::create_dir_all(&self.0).expect("directory");
        for (i, bytes) in files.iter().enumerate() {
            let name = format!("snapshot-{:020}.rsnap", i + 1);
            fs::write(self.0.join(name), bytes).expect("write");
        }
    }

    fn open(&self) -> Result<Database> {
        Database::open(Config {
            snapshot_dir: Some(self.0.clone()),
            snapshot_interval: None,
            ..config(2)
        })
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn config(shards: usize) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("nonzero"),
        ..Config::default()
    }
}

/// A key and its fields.
type Record<'a> = (&'a str, &'a [(&'a str, &'a [u8])]);

/// Writes the bytes of a snapshot by hand.
struct File {
    version: u32,
    bytes: Vec<u8>,
    /// Where each length and count is.
    lengths: Vec<usize>,
}

impl File {
    fn length(&mut self, n: usize) {
        self.lengths.push(self.bytes.len());
        let n = u32::try_from(n).expect("small");
        self.bytes.extend_from_slice(&n.to_le_bytes());
    }

    fn value(&mut self, value: &[u8]) {
        self.length(value.len());
        self.bytes.extend_from_slice(value);
    }

    fn lsn(&mut self) {
        if self.version >= 2 {
            self.bytes.extend_from_slice(&0u64.to_le_bytes());
        }
    }

    /// A snapshot of one collection "items" with a text field, and `shards`.
    fn new(version: u32, shards: &[&[Record]]) -> Self {
        let mut file = Self {
            version,
            bytes: b"RATSNAP\0".to_vec(),
            lengths: Vec::new(),
        };
        file.bytes.extend_from_slice(&version.to_le_bytes());
        file.lsn();
        if version >= 3 {
            file.value(b"tag");
        }
        file.length(1);
        file.value(b"items");
        file.lsn(); // the seed
        file.length(1);
        file.value(b"text");
        file.bytes.push(0);
        file.length(shards.len());
        for records in shards {
            let start = file.bytes.len();
            file.lsn();
            file.length(records.len());
            file.bytes.extend_from_slice(&[0; 4]); // this count has 8 bytes
            for (key, fields) in *records {
                file.value(key.as_bytes());
                file.bytes.extend_from_slice(&u64::MAX.to_le_bytes());
                file.length(fields.len());
                for (name, value) in *fields {
                    file.value(name.as_bytes());
                    file.value(value);
                }
            }
            let crc = crc32fast::hash(&file.bytes[start..]);
            file.bytes.extend_from_slice(&crc.to_le_bytes());
        }
        file.seal();
        file
    }

    fn seal(&mut self) {
        let crc = crc32fast::hash(&self.bytes);
        self.bytes.extend_from_slice(&crc.to_le_bytes());
    }
}

fn value_of(db: &Database, key: &str, field: &str) -> Option<Vec<u8>> {
    let fields = db.collection("items").expect("items").get(key)?;
    let found = fields.into_iter().find(|(name, _)| **name == *field);
    found.map(|(_, value)| value)
}

/// Whichever length or count is damaged, and however large it gets, the older file is loaded.
#[test]
fn every_damaged_length_falls_back_to_the_older_snapshot() -> Result<()> {
    let dir = Dir::new("every");
    let older = File::new(3, &[&[("a", &[("text", b"old")])]]);
    // Zeros read as any number of empty names and values.
    let zeros = vec![0; LIMIT + (1 << 20)];
    for version in [1, 3] {
        let newest = File::new(
            version,
            &[
                &[("a", &[("text", b"new")]), ("b", &[("blob", &zeros)])],
                &[("c", &[("text", b"new")])],
            ],
        );
        for &at in &newest.lengths {
            let left = u32::try_from(newest.bytes.len() - 4 - at - 4).expect("small");
            let limit = u32::try_from(LIMIT).expect("small");
            for damaged in [left / 8, limit + 1, left, u32::MAX] {
                let mut bytes = newest.bytes.clone();
                bytes[at..at + 4].copy_from_slice(&damaged.to_le_bytes());
                if bytes == newest.bytes {
                    continue;
                }
                let what = format!("version {version}: {damaged} at {at}");
                dir.hold(&[&older.bytes, &bytes]);
                let db = dir.open().unwrap_or_else(|e| panic!("{what}: {e}"));
                assert_eq!(db.collection("items")?.len(), 1, "{what}");
                assert_eq!(value_of(&db, "a", "text"), Some(b"old".to_vec()), "{what}");
                let empty = Database::new(config(2));
                let restored = empty.restore_bytes(&bytes, &[]);
                assert!(matches!(restored, Err(Error::CorruptSnapshot(_))), "{what}");
                assert!(empty.list_collections().is_empty(), "{what}");
            }
        }
    }
    Ok(())
}

/// Files of every version, with values just below, at and above the limit, on both sides of small
/// records and in several shards.
#[test]
fn intact_records_around_the_limit_load_from_every_version() -> Result<()> {
    let dir = Dir::new("versions");
    let blob: Vec<u8> = (0..LIMIT + 1000).map(|i| (i % 253) as u8).collect();
    for version in 1..=3 {
        // The overhead that is counted for a key and a field is below 200 bytes.
        for len in (LIMIT - 200..=LIMIT + 1).step_by(67).chain([LIMIT + 1000]) {
            let value = &blob[..len];
            let file = File::new(
                version,
                &[
                    &[("a", &[("text", b"x")]), ("b", &[("blob", value)])],
                    &[],
                    &[("c", &[("blob", value), ("text", b"y")]), ("d", &[])],
                ],
            );
            dir.hold(&[&file.bytes]);
            let restored = Database::new(config(3));
            restored.restore_bytes(&file.bytes, &[])?;
            let streamed = Database::new(config(3));
            drop(streamed.restore_by_shard(file.bytes.as_slice())?);
            for db in [dir.open()?, restored, streamed] {
                assert_eq!(db.collection("items")?.len(), 4);
                assert!(value_of(&db, "b", "blob").as_deref() == Some(value));
                assert!(value_of(&db, "c", "blob").as_deref() == Some(value));
                assert_eq!(value_of(&db, "a", "text"), Some(b"x".to_vec()));
                assert_eq!(value_of(&db, "c", "text"), Some(b"y".to_vec()));
            }
        }
    }
    Ok(())
}

/// The check of the whole file does not stand in for the checksum of a shard.
#[test]
fn a_wrong_shard_checksum_after_a_large_record_is_still_found() {
    let dir = Dir::new("shard");
    let blob = vec![1; LIMIT + 1];
    let older = File::new(3, &[&[("a", &[("text", b"old")])]]);
    let mut newest = File::new(3, &[&[("b", &[("blob", &blob)])], &[("c", &[])]]);
    let end = newest.bytes.len() - 4;
    newest.bytes.truncate(end);
    newest.bytes[end - 1] ^= 1; // of the last shard's checksum
    newest.seal();
    dir.hold(&[&older.bytes, &newest.bytes]);
    let db = dir.open().expect("the older one");
    assert_eq!(value_of(&db, "a", "text"), Some(b"old".to_vec()));
    assert!(value_of(&db, "b", "blob").is_none());
}

/// Damage and cuts behind a large record are found, also in the last bytes.
#[test]
fn damage_after_a_large_record_falls_back() {
    let dir = Dir::new("after");
    let blob = vec![1; LIMIT + 1];
    let older = File::new(3, &[&[("a", &[("text", b"old")])]]);
    let newest = File::new(3, &[&[("b", &[("blob", &blob)]), ("c", &[])]]).bytes;
    let len = newest.len();
    let mut damaged: Vec<Vec<u8>> = [1, 3, 5, 100, 1 << 20]
        .iter()
        .map(|cut| newest[..len - cut].to_vec())
        .collect();
    for back in [1, 4, 5, 9, 1 << 20] {
        let mut bytes = newest.clone();
        bytes[len - back] ^= 0x10;
        damaged.push(bytes);
    }
    damaged.push([newest.as_slice(), b"more"].concat());
    for (i, bytes) in damaged.iter().enumerate() {
        dir.hold(&[&older.bytes, bytes]);
        let db = dir.open().unwrap_or_else(|e| panic!("{i}: {e}"));
        assert_eq!(value_of(&db, "a", "text"), Some(b"old".to_vec()), "{i}");
    }
}

/// A tag above the limit is checked for before any collection; the records after it load.
#[test]
fn a_huge_tag_and_huge_keys_load() -> Result<()> {
    let dir = Dir::new("tag");
    let tag: Vec<u8> = (0..LIMIT + 5).map(|i| (i % 249) as u8).collect();
    let key = "\u{1F980}".repeat(LIMIT / 4 + 1);
    let of_tag = tag.clone();
    let source = Database::new(Config {
        snapshot_tag: Some(SnapshotTag::new(move || of_tag.clone())),
        ..config(2)
    });
    let items = source.create_collection("items", Schema::new().text("text"))?;
    items.insert(&key, &[("text", b"of a huge key")])?;
    items.insert("small", &[("text", b"of a small key")])?;
    let mut bytes = Vec::new();
    source.snapshot_to(&mut bytes)?;
    dir.hold(&[&bytes]);
    let db = dir.open()?;
    assert!(db.recovered().is_some_and(|r| r.tag == tag));
    assert_eq!(db.collection("items")?.len(), 2);
    assert_eq!(value_of(&db, &key, "text"), Some(b"of a huge key".to_vec()));
    Ok(())
}

// ---- entries between the shards ----

/// A snapshot of `source` with the entries up to each shard before it, in batches of `size`.
/// `write` runs after each shard was read. Returns the first entry that was not sent.
fn parts_of(
    source: &Database,
    size: usize,
    mut write: impl FnMut() -> Result<()>,
    mut part: impl FnMut(SnapshotPart),
) -> Result<u64> {
    let mut next = source.latest_lsn() + 1;
    let mut bytes = Vec::new();
    source.snapshot_between_shards(&mut bytes, |bytes, lsn| {
        let mut entries = source.log_from(next).expect("buffered");
        entries.retain(|entry| entry.lsn <= lsn);
        next = next.max(lsn + 1);
        part(SnapshotPart::Bytes(std::mem::take(*bytes)));
        for batch in entries.chunks(size) {
            part(SnapshotPart::Entries(batch.to_vec()));
        }
        write().map_err(io::Error::other)
    })?;
    part(SnapshotPart::Bytes(bytes));
    Ok(next)
}

fn logged(shards: usize) -> Database {
    Database::new(Config {
        log_enabled: true,
        ..config(shards)
    })
}

/// Every record of "items".
fn dump(db: &Database, keys: usize) -> Vec<Option<Vec<u8>>> {
    (0..keys)
        .map(|i| value_of(db, &format!("k{i}"), "text"))
        .collect()
}

/// Loads `parts` and the entries from `next` on, and compares with `source`.
fn assert_loads(source: &Database, parts: Vec<SnapshotPart>, next: u64, what: &str) -> Result<()> {
    let target = Database::new(config(3));
    let mut restored = target
        .restore_with_entries(parts.into_iter().map(Ok))
        .unwrap_or_else(|e| panic!("{what}: {e}"));
    for entry in source.log_from(next).expect("buffered") {
        target.apply_restored(&mut restored, &entry)?;
    }
    assert_eq!(dump(&target, 100), dump(source, 100), "{what}");
    Ok(())
}

/// Equal LSNs, whether within a batch or in a batch sent twice, go back nowhere; nor do empty
/// batches, and entries up to the base LSN.
#[test]
fn repeated_and_empty_batches_are_no_damage() -> Result<()> {
    let source = logged(4);
    let items = source.create_collection("items", Schema::new().text("text"))?;
    for i in 0..100 {
        items.insert(&format!("k{i}"), &[("text", b"before")])?;
    }
    let before = source.log_from(1).expect("buffered");
    let mut round = 0;
    let mut parts = Vec::new();
    let write = || {
        round += 1;
        (0..100).step_by(round).try_for_each(|i| {
            let text = format!("round {round}");
            items.insert(&format!("k{i}"), &[("text", text.as_bytes())])
        })
    };
    let next = parts_of(&source, 7, write, |part| parts.push(part))?;

    let empty = || SnapshotPart::Entries(Vec::new());
    let change = |with: &dyn Fn(Vec<LogEntry>) -> Vec<SnapshotPart>| {
        let changed = parts.iter().cloned().flat_map(|part| match part {
            SnapshotPart::Entries(entries) => with(entries),
            bytes => vec![bytes],
        });
        changed.collect::<Vec<_>>()
    };
    assert_loads(&source, parts.clone(), next, "as sent")?;
    let batches_twice = change(&|b| {
        vec![
            SnapshotPart::Entries(vec![b[b.len() - 1].clone()]),
            SnapshotPart::Entries(vec![b[b.len() - 1].clone()]),
        ]
    });
    // Without most entries the data differs: only that the load ends well counts.
    let target = Database::new(config(3));
    drop(target.restore_with_entries(batches_twice.into_iter().map(Ok))?);
    let each_twice = change(&|b| {
        let twice = b.into_iter().flat_map(|e| [e.clone(), e]).collect();
        vec![SnapshotPart::Entries(twice)]
    });
    assert_loads(&source, each_twice, next, "each entry twice")?;
    let with_empty = change(&|b| vec![empty(), SnapshotPart::Entries(b), empty(), empty()]);
    assert_loads(&source, with_empty, next, "empty batches")?;

    // Before the first shard: what the snapshot holds anyway, and then nothing.
    let mut old_first = parts.clone();
    assert!(matches!(old_first[0], SnapshotPart::Bytes(_)));
    old_first.splice(1..1, [SnapshotPart::Entries(before), empty()]);
    assert_loads(&source, old_first, next, "entries up to the base LSN")
}

/// Nobody writes: every shard has the same LSN, which is 0 for a database that logged nothing.
#[test]
fn a_snapshot_of_an_idle_database_loads_with_empty_batches() -> Result<()> {
    for (what, source) in [("logged", logged(4)), ("no log", Database::new(config(4)))] {
        for collections in 0..3 {
            if collections > 0 {
                let name = ["items", "other"][collections - 1];
                let made = source.create_collection(name, Schema::new().text("text"))?;
                made.insert("k1", &[("text", b"idle")])?;
            }
            let mut bytes = Vec::new();
            let mut parts = Vec::new();
            source.snapshot_between_shards(&mut bytes, |bytes, _| {
                parts.push(SnapshotPart::Bytes(std::mem::take(*bytes)));
                parts.push(SnapshotPart::Entries(Vec::new()));
                Ok(())
            })?;
            parts.push(SnapshotPart::Bytes(bytes));
            let target = Database::new(config(3));
            let restored = target.restore_with_entries(parts.into_iter().map(Ok));
            assert!(restored.is_ok(), "{what}, {collections}: {restored:?}");
            assert_eq!(target.list_collections().len(), collections, "{what}");
        }
    }
    Ok(())
}

/// Writers go on while the stream is sent in batches of any size, and none is refused. They may write
/// so much for each shard: a loader slower than they are would never catch up.
#[test]
fn streams_under_load_are_never_out_of_order() -> Result<()> {
    for size in [1, 2, 64, 4096] {
        for _ in 0..5 {
            let source = logged(16);
            for name in ["items", "other"] {
                source.create_collection(name, Schema::new().text("text"))?;
            }
            let stop = AtomicBool::new(false);
            let may_write = AtomicU64::new(500);
            let target = Database::new(config(3));
            std::thread::scope(|scope| -> Result<()> {
                let writers: Vec<_> = (0..4usize)
                    .map(|thread| {
                        let (source, stop, may_write) = (&source, &stop, &may_write);
                        scope.spawn(move || {
                            let mut n = thread;
                            while !stop.load(Ordering::Acquire) {
                                if source.latest_lsn() > may_write.load(Ordering::Acquire) {
                                    std::thread::yield_now();
                                    continue;
                                }
                                n += 7;
                                let c = source.collection(["other", "items"][n / 100 % 2]);
                                let key = format!("k{}", n % 100);
                                let text = n.to_string();
                                c.expect("there")
                                    .insert(&key, &[("text", text.as_bytes())])
                                    .expect("insert");
                            }
                        })
                    })
                    .collect();
                let (to, parts) = mpsc::sync_channel(1);
                let target = &target;
                let loading =
                    scope.spawn(move || target.restore_with_entries(parts.into_iter().map(Ok)));
                let pause = || {
                    may_write.fetch_add(500, Ordering::AcqRel);
                    std::thread::sleep(std::time::Duration::from_micros(200));
                    Ok(())
                };
                // A load that failed says why below.
                let next = parts_of(&source, size, pause, |part| drop(to.send(part)));
                stop.store(true, Ordering::Release);
                drop(to);
                for writer in writers {
                    writer.join().expect("no panic");
                }
                let mut restored = loading.join().expect("no panic")?;
                for entry in source.log_from(next?).expect("buffered") {
                    target.apply_restored(&mut restored, &entry)?;
                }
                Ok(())
            })?;
            assert_eq!(dump(&target, 100), dump(&source, 100), "batches of {size}");
        }
    }
    Ok(())
}
