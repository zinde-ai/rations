//! Snapshots that carry LSNs and stream to any writer.

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Read, Write};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, UNIX_EPOCH};

use rations::db::{Config, Database, SnapshotPart};
use rations::expiry::ManualClock;
use rations::log::LogEntry;
use rations::schema::Schema;
use rations::{Error, Result};

fn config(shards: usize, clock: &Arc<ManualClock>, log: bool) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("nonzero"),
        clock: clock.clone(),
        log_enabled: log,
        ..Config::default()
    }
}

fn clock() -> Arc<ManualClock> {
    Arc::new(ManualClock::new(
        UNIX_EPOCH + Duration::from_secs(1_000_000),
    ))
}

fn schema() -> Schema {
    Schema::new().text("t").numeric("n")
}

type Dump = BTreeMap<String, BTreeMap<String, (Vec<(String, Vec<u8>)>, Option<Option<Duration>>)>>;

/// Every record of every collection, with its expiry, independent of shard layout.
fn dump(db: &Database, keys: &[String]) -> Dump {
    let mut out = Dump::new();
    for name in db.list_collections() {
        let coll = db.collection(&name).expect("listed");
        let mut records = BTreeMap::new();
        for key in keys {
            if let Some(fields) = coll.get(key) {
                let mut fields: Vec<_> = fields
                    .into_iter()
                    .map(|(n, v)| (n.to_string(), v))
                    .collect();
                fields.sort();
                records.insert(key.clone(), (fields, coll.ttl(key)));
            }
        }
        assert_eq!(coll.len(), records.len(), "records outside the key set");
        out.insert(name, records);
    }
    out
}

fn snapshot_bytes(db: &Database) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    db.snapshot_to(&mut bytes)?;
    Ok(bytes)
}

/// A reader that gives a few bytes at a time, as a connection may.
struct Trickle<'a>(&'a [u8]);

impl Read for Trickle<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = buf.len().min(3);
        self.0.read(&mut buf[..n])
    }
}

/// What [`Database::restore`] does, one shard at a time.
fn restore_by_shard(db: &Database, bytes: &[u8], entries: &[LogEntry]) -> Result<()> {
    let mut restored = db.restore_by_shard(Trickle(bytes))?;
    entries
        .iter()
        .try_for_each(|entry| db.apply_restored(&mut restored, entry))
}

// ---- acceptance: writes continue while a snapshot is taken ----

#[test]
fn restoring_a_snapshot_taken_during_writes_plus_all_entries_matches_the_source() -> Result<()> {
    const THREADS: usize = 6;
    const ROUNDS: usize = 600;
    let keys: Vec<String> = (0..40).map(|i| format!("k{i}")).collect();
    for attempt in 0..6 {
        let clock = clock();
        let source = Database::new(config(4, &clock, true));
        let colls = [
            source.create_collection("a", schema())?,
            source.create_collection("b", schema())?,
        ];
        let done = AtomicBool::new(false);
        let mut snapshots = Vec::new();
        std::thread::scope(|scope| {
            let writers: Vec<_> = (0..THREADS)
                .map(|thread| {
                    let colls = colls.clone();
                    scope.spawn(move || {
                        for round in 0..ROUNDS {
                            let coll = &colls[(thread + round) % 2];
                            // Threads share keys, so entries for one key interleave.
                            let key = format!("k{}", (thread * 7 + round) % 40);
                            let n = (thread * ROUNDS + round).to_string();
                            match round % 7 {
                                0 | 1 => drop(coll.insert(&key, &[("n", n.as_bytes())])),
                                2 => drop(coll.set_fields(&key, &[("t", n.as_bytes())])),
                                3 => drop(coll.insert_with_ttl(
                                    &key,
                                    &[("t", b"ttl")],
                                    Duration::from_secs(3600),
                                )),
                                4 => drop(coll.insert_many(&[(&key, &[("n", n.as_bytes())])])),
                                5 => drop(coll.expire(&key, Duration::from_secs(60))),
                                _ => drop(coll.delete(&key)),
                            }
                        }
                    })
                })
                .collect();
            // Snapshots are taken while the writers run; LSN read before each, as the
            // doc of `snapshot_to` asks.
            while !done.load(Ordering::Acquire) && snapshots.len() < 8 {
                let from = source.latest_lsn() + 1;
                let bytes = snapshot_bytes(&source).expect("snapshot");
                snapshots.push((from, bytes));
                std::thread::yield_now();
            }
            for w in writers {
                w.join().expect("writer");
            }
            done.store(true, Ordering::Release);
        });
        let entries = source.log_from(1).expect("buffered");
        assert_eq!(entries.len() as u64, source.latest_lsn());
        let expected = dump(&source, &keys);
        assert!(!snapshots.is_empty());
        for (from, bytes) in &snapshots {
            // A different shard count than the source: the snapshot's own shard layout
            // decides which entries are already in it.
            let target = Database::new(config(3, &clock, false));
            // Both the whole log and only the tail from before the snapshot work.
            let tail = &entries[usize::try_from(from - 1).expect("fits")..];
            target.restore(bytes.as_slice(), tail)?;
            assert_eq!(dump(&target, &keys), expected, "attempt {attempt}, tail");
            let target = Database::new(config(5, &clock, false));
            target.restore(bytes.as_slice(), &entries)?;
            assert_eq!(dump(&target, &keys), expected, "attempt {attempt}, all");
            let target = Database::new(config(5, &clock, false));
            restore_by_shard(&target, bytes, tail)?;
            assert_eq!(dump(&target, &keys), expected, "attempt {attempt}, shards");
        }
    }
    Ok(())
}

#[test]
fn a_collection_dropped_and_recreated_after_the_snapshot_restores_correctly() -> Result<()> {
    let clock = clock();
    let source = Database::new(config(2, &clock, true));
    let keep = source.create_collection("keep", schema())?;
    let swap = source.create_collection("swap", schema())?;
    let gone = source.create_collection("gone", schema())?;
    for i in 0..20 {
        let key = format!("k{i}");
        keep.insert(&key, &[("n", b"1")])?;
        swap.insert(&key, &[("n", b"2")])?;
        gone.insert(&key, &[("n", b"3")])?;
    }
    let bytes = snapshot_bytes(&source)?;
    // After the snapshot: changes, a drop, a re-create under the same name, new writes.
    assert!(keep.delete("k3"));
    keep.insert("k99", &[("t", b"late")])?;
    source.drop_collection("swap")?;
    let swap = source.create_collection("swap", schema())?;
    swap.insert("k1", &[("t", b"new")])?;
    source.drop_collection("gone")?;
    let late = source.create_collection("late", schema())?;
    late.insert("k5", &[("n", b"5")])?;

    let keys: Vec<String> = (0..100).map(|i| format!("k{i}")).collect();
    let target = Database::new(config(7, &clock, false));
    target.restore(bytes.as_slice(), &source.log_from(1).expect("buffered"))?;
    assert_eq!(dump(&target, &keys), dump(&source, &keys));
    assert_eq!(target.list_collections(), vec!["keep", "late", "swap"]);
    Ok(())
}

#[test]
fn a_snapshot_without_a_log_round_trips_through_a_stream() -> Result<()> {
    let clock = clock();
    let source = Database::new(config(4, &clock, false));
    let c = source.create_collection("c", schema())?;
    c.insert("a", &[("t", b"x"), ("n", b"1.50")])?;
    c.insert_with_ttl("b", &[("t", b"y")], Duration::from_secs(90))?;
    let bytes = snapshot_bytes(&source)?;
    let target = Database::new(config(2, &clock, false));
    target.restore(bytes.as_slice(), &[])?;
    let keys = vec!["a".to_owned(), "b".to_owned(), "c".to_owned()];
    assert_eq!(dump(&target, &keys), dump(&source, &keys));
    // Restoring into a database that already has the collection fails, changing nothing
    // more than the collections created before the clash.
    assert!(matches!(
        target.restore(bytes.as_slice(), &[]),
        Err(Error::CollectionExists(_))
    ));
    Ok(())
}

// ---- acceptance: version 1 files still load ----

/// A snapshot in the version 1 layout, written by hand.
fn v1_snapshot() -> Vec<u8> {
    fn bytes(out: &mut Vec<u8>, b: &[u8]) {
        out.extend_from_slice(&u32::try_from(b.len()).expect("small").to_le_bytes());
        out.extend_from_slice(b);
    }
    let mut out = Vec::new();
    out.extend_from_slice(b"RATSNAP\0");
    out.extend_from_slice(&1u32.to_le_bytes());
    out.extend_from_slice(&1u32.to_le_bytes()); // collections
    bytes(&mut out, b"items");
    out.extend_from_slice(&2u32.to_le_bytes()); // fields
    bytes(&mut out, b"t");
    out.push(0);
    bytes(&mut out, b"n");
    out.push(1);
    out.extend_from_slice(&1u32.to_le_bytes()); // one shard
    let mut shard = Vec::new();
    shard.extend_from_slice(&2u64.to_le_bytes()); // records
    for (key, text, num, expiry) in [
        ("lamp", "warm", "12.5", u64::MAX),
        ("desk", "oak", "90", 9_999_999_999_999),
    ] {
        bytes(&mut shard, key.as_bytes());
        shard.extend_from_slice(&expiry.to_le_bytes());
        shard.extend_from_slice(&2u32.to_le_bytes());
        bytes(&mut shard, b"t");
        bytes(&mut shard, text.as_bytes());
        bytes(&mut shard, b"n");
        bytes(&mut shard, num.as_bytes());
    }
    let crc = crc32fast_hash(&shard);
    out.extend_from_slice(&shard);
    out.extend_from_slice(&crc.to_le_bytes());
    let crc = crc32fast_hash(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

/// CRC-32 (IEEE), bitwise, so the test needs no extra dependency.
fn crc32fast_hash(data: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &b in data {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0xEDB8_8320
            } else {
                crc >> 1
            };
        }
    }
    !crc
}

#[test]
fn version_1_snapshots_still_load() -> Result<()> {
    let clock = clock();
    let v1 = v1_snapshot();

    // From a stream, with entries: a version 1 snapshot carries no LSNs, so all apply.
    let db = Database::new(config(3, &clock, false));
    let source = Database::new(config(1, &clock, true));
    let c = source.create_collection("other", schema())?;
    c.insert("x", &[("t", b"1")])?;
    db.restore(v1.as_slice(), &source.log_from(1).expect("buffered"))?;
    let items = db.collection("items")?;
    assert_eq!(items.len(), 2);
    assert!(items.ttl("desk").is_some_and(|t| t.is_some()));
    assert_eq!(items.ttl("lamp"), Some(None));
    assert!(db.collection("other")?.exists("x"));

    // From a file, through `Database::open`.
    let dir = std::env::temp_dir().join(format!("rations-t025-v1-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir)?;
    fs::write(dir.join("snapshot-00000000000000000001.rsnap"), &v1)?;
    let opened = Database::open(Config {
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        clock: clock.clone(),
        ..Config::default()
    })?;
    assert_eq!(opened.collection("items")?.len(), 2);
    // A new snapshot is version 2 and loads again.
    opened.snapshot()?;
    drop(opened);
    let again = Database::open(Config {
        snapshot_dir: Some(dir.clone()),
        snapshot_interval: None,
        clock,
        ..Config::default()
    })?;
    assert_eq!(again.collection("items")?.len(), 2);
    drop(again);
    fs::remove_dir_all(&dir)?;
    Ok(())
}

// ---- acceptance: damaged streams fail with errors ----

#[test]
fn truncated_or_corrupted_streams_fail_with_an_error_never_a_panic() -> Result<()> {
    let clock = clock();
    let source = Database::new(config(2, &clock, true));
    let c = source.create_collection("c", schema())?;
    for i in 0..5 {
        c.insert(&format!("k{i}"), &[("t", b"v"), ("n", b"4")])?;
    }
    let good = snapshot_bytes(&source)?;
    let target = || Database::new(config(2, &clock, false));
    target().restore(good.as_slice(), &[])?;
    restore_by_shard(&target(), &good, &[])?;

    for cut in 0..good.len() {
        let db = target();
        let result = db.restore(&good[..cut], &[]);
        assert!(
            matches!(result, Err(Error::CorruptSnapshot(_))),
            "cut at {cut}: {result:?}"
        );
        assert!(db.list_collections().is_empty(), "nothing loaded");
        let result = restore_by_shard(&target(), &good[..cut], &[]);
        assert!(
            matches!(result, Err(Error::CorruptSnapshot(_))),
            "by shard, cut at {cut}: {result:?}"
        );
    }
    for i in 0..good.len() {
        for bit in [0u8, 3, 7] {
            let mut bad = good.clone();
            bad[i] ^= 1 << bit;
            assert!(
                matches!(
                    target().restore(bad.as_slice(), &[]),
                    Err(Error::CorruptSnapshot(_))
                ),
                "flip byte {i} bit {bit}"
            );
            // Loading a damaged header may fail before its checksum is known.
            assert!(
                restore_by_shard(&target(), &bad, &[]).is_err(),
                "by shard, flip byte {i} bit {bit}"
            );
        }
    }
    assert!(matches!(
        target().restore(&b""[..], &[]),
        Err(Error::CorruptSnapshot(_))
    ));

    // Bytes after the end are damage too.
    let mut long = good.clone();
    long.push(0);
    assert!(matches!(
        restore_by_shard(&target(), &long, &[]),
        Err(Error::CorruptSnapshot(_))
    ));

    // A failing reader and a failing writer are I/O errors.
    struct Broken;
    impl Read for Broken {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other("broken"))
        }
    }
    impl Write for Broken {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::other("broken"))
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    assert!(matches!(target().restore(Broken, &[]), Err(Error::Io(_))));
    let by_shard = target().restore_by_shard(Broken);
    assert!(matches!(by_shard, Err(Error::Io(_))));
    assert!(matches!(source.snapshot_to(Broken), Err(Error::Io(_))));
    Ok(())
}

#[test]
fn restoring_from_bytes_equals_restoring_from_a_reader() -> Result<()> {
    let keys: Vec<String> = (0..40).map(|i| format!("k{i}")).collect();
    let clock = clock();
    let source = Database::new(config(3, &clock, true));
    let c = source.create_collection("c", schema())?;
    for (i, key) in keys.iter().enumerate().take(30) {
        let n = i.to_string();
        let fields = [("t", b"v".as_slice()), ("n", n.as_bytes())];
        match i % 3 {
            0 => c.insert_with_ttl(key, &fields, Duration::from_secs(5 + i as u64))?,
            _ => c.insert(key, &fields)?,
        }
    }
    let bytes = snapshot_bytes(&source)?;
    // Later entries; those before the snapshot are passed too, and must be skipped.
    c.set_fields("k1", &[("t", b"later")])?;
    c.delete("k2");
    c.expire("k3", Duration::from_secs(3600));
    c.insert("k35", &[("n", b"35")])?;
    source.create_collection("d", schema())?.insert("k0", &[])?;
    let entries = source.log_from(1).expect("buffered");

    // Some records are due by now; the entry for "k3" extends one of them.
    clock.advance(Duration::from_secs(10));
    for entries in [&[][..], &entries] {
        let (by_reader, by_bytes) = (
            Database::new(config(2, &clock, false)),
            Database::new(config(2, &clock, false)),
        );
        by_reader.restore(Trickle(&bytes), entries)?;
        by_bytes.restore_bytes(&bytes, entries)?;
        let restored = dump(&by_bytes, &keys);
        assert_eq!(restored, dump(&by_reader, &keys));
        if !entries.is_empty() {
            assert_eq!(restored, dump(&source, &keys));
            assert!(restored["c"].contains_key("k3"));
        }
    }

    // What cannot be restored changes nothing in a database that holds data.
    let target = Database::new(config(2, &clock, false));
    let kept = target.create_collection("kept", schema())?;
    kept.insert("k0", &[("t", b"v")])?;
    let before = dump(&target, &keys);
    for at in 0..bytes.len() {
        let mut bad = bytes.clone();
        bad[at] ^= 1;
        for bad in [&bad, &bytes[..at]] {
            let result = target.restore_bytes(bad, &entries);
            assert!(matches!(result, Err(Error::CorruptSnapshot(_))), "{at}");
            assert_eq!(target.list_collections(), vec!["kept"]);
        }
    }
    assert_eq!(dump(&target, &keys), before);
    target.create_collection("c", schema())?;
    let before = dump(&target, &keys);
    assert!(matches!(
        target.restore_bytes(&bytes, &entries),
        Err(Error::CollectionExists(name)) if name == "c"
    ));
    assert_eq!(dump(&target, &keys), before);
    Ok(())
}

// ---- review findings ----

#[test]
fn a_record_expired_at_restore_is_not_brought_back_by_later_entries() -> Result<()> {
    let clock = clock();
    let source = Database::new(config(2, &clock, true));
    let c = source.create_collection("c", schema())?;
    c.insert_with_ttl("k", &[("t", b"a"), ("n", b"1")], Duration::from_secs(10))?;
    let bytes = snapshot_bytes(&source)?;
    c.set_fields("k", &[("t", b"b")])?;
    c.insert("fresh", &[("t", b"f")])?;
    // The restore happens after the record's expiry.
    let late = Arc::new(ManualClock::new(
        UNIX_EPOCH + Duration::from_secs(2_000_000),
    ));
    let target = Database::new(config(2, &late, false));
    let entries = source.log_from(1).expect("buffered");
    target.restore(bytes.as_slice(), &entries)?;
    let by_shard = Database::new(config(2, &late, false));
    restore_by_shard(&by_shard, &bytes, &entries)?;
    for target in [target, by_shard] {
        let restored = target.collection("c")?;
        assert!(!restored.exists("k"), "no partial record");
        assert_eq!(restored.len(), 1);
        assert!(restored.exists("fresh"));
    }
    Ok(())
}

#[test]
fn a_name_clash_leaves_the_target_untouched() -> Result<()> {
    let clock = clock();
    let source = Database::new(config(2, &clock, false));
    source.create_collection("a", schema())?.insert("k", &[])?;
    source.create_collection("b", schema())?.insert("k", &[])?;
    let bytes = snapshot_bytes(&source)?;
    let target = Database::new(config(2, &clock, false));
    target.create_collection("b", schema())?;
    assert!(matches!(
        target.restore(bytes.as_slice(), &[]),
        Err(Error::CollectionExists(name)) if name == "b"
    ));
    assert_eq!(target.list_collections(), vec!["b"]);
    Ok(())
}

// ---- one shard at a time ----

/// A shard is loaded once it has arrived, and not before its checksum is known to be right.
#[test]
fn a_damaged_shard_is_not_loaded_but_those_before_it_are() -> Result<()> {
    let clock = clock();
    let source = Database::new(config(8, &clock, false));
    let c = source.create_collection("c", schema())?;
    // More than the load hands over at once, so that something is loaded before the damage.
    let value = [b'v'; 4096];
    for i in 0..8000 {
        c.insert(&format!("k{i}"), &[("t", b"v"), ("raw", &value)])?;
    }
    let mut bytes = snapshot_bytes(&source)?;
    let at = bytes.len() - 100; // in the last shard
    bytes[at] ^= 1;
    let target = Database::new(config(3, &clock, false));
    let result = target.restore_by_shard(bytes.as_slice());
    assert!(matches!(result, Err(Error::CorruptSnapshot(_))));
    let loaded = target.collection("c")?.len();
    assert!((1..8000).contains(&loaded), "{loaded}");
    Ok(())
}

// ---- log entries between the shards ----

/// A small deterministic random number generator (xorshift64).
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        usize::try_from(self.0 % n as u64).expect("small")
    }
}

const NAMES: [&str; 4] = ["a", "b", "c", "d"];
const SHARDS: usize = 4;

/// One random write; the collection it dropped, if any. A dropped one comes back later.
fn random_write(db: &Database, rng: &mut Rng) -> Result<Option<usize>> {
    let at = rng.below(NAMES.len());
    let Ok(c) = db.collection(NAMES[at]) else {
        db.create_collection(NAMES[at], schema())?;
        return Ok(None);
    };
    let key = format!("k{}", rng.below(40));
    let n = rng.below(1000).to_string();
    let fields = [("n", n.as_bytes()), ("t", b"text")];
    match rng.below(40) {
        0 => {
            db.drop_collection(NAMES[at])?;
            return Ok(Some(at));
        }
        1..=12 => c.insert(&key, &fields)?,
        13..=22 => c.set_fields(&key, &fields[..1])?,
        23..=26 => drop(c.remove_fields(&key, &["t"])),
        27..=30 => drop(c.delete(&key)),
        31..=33 => drop(c.expire(&key, Duration::from_secs(60))),
        34..=36 => drop(c.persist(&key)),
        _ => c.insert_with_ttl(&key, &fields, Duration::from_secs(90))?,
    }
    Ok(None)
}

/// A snapshot of `source` in small parts, with the entries up to each shard before it, and the
/// first entry that is not among them. `write` runs after each shard was read, with its number.
fn parts_of(
    source: &Database,
    mut write: impl FnMut(usize) -> Result<()>,
) -> Result<(Vec<SnapshotPart>, u64)> {
    let mut next = source.latest_lsn() + 1;
    let (mut parts, mut bytes, mut shard) = (Vec::new(), Vec::new(), 0);
    let cut = |bytes: &mut Vec<u8>, parts: &mut Vec<SnapshotPart>| {
        parts.extend(bytes.chunks(100).map(|b| SnapshotPart::Bytes(b.to_vec())));
        bytes.clear();
    };
    source.snapshot_between_shards(&mut bytes, |bytes, lsn| {
        let mut entries = source.log_from(next).expect("buffered");
        entries.retain(|entry| entry.lsn <= lsn);
        if !entries.is_empty() {
            next = lsn + 1;
            cut(bytes, &mut parts);
            let batches = entries.chunks(7);
            parts.extend(batches.map(|b| SnapshotPart::Entries(b.to_vec())));
        }
        write(shard).map_err(io::Error::other)?;
        shard += 1;
        Ok(())
    })?;
    cut(&mut bytes, &mut parts);
    Ok((parts, next))
}

#[test]
fn entries_between_the_shards_give_the_source() -> Result<()> {
    let keys: Vec<String> = (0..40).map(|i| format!("k{i}")).collect();
    // Drops of a collection of the snapshot before, within and after its shards.
    let mut drops = [0; 3];
    for seed in 1..=150 {
        let mut rng = Rng(seed * 0x9E37_79B9);
        let clock = clock();
        let source = Database::new(config(SHARDS, &clock, true));
        for name in NAMES {
            source.create_collection(name, schema())?;
        }
        for _ in 0..200 {
            random_write(&source, &mut rng)?;
        }
        for name in NAMES {
            if source.collection(name).is_err() {
                source.create_collection(name, schema())?;
            }
        }
        let mut in_snapshot = [true; NAMES.len()];
        let (parts, next) = parts_of(&source, |shard| {
            for _ in 0..rng.below(30) {
                let Some(at) = random_write(&source, &mut rng)? else {
                    continue;
                };
                if std::mem::take(&mut in_snapshot[at]) {
                    let read = (shard + 1).saturating_sub(at * SHARDS);
                    drops[usize::from(read > 0) + usize::from(read >= SHARDS)] += 1;
                }
            }
            Ok(())
        })?;
        for _ in 0..50 {
            random_write(&source, &mut rng)?;
        }

        let expected = dump(&source, &keys);
        for shards in [3, SHARDS] {
            let target = Database::new(config(shards, &clock, false));
            // Every change finds its record: none is applied to a part that is not there.
            let _refusing = target.refuse_missing();
            let mut restored = target.restore_with_entries(parts.iter().cloned().map(Ok))?;
            for entry in source.log_from(next).expect("buffered") {
                target.apply_restored(&mut restored, &entry)?;
            }
            assert_eq!(dump(&target, &keys), expected, "seed {seed}");
        }
    }
    assert!(drops.iter().all(|&n| n > 20), "{drops:?}");
    Ok(())
}

/// The same for a snapshot of only some records, with only their entries.
#[test]
fn entries_of_some_records_between_the_shards_give_those_records() -> Result<()> {
    let keys: Vec<String> = (0..40).map(|i| format!("k{i}")).collect();
    let keep = |key: &str| key.ends_with(['1', '4', '7']);
    let kept: Vec<String> = keys.iter().filter(|key| keep(key)).cloned().collect();
    let is_kept = |entry: &LogEntry| entry.op.target().is_none_or(|(_, key)| keep(key));
    let mut between = 0;
    for seed in 1..=100 {
        let mut rng = Rng(seed * 0x9E37_79B9);
        let clock = clock();
        let source = Database::new(config(SHARDS, &clock, true));
        for name in NAMES {
            source.create_collection(name, schema())?;
        }
        for _ in 0..200 {
            random_write(&source, &mut rng)?;
        }
        let mut next = source.latest_lsn() + 1;
        let (mut parts, mut bytes) = (Vec::new(), Vec::new());
        let before_shard = |bytes: &mut &mut Vec<u8>, lsn: u64| {
            let mut entries = source.log_from(next).expect("buffered");
            entries.retain(|entry| entry.lsn <= lsn && is_kept(entry));
            next = next.max(lsn + 1);
            between += entries.len();
            parts.push(SnapshotPart::Bytes(std::mem::take(*bytes)));
            // Also when there is none.
            parts.push(SnapshotPart::Entries(entries));
            for _ in 0..rng.below(30) {
                random_write(&source, &mut rng).map_err(io::Error::other)?;
            }
            Ok(())
        };
        source.snapshot_where_between_shards(&mut bytes, |_, key| keep(key), before_shard)?;
        parts.push(SnapshotPart::Bytes(bytes));

        let target = Database::new(config(3, &clock, false));
        // Every change finds its record: none is applied to a part that is not there.
        let _refusing = target.refuse_missing();
        let mut restored = target.restore_with_entries(parts.into_iter().map(Ok))?;
        for entry in source.log_from(next).expect("buffered") {
            if is_kept(&entry) {
                target.apply_restored(&mut restored, &entry)?;
            }
        }
        // The source has other records too, which `dump` does not allow.
        let expected = dump(&source, &keys).into_iter().map(|(name, mut records)| {
            records.retain(|key, _| keep(key));
            (name, records)
        });
        assert_eq!(dump(&target, &kept), expected.collect(), "seed {seed}");
    }
    assert!(between > 1000, "{between}");
    Ok(())
}

#[test]
fn entries_in_a_wrong_place_and_cut_parts_are_refused() -> Result<()> {
    let clock = clock();
    let source = Database::new(config(SHARDS, &clock, true));
    let c = source.create_collection("c", schema())?;
    for i in 0..40 {
        c.insert(&format!("k{i}"), &[("t", b"v")])?;
    }
    let (parts, _) = parts_of(&source, |i| c.insert(&format!("k{i}"), &[("n", b"1")]))?;
    let load = |parts: Vec<SnapshotPart>| {
        let target = Database::new(config(2, &clock, false));
        target.restore_with_entries(parts.into_iter().map(Ok))
    };
    load(parts.clone())?;
    for cut in 0..parts.len() {
        let result = load(parts[..cut].to_vec());
        assert!(matches!(result, Err(Error::CorruptSnapshot(_))), "{cut}");
    }
    let is_entries = |part: &SnapshotPart| matches!(part, SnapshotPart::Entries(_));
    let at = parts.iter().position(is_entries).expect("entries");
    // Inside the shard before, and after the last shard.
    for to in [at - 1, parts.len() - 1] {
        let mut moved = parts.clone();
        let entries = moved.remove(at);
        moved.insert(to, entries);
        assert!(matches!(load(moved), Err(Error::CorruptSnapshot(_))));
    }
    // Newer than the shard they come before.
    let last = parts.iter().rposition(is_entries).expect("entries");
    let mut early = parts.clone();
    early.swap(at, last);
    assert!(matches!(load(early), Err(Error::CorruptSnapshot(_))));
    Ok(())
}

#[test]
fn entries_out_of_lsn_order_are_refused() -> Result<()> {
    let clock = clock();
    let source = Database::new(config(SHARDS, &clock, true));
    let c = source.create_collection("c", schema())?;
    // Two batches of entries, or more, before each shard but the first.
    let (parts, _) = parts_of(&source, |shard| {
        (0..14).try_for_each(|i| c.insert(&format!("k{shard}-{i}"), &[("t", b"v")]))
    })?;
    let load = |parts: Vec<SnapshotPart>| {
        let target = Database::new(config(2, &clock, false));
        target.restore_with_entries(parts.into_iter().map(Ok))
    };
    load(parts.clone())?;
    let is_entries = |part: &SnapshotPart| matches!(part, SnapshotPart::Entries(_));
    let at = parts.iter().position(is_entries).expect("entries");
    assert!(is_entries(&parts[at + 1]));

    let mut batches_swapped = parts.clone();
    batches_swapped.swap(at, at + 1);
    let mut entries_swapped = parts;
    let SnapshotPart::Entries(entries) = &mut entries_swapped[at] else {
        unreachable!("entries");
    };
    entries.swap(0, 1); // the last one stays the newest
    for parts in [batches_swapped, entries_swapped] {
        let result = load(parts);
        assert!(matches!(result, Err(Error::CorruptSnapshot(m)) if m.contains("LSN order")));
    }
    Ok(())
}
