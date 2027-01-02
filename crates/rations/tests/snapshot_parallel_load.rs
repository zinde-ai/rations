//! Opening a snapshot, quiet or written while writes came in, gives the same database whatever the
//! number of threads that load and of shards, and damage anywhere in the file is still found.

use std::collections::BTreeMap;
use std::io::Write;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant, UNIX_EPOCH};

use rations::db::{Config, Database, SnapshotTag};
use rations::expiry::ManualClock;
use rations::query::filter::Filter;
use rations::query::group::{GroupKey, Reducer};
use rations::query::sort::Order;
use rations::query::{Query, QueryResult};
use rations::schema::Schema;
use rations::{Error, Number};

/// The number of shards of every database that writes a snapshot here.
const STORED: usize = 8;
/// Fewer shards than stored, one, as many, and more.
const SHARDS: [usize; 4] = [1, 3, STORED, 13];
/// More than two load batches of 16,384 records.
const MANY: usize = 40_000;
/// Enough for each shard to hold some hundred records.
const SOME: usize = 3_000;
const TAG: &[u8] = b"history 7";

/// A directory that is removed when dropped.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let name = format!("rations-parallel-{name}-{}", std::process::id());
        let dir = Dir(std::env::temp_dir().join(name));
        dir.hold(&[]);
        dir
    }

    /// Makes `files` the only snapshots in the directory, the oldest first.
    fn hold(&self, files: &[&[u8]]) {
        let _ = std::fs::remove_dir_all(&self.0);
        std::fs::create_dir_all(&self.0).unwrap();
        for (i, bytes) in files.iter().enumerate() {
            let name = format!("snapshot-{:020}.rsnap", i + 1);
            std::fs::write(self.0.join(name), bytes).unwrap();
        }
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn clock() -> Arc<ManualClock> {
    let start = UNIX_EPOCH + Duration::from_secs(1_000_000);
    Arc::new(ManualClock::new(start))
}

fn config(shards: usize, log: bool, clock: &Arc<ManualClock>) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(shards).unwrap(),
        log_enabled: log,
        snapshot_interval: None,
        snapshot_tag: Some(SnapshotTag::new(|| TAG.to_vec())),
        clock: clock.clone(),
        ..Config::default()
    }
}

fn open_with(dir: &Path, config: Config) -> rations::Result<Database> {
    Database::open(Config {
        snapshot_dir: Some(dir.to_owned()),
        ..config
    })
}

/// Ends `db` without the snapshot that a drop writes.
fn crash(db: Database) {
    std::mem::forget(db);
}

fn schema() -> Schema {
    Schema::new().text("t").numeric("n")
}

/// The fields of a record, and its expiry as [`Collection::ttl`] gives it.
type Held = (Vec<(String, Vec<u8>)>, Option<Option<Duration>>);

/// Every record of every collection.
fn dump(db: &Database) -> BTreeMap<String, BTreeMap<String, Held>> {
    let mut all = BTreeMap::new();
    for name in db.list_collections() {
        let collection = db.collection(&name).unwrap();
        let mut records = BTreeMap::new();
        for shard in 0..collection.shard_count() {
            let (keys, _) = collection
                .scan_keys(shard, Default::default(), usize::MAX)
                .unwrap();
            for key in keys {
                // A record that is due may still be stored.
                let Some(fields) = collection.get(&key) else {
                    continue;
                };
                let mut fields: Vec<_> = fields
                    .into_iter()
                    .map(|(field, value)| (field.to_string(), value))
                    .collect();
                fields.sort();
                let twice = records.insert(key.to_string(), (fields, collection.ttl(&key)));
                assert!(twice.is_none(), "{name}/{key} is stored twice");
            }
        }
        all.insert(name, records);
    }
    all
}

/// What searches find: by words, by a range, by what is missing, and in groups.
fn searches(db: &Database) -> Vec<QueryResult> {
    let bound = |v: f64| std::ops::Bound::Included(Number::new(v).unwrap());
    let queries = [
        Query::new()
            .filter(Filter::eq("t", "w3"))
            .sort_by("n", Order::Asc)
            .limit(50),
        Query::new()
            .filter(Filter::range("n", bound(100.0), bound(900.0)))
            .sort_by("n", Order::Desc)
            .limit(50),
        Query::new().filter(Filter::eq("t", "due")).count_only(),
        Query::new().filter(Filter::eq("t", "written")).count_only(),
        Query::new().filter(Filter::missing("n")).count_only(),
        Query::new()
            .filter(Filter::All)
            .group_by(["t"])
            .reduce([Reducer::Count, Reducer::Sum("n".into())])
            .sort_groups_by(GroupKey::Field("t".into()), Order::Asc),
    ];
    let mut found = Vec::new();
    for name in db.list_collections() {
        let collection = db.collection(&name).unwrap();
        found.extend(queries.iter().map(|q| collection.query(q).unwrap()));
    }
    found
}

/// Says which record differs, as all of them are too many to print.
fn assert_same(loaded: &Database, expected: &Database, what: &str) {
    let (got, want) = (dump(loaded), dump(expected));
    let names = |all: &BTreeMap<String, _>| all.keys().cloned().collect::<Vec<_>>();
    assert_eq!(names(&got), names(&want), "{what}");
    for (name, want) in &want {
        let got = &got[name];
        for (key, record) in want {
            assert_eq!(got.get(key), Some(record), "{what}: {name}/{key}");
        }
        for key in got.keys() {
            assert!(want.contains_key(key), "{what}: {name}/{key} is too much");
        }
    }
    assert!(
        searches(loaded) == searches(expected),
        "{what}: the searches find something else"
    );
}

/// A database with an empty collection, one with fewer records than shards, and one with `records`.
/// Some records are due after 10 seconds, and some in an hour.
fn source(records: usize, log: bool, clock: &Arc<ManualClock>) -> Database {
    let db = Database::new(config(STORED, log, clock));
    let big = db.create_collection("big", schema()).unwrap();
    db.create_collection("empty", schema()).unwrap();
    let few = db.create_collection("few", schema()).unwrap();
    for i in 0..records {
        let (key, n, word) = (format!("k{i}"), i.to_string(), format!("w{}", i % 7));
        let fields: [(&str, &[u8]); 2] = [("n", n.as_bytes()), ("t", word.as_bytes())];
        match i % 10 {
            0 => big.insert_with_ttl(
                &key,
                &[("n", n.as_bytes()), ("t", b"due")],
                Duration::from_secs(10),
            ),
            1 => big.insert_with_ttl(&key, &fields, Duration::from_secs(3600)),
            2 => big.insert(&key, &[("t", word.as_bytes()), ("note", b"\xff\0 raw")]),
            _ => big.insert(&key, &fields),
        }
        .unwrap();
    }
    for key in ["one", "schl\u{fc}ssel \u{1f511}", ""] {
        few.insert(key, &[("n", b"1"), ("t", b"w3")]).unwrap();
    }
    db
}

/// Changes of every kind, other ones for each `round`.
fn write_round(db: &Database, round: usize) {
    let big = db.collection("big").unwrap();
    let few = db.collection("few").unwrap();
    for step in 0..12 {
        // Each key is changed in several rounds, so that applying an entry twice shows.
        let at = |kind: usize| format!("k{}", 10 * ((round * 5 + step * 3) % 200) + kind);
        let n = (round * 100 + step).to_string();
        let n = n.as_bytes();
        // One that is due after 10 seconds. Once the log is past all that the snapshot reflects, a
        // database that leaves out what is due no longer knows of it.
        if round < 3 * STORED - 1 {
            big.set_fields(&at(0), &[("n", n)]).unwrap();
        }
        big.set_fields(&at(3), &[("n", n), ("t", b"written")])
            .unwrap();
        big.delete(&at(4));
        big.insert(&at(5), &[("n", n)]).unwrap();
        if big.exists(&at(6)) {
            big.expire(&at(6), Duration::from_secs(500 + round as u64));
        }
        big.persist(&at(1));
        if round % 2 == 0 {
            big.insert(&at(4), &[("t", b"written")]).unwrap();
        }
    }
    big.insert(&format!("new{round}"), &[("t", b"written")])
        .unwrap();
    few.set_fields("one", &[("n", round.to_string().as_bytes())])
        .unwrap();
    if round == 20 {
        few.delete("");
    }
}

/// A snapshot, and where each of its shards begins.
struct Snapshot {
    bytes: Vec<u8>,
    shards: Vec<usize>,
    /// The LSN that it reaches, and the newest one that a shard reflects.
    base: u64,
    newest: u64,
}

/// Writes a snapshot of `db`, with `write` after each shard is read.
fn snapshot(db: &Database, mut write: impl FnMut(usize)) -> Snapshot {
    let base = db.latest_lsn();
    let mut newest = base;
    let (mut bytes, mut shards) = (Vec::new(), Vec::new());
    db.snapshot_between_shards(&mut bytes, |out, lsn| {
        out.flush()?;
        write(shards.len());
        shards.push(out.len());
        newest = lsn;
        Ok(())
    })
    .unwrap();
    assert_eq!(shards.len(), 3 * STORED);
    Snapshot {
        bytes,
        shards,
        base,
        newest,
    }
}

/// A snapshot of `source` during which writes came in, and a few more writes after it.
fn snapshot_under_writes(source: &Database) -> Snapshot {
    let written = snapshot(source, |shard| write_round(source, shard));
    assert!(written.newest > written.base + 100);
    write_round(source, 3 * STORED);
    written
}

/// What the snapshot holds, by the way that restores it from its bytes as a stream.
fn restored(bytes: &[u8], shards: usize, clock: &Arc<ManualClock>) -> Database {
    let db = Database::new(config(shards, false, clock));
    db.restore_bytes(bytes, &[]).unwrap();
    db
}

/// Gives `db` the entries of `source` after `from` up to `to`, numbered as a replica does it.
fn resume(db: &Database, source: &Database, from: u64, to: u64) {
    for entry in source.log_from(from + 1).expect("buffered") {
        if entry.lsn > to {
            break;
        }
        db.align_log(entry.lsn - 1);
        db.apply_resuming(&entry).unwrap();
    }
}

fn recovered(db: &Database) -> (u64, Vec<u8>) {
    let recovered = db.recovered().expect("opened from a snapshot");
    (recovered.base_lsn, recovered.tag)
}

#[test]
fn a_snapshot_written_under_writes_opens_with_what_it_holds_and_resumes() {
    let clock = clock();
    let source = source(MANY, true, &clock);
    let written = snapshot_under_writes(&source);
    clock.advance(Duration::from_secs(10)); // some records are due exactly now
    let dir = Dir::new("under-writes");
    let expected = restored(&written.bytes, 5, &clock);
    // A pod keeps what is due, as its master may have extended that; then it is stored but not seen.
    for (shards, keep_due) in SHARDS.into_iter().flat_map(|n| [(n, false), (n, true)]) {
        let what = format!("{shards} shards, keep_due {keep_due}");
        dir.hold(&[&written.bytes]);
        let following = Config {
            keep_due,
            ..config(shards, true, &clock)
        };
        let db = open_with(&dir.0, following).unwrap();
        assert_eq!(recovered(&db), (written.base, TAG.to_vec()), "{what}");
        assert_eq!(db.latest_lsn(), written.base, "{what}");
        assert!(db.snapshot_reflects_past(written.newest - 1), "{what}");
        assert!(!db.snapshot_reflects_past(written.newest), "{what}");
        assert_same(&db, &expected, &what);

        resume(&db, &source, written.base, source.latest_lsn());
        assert_same(&db, &source, &format!("{what}, resumed"));
        crash(db);

        // Without a log nothing follows, and the database is the same.
        let db = open_with(&dir.0, config(shards, false, &clock)).unwrap();
        assert_same(&db, &expected, &format!("{what}, no log"));
        assert_eq!(db.collection("big").unwrap().shard_count(), shards);
        crash(db);
    }
}

#[test]
fn another_snapshot_before_the_log_has_caught_up_opens_and_resumes_too() {
    let clock = clock();
    let source = source(SOME, true, &clock);
    let written = snapshot_under_writes(&source);
    clock.advance(Duration::from_secs(10));
    let dir = Dir::new("again");
    let span = written.newest - written.base;
    for (first, second) in [(STORED, 3), (3, STORED), (13, 1), (1, 13)] {
        dir.hold(&[&written.bytes]);
        let mut db = open_with(&dir.0, config(first, true, &clock)).unwrap();
        let mut applied = written.base;
        for part in 1..4 {
            let what = format!("{first} then {second} shards, restart {part}");
            let to = written.base + span * part / 4;
            resume(&db, &source, applied, to);
            applied = to;
            db.snapshot().unwrap();
            let again = open_with(&dir.0, config(second, true, &clock)).unwrap();
            assert_same(&again, &db, &what);
            assert_eq!(recovered(&again), (applied, TAG.to_vec()), "{what}");
            assert!(again.snapshot_reflects_past(written.newest - 1), "{what}");
            crash(std::mem::replace(&mut db, again));
        }
        resume(&db, &source, applied, source.latest_lsn());
        assert_same(&db, &source, &format!("{first} then {second} shards"));
        crash(db);
    }
}

#[test]
fn a_quiet_snapshot_opens_with_the_records_of_its_source_in_the_configured_shards() {
    for log in [true, false] {
        let clock = clock();
        let source = source(MANY, log, &clock);
        let quiet = snapshot(&source, |_| {});
        clock.advance(Duration::from_secs(10));
        let dir = Dir::new(&format!("quiet-{log}"));
        for shards in SHARDS {
            let what = format!("log {log}, {shards} shards");
            dir.hold(&[&quiet.bytes]);
            let db = open_with(&dir.0, config(shards, log, &clock)).unwrap();
            assert_eq!(recovered(&db), (quiet.base, TAG.to_vec()), "{what}");
            assert!(!db.snapshot_reflects_past(quiet.base), "{what}");
            assert_same(&db, &source, &what);
            for (name, records) in [("big", MANY - MANY / 10), ("empty", 0), ("few", 3)] {
                let collection = db.collection(name).unwrap();
                assert_eq!(collection.len(), records, "{what}: {name}");
                assert_eq!(collection.shard_count(), shards, "{what}: {name}");
            }
            // What had expired is left out, not merely hidden.
            assert!(!db.collection("big").unwrap().exists("k0"), "{what}");
            crash(db);
        }
    }
}

/// `file` with the checksum that belongs at its end.
fn sealed(mut file: Vec<u8>) -> Vec<u8> {
    let sum = crc32fast::hash(&file);
    file.extend_from_slice(&sum.to_le_bytes());
    file
}

/// The snapshot `bytes` as format version 2 has it: without the tag.
fn as_version_2(bytes: &[u8]) -> Vec<u8> {
    assert_eq!(bytes[8..12], 3u32.to_le_bytes());
    let tag = 20 + 4 + TAG.len();
    assert_eq!(&bytes[24..tag], TAG);
    let mut file = bytes[..8].to_vec();
    file.extend_from_slice(&2u32.to_le_bytes());
    file.extend_from_slice(&bytes[12..20]); // the base LSN
    file.extend_from_slice(&bytes[tag..bytes.len() - 4]);
    sealed(file)
}

/// What `db` holds as format version 1 has it, which does not tell how a key finds its shard: the
/// records go to the shards in turns.
fn as_version_1(db: &Database, now: Duration) -> Vec<u8> {
    fn put(out: &mut Vec<u8>, bytes: &[u8]) {
        out.extend_from_slice(&u32::try_from(bytes.len()).unwrap().to_le_bytes());
        out.extend_from_slice(bytes);
    }
    let held = dump(db);
    let mut file = b"RATSNAP\0".to_vec();
    file.extend_from_slice(&1u32.to_le_bytes());
    file.extend_from_slice(&u32::try_from(held.len()).unwrap().to_le_bytes());
    for (name, records) in held {
        put(&mut file, name.as_bytes());
        file.extend_from_slice(&2u32.to_le_bytes());
        for (field, kind) in [("t", 0), ("n", 1)] {
            put(&mut file, field.as_bytes());
            file.push(kind);
        }
        file.extend_from_slice(&u32::try_from(STORED).unwrap().to_le_bytes());
        for shard in 0..STORED {
            let of_shard: Vec<_> = records.iter().skip(shard).step_by(STORED).collect();
            let mut out = (of_shard.len() as u64).to_le_bytes().to_vec();
            for (key, (fields, ttl)) in of_shard {
                put(&mut out, key.as_bytes());
                let due = |left: Duration| u64::try_from((now + left).as_millis()).unwrap();
                let due = ttl.unwrap().map_or(u64::MAX, due);
                out.extend_from_slice(&due.to_le_bytes());
                out.extend_from_slice(&u32::try_from(fields.len()).unwrap().to_le_bytes());
                for (field, value) in fields {
                    put(&mut out, field.as_bytes());
                    put(&mut out, value);
                }
            }
            file.extend_from_slice(&sealed(out));
        }
    }
    sealed(file)
}

#[test]
fn files_of_format_versions_1_and_2_still_open() {
    let clock = clock();
    let source = source(SOME, true, &clock);
    let version_1 = as_version_1(&source, Duration::from_secs(1_000_000));
    let version_2 = as_version_2(&snapshot(&source, |_| {}).bytes);
    let of_version_2 = restored(&version_2, 5, &clock);
    let under_writes = as_version_2(&snapshot_under_writes(&source).bytes);
    let of_under_writes = restored(&under_writes, 5, &clock);
    let dir = Dir::new("versions");
    for (what, file, expected) in [
        ("version 1", &version_1, &of_version_2),
        ("version 2", &version_2, &of_version_2),
        ("version 2 under writes", &under_writes, &of_under_writes),
    ] {
        for (shards, log) in SHARDS.into_iter().flat_map(|n| [(n, true), (n, false)]) {
            let what = format!("{what}, {shards} shards, log {log}");
            dir.hold(&[file]);
            let db = open_with(&dir.0, config(shards, log, &clock)).unwrap();
            assert_same(&db, expected, &what);
            assert!(recovered(&db).1.is_empty(), "{what}: it has no tag");
            crash(db);
        }
    }
}

/// Snapshots of both kinds to damage, each with whether the log is on when it is opened, which
/// decides how the file is read, and an older one with other data.
fn to_damage(clock: &Arc<ManualClock>) -> (Vec<(&'static str, bool, Snapshot)>, Vec<u8>) {
    let older = Database::new(config(2, true, clock));
    let big = older.create_collection("big", schema()).unwrap();
    for i in 0..20 {
        big.insert(&format!("k{i}"), &[("n", b"5"), ("t", b"old")])
            .unwrap();
    }
    older.create_collection("old", schema()).unwrap();
    let older = snapshot_bytes(&older);

    let source = source(SOME, true, clock);
    let quiet = || snapshot(&source, |_| {});
    let mut all = vec![("quiet", true, quiet()), ("quiet, no log", false, quiet())];
    all.push(("under writes", true, snapshot_under_writes(&source)));
    (all, older)
}

fn snapshot_bytes(db: &Database) -> Vec<u8> {
    let mut bytes = Vec::new();
    db.snapshot_to(&mut bytes).unwrap();
    bytes
}

/// Every damage that a file can have here, with what it is called.
fn damages(good: &Snapshot) -> Vec<(String, Vec<u8>)> {
    let bytes = &good.bytes;
    let mut all = Vec::new();
    let mut change = |what: String, at: usize, new: &[u8]| {
        let mut bad = bytes.clone();
        bad[at..at + new.len()].copy_from_slice(new);
        assert!(bad != *bytes, "{what} changes nothing");
        all.push((what, bad));
    };
    let ends = good.shards[1..].iter().copied().chain([bytes.len() - 4]);
    for (shard, (&start, end)) in good.shards.iter().zip(ends).enumerate() {
        let middle = (start + end) / 2;
        change(format!("shard {shard}"), middle, &[bytes[middle] ^ 0x10]);
        change(format!("LSN of shard {shard}"), start, &[bytes[start] ^ 1]);
        // The length of the value of the first field `n` in the shard.
        let name = b"\x01\0\0\0n";
        let field = bytes[start..end]
            .windows(name.len())
            .position(|w| w == name);
        if let (Some(field), 0) = (field, shard % 5) {
            let length = start + field + name.len();
            let rest = u32::try_from(bytes.len() - length - 8).unwrap();
            for wrong in [0, rest, u32::MAX] {
                let what = format!("length {wrong} in shard {shard}");
                change(what, length, &wrong.to_le_bytes());
            }
        }
    }
    let last = bytes.len() - 1;
    change("the checksum".into(), last, &[bytes[last] ^ 1]);
    for cut in [0, 11, good.shards[0], good.shards[3] + 1, last / 2, last] {
        all.push((format!("cut at {cut}"), bytes[..cut].to_vec()));
    }
    all
}

#[test]
fn damage_anywhere_falls_back_to_the_older_snapshot_with_exactly_its_data() {
    let clock = clock();
    let (snapshots, older) = to_damage(&clock);
    let expected = restored(&older, 5, &clock);
    let dir = Dir::new("damage");
    for (kind, log, good) in &snapshots {
        for (damage, bad) in damages(good) {
            let what = format!("{kind}, {damage}");
            dir.hold(&[&older, &bad]);
            let db = open_with(&dir.0, config(STORED, *log, &clock))
                .unwrap_or_else(|e| panic!("{what}: {e}"));
            assert_same(&db, &expected, &what);
            let (base, tag) = recovered(&db);
            assert_eq!((base, tag), (22, TAG.to_vec()), "{what}");
            assert!(!db.snapshot_reflects_past(base), "{what}");
            crash(db);
        }
    }
}

#[test]
fn without_an_intact_file_open_fails_with_corrupt_snapshot() {
    let clock = clock();
    let (snapshots, mut older) = to_damage(&clock);
    let middle = older.len() / 2;
    older[middle] ^= 1;
    let dir = Dir::new("corrupt");
    for (kind, log, good) in &snapshots {
        for (damage, bad) in damages(good).into_iter().step_by(4) {
            dir.hold(&[&older, &bad]);
            let opened = open_with(&dir.0, config(STORED, *log, &clock));
            assert!(
                matches!(opened, Err(Error::CorruptSnapshot(_))),
                "{kind}, {damage}: {:?}",
                opened.err()
            );
        }
    }
}

/// An intact file whose records have more field names than the settings allow is no damage. One that
/// is damaged too is passed over, whichever of the two is found first.
#[test]
fn a_record_that_does_not_fit_is_its_own_error_unless_the_file_is_damaged() {
    let clock = clock();
    let (snapshots, older) = to_damage(&clock);
    let expected = restored(&older, 5, &clock);
    let dir = Dir::new("no-fit");
    for (kind, log, good) in &snapshots {
        // The third name is `note`.
        let small = || Config {
            max_field_names: 2,
            ..config(STORED, *log, &clock)
        };
        dir.hold(&[&older, &good.bytes]);
        let opened = open_with(&dir.0, small());
        assert!(
            matches!(opened, Err(Error::TooManyFields(_))),
            "{kind}: {:?}",
            opened.err()
        );
        let mut bad = good.bytes.clone();
        let last = bad.len() - 1;
        bad[last] ^= 1;
        dir.hold(&[&older, &bad]);
        let db = open_with(&dir.0, small()).unwrap_or_else(|e| panic!("{kind}: {e}"));
        assert_same(&db, &expected, kind);
        crash(db);
    }
}

/// Runs the other tests of this file in processes that load with one thread, two, and sixteen.
#[test]
fn it_all_holds_with_any_number_of_threads() {
    for threads in ["1", "2", "16"] {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--skip", "it_all_holds_with_any_number_of_threads"])
            .env("RAYON_NUM_THREADS", threads)
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(300);
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("the tests hang with {threads} threads");
            }
            std::thread::sleep(Duration::from_millis(50));
        };
        assert!(status.success(), "with {threads} threads: {status}");
    }
}
