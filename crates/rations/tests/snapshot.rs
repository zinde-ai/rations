//! Snapshots: round trip, damaged files, expiry at load, timer, and concurrency.

use std::fs;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use rations::db::{Config, Database, LastSnapshot, SnapshotFailed};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::expiry::ManualClock;
use rations::query::filter::Filter;
use rations::query::group::{GroupKey, Reducer};
use rations::query::sort::Order;
use rations::query::Query;
use rations::schema::Schema;
use rations::{Error, Number, Result};

/// A scratch directory that is removed when dropped.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("rations-t012-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        Dir(path)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn config(dir: &Path, shards: usize, clock: &Arc<ManualClock>) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("nonzero"),
        snapshot_dir: Some(dir.to_owned()),
        snapshot_interval: None,
        clock: clock.clone(),
        ..Config::default()
    }
}

fn clock() -> Arc<ManualClock> {
    Arc::new(ManualClock::new(
        UNIX_EPOCH + Duration::from_secs(1_000_000),
    ))
}

fn snapshot_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .map(|d| d.filter_map(|e| e.ok().map(|e| e.path())).collect())
        .unwrap_or_default();
    files.sort();
    files
}

/// A small deterministic generator so the "random" database is reproducible.
struct Lcg(u64);

impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

#[test]
fn round_trip_gives_identical_gets_and_queries() -> Result<()> {
    let dir = Dir::new("round-trip");
    let clock = clock();
    let db = Database::open(config(&dir.0, 4, &clock))?;
    let items = db.create_collection("items", Schema::new().text("tag").numeric("price"))?;
    let empty = db.create_collection("empty", Schema::new())?;
    let _ = empty;
    let mut rng = Lcg(7);
    let mut keys = Vec::new();
    for i in 0..600 {
        let key = format!("key-{i}");
        let tag = format!("tag{}", rng.next(6));
        let price = format!("{}.{}", rng.next(100), rng.next(100));
        let note = vec![u8::try_from(rng.next(256)).expect("small"); rng.next(8) as usize];
        let mut fields: Vec<(&str, &[u8])> = vec![("note", &note)];
        if rng.next(5) != 0 {
            fields.push(("tag", tag.as_bytes()));
        }
        if rng.next(4) != 0 {
            fields.push(("price", price.as_bytes()));
        }
        match rng.next(3) {
            0 => items.insert_with_ttl(&key, &fields, Duration::from_secs(60 + rng.next(1000)))?,
            _ => items.insert(&key, &fields)?,
        }
        keys.push(key);
    }
    for key in keys.iter().step_by(7) {
        items.delete(key);
    }
    db.snapshot()?;

    // A different shard count on load: records are routed again.
    let loaded = Database::open(config(&dir.0, 3, &clock))?;
    assert_eq!(loaded.list_collections(), vec!["empty", "items"]);
    let copy = loaded.collection("items")?;
    assert_eq!(copy.len(), items.len());
    for key in &keys {
        assert_eq!(copy.get(key), items.get(key), "{key}");
        assert_eq!(copy.ttl(key), items.ttl(key), "{key}");
    }
    let low = Filter::range(
        "price",
        std::ops::Bound::Included(Number::parse(b"10")?),
        std::ops::Bound::Excluded(Number::parse(b"60")?),
    );
    let queries = [
        Query::new()
            .filter(Filter::eq("tag", "tag3"))
            .sort_by("price", Order::Asc),
        Query::new()
            .filter(Filter::and([low.clone(), Filter::exists("tag")]))
            .sort_by("price", Order::Desc),
        Query::new()
            .filter(Filter::missing("price"))
            .sort_by("tag", Order::Asc),
        Query::new()
            .filter(Filter::All)
            .group_by(["tag"])
            .reduce([Reducer::Count, Reducer::Sum("price".into())])
            .sort_groups_by(GroupKey::Field("tag".into()), Order::Asc),
        Query::new().filter(low).count_only(),
    ];
    for query in &queries {
        assert_eq!(copy.query(query)?, items.query(query)?, "{query:?}");
    }
    Ok(())
}

#[test]
fn records_expired_at_load_are_dropped() -> Result<()> {
    let dir = Dir::new("expired");
    let clock = clock();
    let db = Database::open(config(&dir.0, 2, &clock))?;
    let items = db.create_collection("items", Schema::new().text("t"))?;
    items.insert_with_ttl("short", &[("t", b"a")], Duration::from_secs(10))?;
    items.insert_with_ttl("long", &[("t", b"b")], Duration::from_secs(100))?;
    items.insert("forever", &[("t", b"c")])?;
    db.snapshot()?;

    clock.advance(Duration::from_secs(10)); // "short" is due exactly now
    let loaded = Database::open(config(&dir.0, 2, &clock))?;
    let copy = loaded.collection("items")?;
    assert!(!copy.exists("short"));
    assert_eq!(copy.len(), 2);
    // The absolute expiry time was kept: 90 s remain, not a fresh 100 s.
    assert_eq!(copy.ttl("long"), Some(Some(Duration::from_secs(90))));
    assert_eq!(copy.ttl("forever"), Some(None));
    // Dropped at load, not merely hidden.
    let count = copy.query(&Query::new().filter(Filter::eq("t", "a")).count_only())?;
    assert_eq!(count.total, 0);
    Ok(())
}

fn two_snapshots(dir: &Path) -> Result<Arc<ManualClock>> {
    let clock = clock();
    let db = Database::open(config(dir, 2, &clock))?;
    let items = db.create_collection("items", Schema::new().text("t"))?;
    items.insert("one", &[("t", b"1")])?;
    db.snapshot()?;
    items.insert("two", &[("t", b"2")])?;
    drop(db); // the final snapshot on close is the second one
    Ok(clock)
}

#[test]
fn damaged_newest_snapshot_falls_back_to_the_previous_good_one() -> Result<()> {
    let dir = Dir::new("fallback");
    let clock = two_snapshots(&dir.0)?;
    let files = snapshot_files(&dir.0);
    assert_eq!(files.len(), 2);
    let newest = &files[1];
    let good = fs::read(newest)?;

    for damage in 0..3 {
        let mut bytes = good.clone();
        match damage {
            0 => bytes.truncate(bytes.len() / 2),
            1 => {
                let at = bytes.len() / 2;
                bytes[at] ^= 0xff;
            }
            _ => bytes.clear(),
        }
        fs::write(newest, &bytes)?;
        let db = Database::open(config(&dir.0, 2, &clock))?;
        let items = db.collection("items")?;
        assert!(items.exists("one"), "damage {damage}");
        assert!(!items.exists("two"), "damage {damage}");
    }
    Ok(())
}

/// Whatever the damage hits first, a length, a name that is then there twice or one too many, a
/// number that is none: the checksum decides, and nothing that was loaded until then stays.
#[test]
fn any_damaged_byte_falls_back_to_the_older_snapshot() -> Result<()> {
    let dir = Dir::new("any-byte");
    let clock = clock();
    let config = Config {
        max_field_names: 3, // all of them used
        ..config(&dir.0, 1, &clock)
    };
    // Names that differ in one bit, so that a flip makes them equal.
    let schema = || Schema::new().text("b").numeric("c");
    let db = Database::new(config.clone());
    let items = db.create_collection("d", schema())?;
    items.insert("one", &[("b", b"old"), ("c", b"1"), ("x", b"y")])?;
    let (mut older, mut newer) = (Vec::new(), Vec::new());
    db.snapshot_to(&mut older)?;
    items.insert_with_ttl("one", &[("b", b"new"), ("c", b"2")], Duration::from_secs(9))?;
    items.insert("two", &[("b", b"new"), ("x", b"z")])?;
    db.create_collection("e", schema())?.insert("k", &[])?;
    db.snapshot_to(&mut newer)?;

    let open = |newest: &[u8]| {
        let _ = fs::remove_dir_all(&dir.0);
        fs::create_dir_all(&dir.0)?;
        fs::write(dir.0.join("snapshot-00000000000000000001.rsnap"), &older)?;
        fs::write(dir.0.join("snapshot-00000000000000000002.rsnap"), newest)?;
        Database::open(config.clone())
    };
    assert_eq!(open(&newer)?.list_collections(), vec!["d", "e"]);
    let falls_back = |newest: &[u8], what: &str| -> Result<()> {
        let db = open(newest).unwrap_or_else(|e| panic!("{what}: {e}"));
        assert_eq!(db.list_collections(), vec!["d"], "{what}");
        let items = db.collection("d")?;
        assert_eq!(items.len(), 1, "{what}");
        assert_eq!(items.ttl("one"), Some(None), "{what}");
        let mut fields: Vec<(String, Vec<u8>)> = items
            .get("one")
            .into_iter()
            .flatten()
            .map(|(name, value)| (name.to_string(), value))
            .collect();
        fields.sort();
        let old = [("b", "old"), ("c", "1"), ("x", "y")];
        assert_eq!(
            fields,
            old.map(|(name, value)| (name.to_owned(), value.into())),
            "{what}"
        );
        let old = Query::new().filter(Filter::eq("b", "old")).count_only();
        assert_eq!(items.query(&old)?.total, 1, "{what}");
        Ok(())
    };
    for at in 0..newer.len() {
        for flip in [0x01, 0x80, 0xff] {
            let mut bad = newer.clone();
            bad[at] ^= flip;
            falls_back(&bad, &format!("byte {at} changed by {flip:#x}"))?;
        }
        falls_back(&newer[..at], &format!("cut at {at}"))?;
    }
    Ok(())
}

/// The length of the first record's value covers most of the file.
#[test]
fn a_damaged_length_falls_back_to_the_older_snapshot() -> Result<()> {
    let dir = Dir::new("damaged-length");
    let clock = clock();
    let db = Database::open(config(&dir.0, 2, &clock))?;
    let items = db.create_collection("items", Schema::new().text("text"))?;
    items.insert("one", &[("text", b"old")])?;
    items.insert("two", &[("text", b"old")])?;
    db.snapshot()?;
    let filler = "x".repeat(1 << 20);
    for i in 0..20 {
        items.insert(
            &format!("k{i}"),
            &[("text", format!("{i} {filler}").as_bytes())],
        )?;
    }
    items.insert("one", &[("text", b"new")])?;
    drop(db); // writes the second snapshot

    let newest = snapshot_files(&dir.0).pop().expect("a snapshot");
    let mut bytes = fs::read(&newest)?;
    // A field of a record is its name and value, each after its length; the schema has a type there.
    let name = b"\x04\0\0\0text";
    let at = |from: usize| {
        let found = bytes[from..].windows(name.len()).position(|w| w == name);
        from + found.expect("a field") + name.len()
    };
    let length = at(at(0));
    let huge = u32::try_from(bytes.len() - length - 100).expect("small");
    assert!(huge > 16 << 20);
    bytes[length..length + 4].copy_from_slice(&huge.to_le_bytes());
    fs::write(&newest, &bytes)?;

    let db = Database::open(config(&dir.0, 2, &clock))?;
    let items = db.collection("items")?;
    assert_eq!(items.len(), 2);
    for key in ["one", "two"] {
        let fields = items.get(key).expect("a record");
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].1, b"old", "{key}");
    }
    let empty = Database::new(Config::default());
    let restored = empty.restore_bytes(&bytes, &[]);
    assert!(matches!(restored, Err(Error::CorruptSnapshot(_))));
    assert!(empty.list_collections().is_empty());
    Ok(())
}

#[test]
fn an_intact_record_larger_than_a_load_batch_loads() -> Result<()> {
    let dir = Dir::new("large-record");
    let clock = clock();
    let db = Database::open(config(&dir.0, 1, &clock))?;
    let items = db.create_collection("items", Schema::new().numeric("n"))?;
    let large: Vec<u8> = (0..20_000_000u32).map(|i| (i % 251) as u8).collect();
    for i in 0..5 {
        let n = i.to_string();
        let blob = if i % 2 == 1 { &large[i..] } else { b"small" };
        items.insert(&format!("k{i}"), &[("n", n.as_bytes()), ("blob", blob)])?;
    }
    db.snapshot()?;
    let bytes = fs::read(&snapshot_files(&dir.0)[0])?;

    let opened = Database::open(config(&dir.0, 1, &clock))?;
    let restored = Database::new(Config::default());
    restored.restore_bytes(&bytes, &[])?;
    for (what, loaded) in [("file", opened), ("bytes", restored)] {
        let copy = loaded.collection("items")?;
        assert_eq!(copy.len(), 5, "{what}");
        for i in 0..5 {
            let key = format!("k{i}");
            assert!(copy.get(&key) == items.get(&key), "{what}: {key}");
        }
    }
    Ok(())
}

/// An intact file that does not fit the settings is no damage: no older data instead of it.
#[test]
fn an_intact_snapshot_that_does_not_fit_is_not_passed_over() -> Result<()> {
    let dir = Dir::new("no-fit");
    let clock = clock();
    let db = Database::open(config(&dir.0, 1, &clock))?;
    let items = db.create_collection("items", Schema::new())?;
    items.insert("one", &[("a", b"1")])?;
    db.snapshot()?;
    items.insert("two", &[("b", b"2")])?;
    drop(db);
    let small = Config {
        max_field_names: 1,
        ..config(&dir.0, 1, &clock)
    };
    assert!(matches!(
        Database::open(small),
        Err(Error::TooManyFields(_))
    ));
    Ok(())
}

#[test]
fn only_damaged_snapshots_is_corrupt_snapshot_not_an_empty_database() -> Result<()> {
    let dir = Dir::new("corrupt");
    let clock = two_snapshots(&dir.0)?;
    for file in snapshot_files(&dir.0) {
        let mut bytes = fs::read(&file)?;
        bytes.truncate(bytes.len() - 1);
        fs::write(file, bytes)?;
    }
    assert!(matches!(
        Database::open(config(&dir.0, 2, &clock)),
        Err(Error::CorruptSnapshot(_))
    ));
    // Garbage with the right name is the only candidate in a fresh directory.
    let alone = Dir::new("corrupt-junk");
    fs::create_dir_all(&alone.0)?;
    fs::write(alone.0.join("snapshot-18446744073709551615.rsnap"), b"junk")?;
    assert!(matches!(
        Database::open(config(&alone.0, 2, &clock)),
        Err(Error::CorruptSnapshot(_))
    ));
    Ok(())
}

#[test]
fn missing_directory_opens_empty() -> Result<()> {
    let dir = Dir::new("empty");
    let clock = clock();
    let db = Database::open(config(&dir.0, 2, &clock))?;
    assert!(db.list_collections().is_empty());
    assert!(!dir.0.exists());
    Ok(())
}

#[test]
fn a_failed_write_keeps_the_previous_snapshot_and_leaves_no_temp_file() -> Result<()> {
    let dir = Dir::new("failed-write");
    let clock = clock();
    let db = Database::open(config(&dir.0, 2, &clock))?;
    db.create_collection("items", Schema::new())?
        .insert("k", &[])?;
    db.snapshot()?;
    // Make the next number predictable, then block it with a non-empty directory so
    // the final rename fails after the temp file was fully written.
    let first = snapshot_files(&dir.0).remove(0);
    let future = dir.0.join("snapshot-09000000000000000000.rsnap");
    fs::rename(&first, &future)?;
    let blocked = dir.0.join("snapshot-09000000000000000001.rsnap");
    fs::create_dir(&blocked)?;
    fs::write(blocked.join("x"), b"x")?;
    assert!(matches!(db.snapshot(), Err(Error::Io(_))));
    let names: Vec<String> = fs::read_dir(&dir.0)?
        .map(|e| e.map(|e| e.file_name().to_string_lossy().into_owned()))
        .collect::<std::io::Result<_>>()?;
    assert!(names.iter().all(|n| !n.ends_with(".tmp")), "{names:?}");
    fs::remove_dir_all(&blocked)?;
    let reopened = Database::open(config(&dir.0, 2, &clock))?;
    assert!(reopened.collection("items")?.exists("k"));
    Ok(())
}

#[test]
fn a_failed_periodic_snapshot_is_reported_and_tried_again() -> Result<()> {
    let dir = Dir::new("failed-periodic");
    let clock = clock();
    let db = Database::new(config(&dir.0, 2, &clock));
    db.create_collection("items", Schema::new())?
        .insert("k", &[])?;
    fs::create_dir_all(&dir.0)?;
    let first = dir.0.join("snapshot-09000000000000000000.rsnap");
    db.snapshot_to(fs::File::create(first)?)?;
    // The next number is taken by a directory that is not empty.
    let blocked = dir.0.join("snapshot-09000000000000000001.rsnap");
    fs::create_dir(&blocked)?;
    fs::write(blocked.join("x"), b"x")?;

    let (failed, failures) = mpsc::channel();
    let db = Database::open(Config {
        snapshot_interval: Some(Duration::from_millis(5)),
        snapshot_failed: Some(SnapshotFailed::new(move |error| {
            let _ = failed.send(matches!(error, Error::Io(_)));
        })),
        ..config(&dir.0, 2, &clock)
    })?;
    for _ in 0..3 {
        let is_io = failures.recv_timeout(Duration::from_secs(30));
        assert_eq!(is_io, Ok(true));
    }
    fs::remove_dir_all(&blocked)?;
    let start = Instant::now();
    while !blocked.is_file() {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "no snapshot written"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(db);
    let reopened = Database::open(config(&dir.0, 2, &clock))?;
    assert!(reopened.collection("items")?.exists("k"));
    Ok(())
}

#[test]
fn the_last_snapshot_has_its_time_and_its_error() -> Result<()> {
    let dir = Dir::new("last");
    let clock = clock();
    assert_eq!(Database::open(Config::default())?.last_snapshot(), None);
    let db = Database::open(config(&dir.0, 2, &clock))?;
    db.create_collection("items", Schema::new())?;
    assert_eq!(db.last_snapshot(), Some(LastSnapshot::default()));
    let before = SystemTime::now();
    db.snapshot()?;
    let first = db.last_snapshot().expect("a directory");
    assert!(first.written >= Some(before) && first.written <= Some(SystemTime::now()));
    assert_eq!(first.error, None);

    // A file in the place of the directory: the old time stays.
    let aside = dir.0.with_extension("aside");
    let _ = fs::remove_dir_all(&aside);
    fs::rename(&dir.0, &aside)?;
    fs::write(&dir.0, b"x")?;
    let error = db.snapshot().expect_err("no directory").to_string();
    let failed = db.last_snapshot().expect("a directory");
    assert_eq!(failed.written, first.written);
    assert_eq!(failed.error, Some(error));

    fs::remove_file(&dir.0)?;
    fs::rename(&aside, &dir.0)?;
    std::thread::sleep(Duration::from_millis(5));
    db.snapshot()?;
    let good = db.last_snapshot().expect("a directory");
    assert!(good.written > first.written);
    assert_eq!(good.error, None);
    drop(db);

    // The time of the file that is loaded, not of a newer one that is damaged.
    let files = snapshot_files(&dir.0);
    assert_eq!(files.len(), 2);
    let long_ago = UNIX_EPOCH + Duration::from_secs(1_234_567);
    fs::File::options()
        .write(true)
        .open(&files[0])?
        .set_modified(long_ago)?;
    let newest = fs::metadata(&files[1])?.modified()?;
    let written = |db: &Database| db.last_snapshot().and_then(|last| last.written);
    let reopened = Database::open(config(&dir.0, 2, &clock))?;
    assert_eq!(written(&reopened), Some(newest));
    std::mem::forget(reopened); // no final snapshot
    fs::write(&files[1], b"damaged")?;
    let reopened = Database::open(config(&dir.0, 2, &clock))?;
    assert_eq!(written(&reopened), Some(long_ago));

    // The timer notes its snapshots too, before it reports a failure.
    drop(reopened);
    let (failed, failures) = mpsc::channel();
    let db = Database::open(Config {
        snapshot_interval: Some(Duration::from_millis(5)),
        snapshot_failed: Some(SnapshotFailed::new(move |error| {
            let _ = failed.send(error.to_string());
        })),
        ..config(&dir.0, 2, &clock)
    })?;
    let opened = written(&db);
    let wait = |what: &str, done: &dyn Fn() -> bool| {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < Duration::from_secs(30), "{what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    wait("no snapshot of the timer", &|| written(&db) > opened);
    fs::rename(&dir.0, &aside)?;
    // The timer may have made the directory again already.
    wait("the directory is not replaced", &|| {
        let _ = fs::remove_dir_all(&dir.0);
        fs::write(&dir.0, b"x").is_ok()
    });
    let error = failures
        .recv_timeout(Duration::from_secs(30))
        .expect("a failure");
    assert!(!error.is_empty());
    wait("no error of the timer", &|| {
        db.last_snapshot().is_some_and(|last| last.error.is_some())
    });
    fs::remove_file(&dir.0)?;
    wait("the error stays", &|| {
        db.last_snapshot().is_some_and(|last| last.error.is_none())
    });
    drop(db);
    let _ = fs::remove_dir_all(&aside);
    Ok(())
}

#[test]
fn a_damaged_file_does_not_use_up_the_fallback() -> Result<()> {
    let dir = Dir::new("prune");
    let clock = two_snapshots(&dir.0)?;
    let files = snapshot_files(&dir.0);
    let newest = files.last().expect("two files");
    let mut bytes = fs::read(newest)?;
    bytes.truncate(bytes.len() / 2);
    fs::write(newest, bytes)?;
    fs::write(
        dir.0.join("snapshot-00000000000000000001.rsnap.tmp"),
        b"stale",
    )?;
    let db = Database::open(config(&dir.0, 2, &clock))?;
    db.snapshot()?;
    db.snapshot()?;
    drop(db);
    // After the damaged file is gone, two intact snapshots remain to fall back on.
    let intact = snapshot_files(&dir.0);
    assert_eq!(intact.len(), 2, "{intact:?}");
    for file in &intact {
        assert!(fs::read(file)?.len() > 20);
    }
    let newest = intact.last().expect("two files");
    let mut bytes = fs::read(newest)?;
    bytes.truncate(bytes.len() / 2);
    fs::write(newest, bytes)?;
    assert!(Database::open(config(&dir.0, 2, &clock))?
        .collection("items")?
        .exists("one"));
    Ok(())
}

#[test]
fn keeps_two_snapshots_and_leaves_no_temp_files() -> Result<()> {
    let dir = Dir::new("retention");
    let clock = clock();
    let db = Database::open(config(&dir.0, 2, &clock))?;
    db.create_collection("c", Schema::new())?;
    for _ in 0..5 {
        db.snapshot()?;
    }
    let files = snapshot_files(&dir.0);
    assert_eq!(files.len(), 2, "{files:?}");
    assert!(files
        .iter()
        .all(|f| f.extension().is_some_and(|e| e == "rsnap")));
    Ok(())
}

#[test]
fn snapshot_needs_a_directory_and_new_never_touches_it() -> Result<()> {
    let dir = Dir::new("new-is-memory");
    let clock = clock();
    let db = Database::new(config(&dir.0, 1, &clock));
    db.create_collection("c", Schema::new())?;
    assert!(
        matches!(db.snapshot(), Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::InvalidInput)
    );
    db.close();
    assert!(!dir.0.exists());
    let no_dir = Database::open(Config::default())?;
    assert!(no_dir.snapshot().is_err());
    Ok(())
}

#[test]
fn close_writes_a_final_snapshot_and_drop_does_too() -> Result<()> {
    let dir = Dir::new("final");
    let clock = clock();
    let db = Database::open(config(&dir.0, 2, &clock))?;
    db.create_collection("c", Schema::new())?.insert("k", &[])?;
    db.close();
    db.collection("c")?.insert("after-close", &[])?;
    drop(db); // writes made after an explicit close are saved by the drop
    let db = Database::open(config(&dir.0, 2, &clock))?;
    assert!(db.collection("c")?.exists("after-close"));
    drop(db);

    let db = Database::open(config(&dir.0, 2, &clock))?;
    assert!(db.collection("c")?.exists("k"));
    db.collection("c")?.insert("later", &[])?;
    drop(db); // dropping closes
    let db = Database::open(config(&dir.0, 2, &clock))?;
    assert!(db.collection("c")?.exists("later"));
    Ok(())
}

#[test]
fn the_timer_writes_snapshots() -> Result<()> {
    let dir = Dir::new("timer");
    let clock = clock();
    let db = Database::open(Config {
        snapshot_interval: Some(Duration::from_millis(5)),
        ..config(&dir.0, 2, &clock)
    })?;
    db.create_collection("c", Schema::new())?.insert("k", &[])?;
    let start = Instant::now();
    while snapshot_files(&dir.0).is_empty() {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "no snapshot written"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    db.close();
    assert_eq!(
        Config::default().snapshot_interval,
        Some(Duration::from_secs(300))
    );
    Ok(())
}

#[test]
fn reads_and_writes_keep_working_while_snapshots_run() -> Result<()> {
    let dir = Dir::new("concurrent");
    let clock = clock();
    let db = Database::open(config(&dir.0, 8, &clock))?;
    let items = db.create_collection("items", Schema::new().text("t").numeric("n"))?;
    for i in 0..3000 {
        items.insert(&format!("seed-{i}"), &[("t", b"x"), ("n", b"1")])?;
    }
    let done = AtomicBool::new(false);
    let snapshots = std::thread::scope(|scope| {
        let snapper = scope.spawn(|| -> Result<usize> {
            let mut n = 0;
            while !done.load(Ordering::SeqCst) {
                db.snapshot()?;
                n += 1;
            }
            Ok(n)
        });
        let start = Instant::now();
        let mut i = 0;
        while start.elapsed() < Duration::from_millis(500) {
            let key = format!("live-{i}");
            items.insert(&key, &[("t", b"y"), ("n", b"2")])?;
            assert!(items.exists(&key));
            assert!(items.exists(&format!("seed-{}", i % 3000)));
            let hits = items.query(&Query::new().filter(Filter::eq("t", "y")).count_only())?;
            assert_eq!(hits.total, i as u64 + 1);
            i += 1;
        }
        done.store(true, Ordering::SeqCst);
        snapper.join().expect("snapshot thread")
    })?;
    assert!(snapshots >= 1);
    // The newest snapshot is complete and loadable.
    let loaded = Database::open(config(&dir.0, 8, &clock))?;
    assert!(loaded.collection("items")?.len() >= 3000);
    Ok(())
}

#[test]
fn synonym_groups_after_a_reload_and_a_drop() -> Result<()> {
    let dir = Dir::new("synonyms");
    fs::create_dir_all(&dir.0)?;
    let open = || -> Result<Rations> {
        Ok(Rations::over(Database::open(Config {
            snapshot_dir: Some(dir.0.clone()),
            snapshot_interval: None,
            ..Config::default()
        })?))
    };
    // A snapshot written before indexes had synonym groups.
    fs::copy(
        concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/before-t276.rsnap"
        ),
        dir.0.join("snapshot-00000001797979475122.rsnap"),
    )?;
    let index = IndexDefinition::new("ix").field(IndexField::text("t"));
    let engine = open()?;
    assert!(engine.synonym_groups("shop")?.is_empty());
    engine.create_index(&index)?;
    engine.set_synonym_group("ix", "g", &["car", "auto"])?;
    engine.hash_set("d", &[("t", &b"auto"[..])])?;
    engine.db().snapshot()?;
    drop(engine);

    let engine = open()?;
    let groups = [("g".to_owned(), vec!["car".to_owned(), "auto".to_owned()])];
    assert_eq!(engine.synonym_groups("ix")?, groups);
    assert_eq!(engine.search("ix", "car", &SearchOptions::new())?.total, 1);
    engine.drop_index("ix", false)?;
    engine.create_index(&index)?;
    assert!(engine.synonym_groups("ix")?.is_empty());
    assert_eq!(engine.search("ix", "car", &SearchOptions::new())?.total, 0);
    Ok(())
}
