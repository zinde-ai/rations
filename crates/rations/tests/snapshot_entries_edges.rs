//! Edges of a snapshot that arrives with log entries between its shards: writers on other threads,
//! expiry and clocks that differ, index changes, and entries that are large or odd.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rations::db::{Config, Database, SnapshotPart};
use rations::engine::{IndexDefinition, IndexField, Rations, SearchOptions};
use rations::expiry::{Clock, ManualClock};
use rations::schema::Schema;
use rations::suggest::GetOptions;
use rations::Result;

const START: Duration = Duration::from_secs(1_000_000);

fn clock_at(time: SystemTime) -> Arc<ManualClock> {
    Arc::new(ManualClock::new(time))
}

fn config(shards: usize, clock: &Arc<ManualClock>, log: bool) -> Config {
    Config {
        shards_per_collection: NonZeroUsize::new(shards).expect("nonzero"),
        clock: clock.clone(),
        log_enabled: log,
        ..Config::default()
    }
}

fn schema() -> Schema {
    Schema::new().text("t").numeric("n")
}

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

type Record = (Vec<(String, Vec<u8>)>, Option<Option<Duration>>);

/// Every record of every collection, with its expiry.
fn dump(db: &Database, keys: &[String]) -> BTreeMap<String, BTreeMap<String, Record>> {
    let mut out = BTreeMap::new();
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

/// Sends a snapshot of `source` with the entries between its shards to `part`, as a master does.
/// `write` runs after each shard was read. Returns the first entry that was not sent.
fn send_parts(
    source: &Database,
    mut part: impl FnMut(SnapshotPart),
    mut write: impl FnMut(usize) -> Result<()>,
) -> Result<u64> {
    let mut next = source.latest_lsn() + 1;
    let (mut bytes, mut shard) = (Vec::new(), 0);
    source.snapshot_between_shards(&mut bytes, |bytes, lsn| {
        if next <= lsn {
            let mut entries = source.log_from(next).expect("buffered");
            entries.retain(|entry| entry.lsn <= lsn);
            next = lsn + 1;
            part(SnapshotPart::Bytes(std::mem::take(*bytes)));
            part(SnapshotPart::Entries(entries));
        }
        write(shard).map_err(io::Error::other)?;
        shard += 1;
        Ok(())
    })?;
    part(SnapshotPart::Bytes(bytes));
    Ok(next)
}

/// Loads `parts` and every later entry of `source`, as a replica does.
fn load(target: &Database, parts: Vec<SnapshotPart>, source: &Database, next: u64) -> Result<()> {
    let _refusing = target.refuse_missing();
    let mut restored = target.restore_with_entries(parts.into_iter().map(Ok))?;
    for entry in source.log_from(next).expect("buffered") {
        target.apply_restored(&mut restored, &entry)?;
    }
    Ok(())
}

/// Stops the writers when dropped, also by a panic: the scope would wait for them forever.
struct StopOnDrop<'a>(&'a AtomicBool);

impl Drop for StopOnDrop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Writers on several threads share the keys, and one drops and creates collections, while another
/// thread loads what has been sent.
#[test]
fn concurrent_writers_between_the_shards_give_the_source() -> Result<()> {
    const NAMES: [&str; 3] = ["a", "b", "c"];
    /// The most writes from one shard to the next. Without a limit the writers outrun the thread that
    /// loads, each batch takes longer than the one before, and the log drops entries not yet sent.
    const WRITES_PER_SHARD: usize = 200;
    let keys: Vec<String> = (0..60).map(|i| format!("k{i}")).collect();
    let mut between = 0;
    for round in 1..=30u64 {
        let clock = clock_at(UNIX_EPOCH + START);
        let source = Database::new(config(16, &clock, true));
        for name in NAMES {
            let c = source.create_collection(name, schema())?;
            for key in &keys {
                c.insert(key, &[("n", b"0"), ("t", b"first")])?;
            }
        }
        let target = Database::new(config(5, &clock, false));
        let stop = AtomicBool::new(false);
        let writes = AtomicUsize::new(0);
        std::thread::scope(|scope| -> Result<()> {
            let stopping = StopOnDrop(&stop);
            let mut writers = Vec::new();
            for thread in 0..4u64 {
                let (source, stop, writes) = (&source, &stop, &writes);
                writers.push(scope.spawn(move || {
                    let mut rng = Rng((round * 31 + thread + 1) * 0x9E37_79B9);
                    while !stop.load(Ordering::Acquire) {
                        if writes.fetch_add(1, Ordering::AcqRel) >= WRITES_PER_SHARD {
                            std::thread::yield_now();
                            continue;
                        }
                        let name = NAMES[rng.below(3)];
                        if thread == 0 && rng.below(50) == 0 {
                            drop(source.drop_collection(name));
                            drop(source.create_collection(name, schema()));
                        }
                        let Ok(c) = source.collection(name) else {
                            continue;
                        };
                        let key = format!("k{}", rng.below(60));
                        let n = rng.below(1000).to_string();
                        match rng.below(6) {
                            0 | 1 => drop(c.insert(&key, &[("n", n.as_bytes())])),
                            2 => drop(c.set_fields(&key, &[("t", n.as_bytes())])),
                            3 => drop(c.delete(&key)),
                            4 => drop(c.expire(&key, Duration::from_secs(60))),
                            _ => drop(c.remove_fields(&key, &["t"])),
                        }
                    }
                }));
            }
            let (to, parts) = mpsc::sync_channel(1);
            let target = &target;
            let loading = scope.spawn(move || {
                let refusing = target.refuse_missing();
                let restored = target.restore_with_entries(parts.into_iter().map(Ok));
                drop(refusing);
                restored
            });
            let next = send_parts(
                &source,
                |part| {
                    between += usize::from(matches!(part, SnapshotPart::Entries(_)));
                    // A load that failed says why below.
                    drop(to.send(part));
                },
                |_| {
                    writes.store(0, Ordering::Release);
                    std::thread::sleep(Duration::from_micros(100));
                    Ok(())
                },
            );
            drop(stopping);
            drop(to);
            let mut restored = loading.join().expect("no panic")?;
            // Their last writes are in the log only once they are done.
            for writer in writers {
                writer.join().expect("no panic");
            }
            let _refusing = target.refuse_missing();
            for entry in source.log_from(next?).expect("buffered") {
                target.apply_restored(&mut restored, &entry)?;
            }
            Ok(())
        })?;
        assert_eq!(dump(&target, &keys), dump(&source, &keys), "round {round}");
    }
    assert!(between > 100, "{between} batches between the shards");
    Ok(())
}

/// Records become due, are written anew, and have their expiry moved between the shards, while the
/// clock of the target is behind or ahead.
#[test]
fn expiry_between_the_shards_gives_the_source() -> Result<()> {
    let keys: Vec<String> = (0..30).map(|i| format!("k{i}")).collect();
    let mut expired = 0;
    for seed in 1..=200u64 {
        let mut rng = Rng(seed * 0x9E37_79B9);
        let clock = clock_at(UNIX_EPOCH + START);
        let source = Database::new(config(4, &clock, true));
        let colls = [
            source.create_collection("a", schema())?,
            source.create_collection("b", schema())?,
        ];
        let mut write = |rng: &mut Rng| -> Result<()> {
            for _ in 0..rng.below(20) {
                let c = &colls[rng.below(2)];
                let key = format!("k{}", rng.below(30));
                let ttl = Duration::from_millis(1 + rng.below(8000) as u64);
                let n = rng.below(1000).to_string();
                match rng.below(8) {
                    0 | 1 => c.insert_with_ttl(&key, &[("n", n.as_bytes()), ("t", b"x")], ttl)?,
                    2 | 3 => drop(c.expire(&key, ttl)),
                    4 => drop(c.persist(&key)),
                    5 => c.set_fields(&key, &[("n", n.as_bytes())])?,
                    6 => drop(c.remove_fields(&key, &["t"])),
                    _ => {
                        let before = colls[0].len() + colls[1].len();
                        clock.advance(Duration::from_millis(rng.below(2000) as u64));
                        expired += before - colls[0].len() - colls[1].len();
                    }
                }
            }
            Ok(())
        };
        for _ in 0..10 {
            write(&mut rng)?;
        }
        let mut parts = Vec::new();
        let next = send_parts(&source, |part| parts.push(part), |_| write(&mut rng))?;
        write(&mut rng)?;
        let end = clock.now();
        for start in [
            UNIX_EPOCH,
            UNIX_EPOCH + START,
            end,
            end + Duration::from_secs(5),
            end + Duration::from_secs(3600),
        ] {
            let late = clock_at(start);
            let target = Database::new(config(3, &late, false));
            target.keep_due(true);
            load(&target, parts.clone(), &source, next)?;
            // The master tells its clock now, and both read at the same time.
            late.set(end);
            target.keep_due(false);
            assert_eq!(
                dump(&target, &keys),
                dump(&source, &keys),
                "seed {seed}, clock at {start:?}"
            );
        }
    }
    assert!(expired > 100, "{expired} records expired");
    Ok(())
}

/// What the calls of an engine show: its indexes, what they find, its hashes and suggestions.
fn shown(engine: &Rations) -> Vec<String> {
    let mut out = Vec::new();
    let mut names = engine.list_indexes().expect("list");
    names.sort();
    for name in names.iter().map(String::as_str).chain(["x", "y"]) {
        out.push(format!("{name}: {:?}", engine.definition(name).ok()));
        for query in ["*", "@cat:{red}", "@n:[0 500]", "@body:word"] {
            let options = SearchOptions::new().limit(0, 1000);
            let found = engine.search(name, query, &options).ok().map(|found| {
                let documents: BTreeSet<String> = found
                    .documents
                    .iter()
                    .map(|document| document.key.clone())
                    .collect();
                (found.total, documents)
            });
            out.push(format!("{name} {query}: {found:?}"));
        }
    }
    for i in 0..60 {
        let key = format!("p{}:{i}", i % 3);
        let mut fields = engine.hash_get_all(&key).expect("hash");
        fields.sort();
        out.push(format!("{key}: {fields:?} {:?}", engine.ttl(&key)));
    }
    let options = GetOptions {
        with_scores: true,
        with_payloads: true,
        max: Some(100),
        ..GetOptions::default()
    };
    out.push(format!(
        "{:?}",
        engine.suggest_get("d", "te", &options).ok()
    ));
    out
}

/// Indexes are created, altered and dropped, and aliases moved, between any two shards.
#[test]
fn index_changes_between_the_shards_give_the_source() -> Result<()> {
    let mut changes = [0; 5];
    for seed in 1..=120u64 {
        let mut rng = Rng(seed * 0x9E37_79B9);
        let clock = clock_at(UNIX_EPOCH + START);
        let source = Rations::over(Database::new(config(3, &clock, true)));
        let mut write = |rng: &mut Rng, count: usize| {
            for _ in 0..count {
                let i = rng.below(60);
                let key = format!("p{}:{i}", i % 3);
                let name = ["i0", "i1", "i2"][rng.below(3)];
                let n = rng.below(1000).to_string();
                let red: &[u8] = [&b"red"[..], b"blue"][rng.below(2)];
                match rng.below(30) {
                    0 | 1 => {
                        let index = IndexDefinition::new(name)
                            .prefix(&format!("p{}:", rng.below(3)))
                            .field(IndexField::tag("cat"));
                        changes[0] += usize::from(source.create_index(&index).is_ok());
                    }
                    2 => {
                        let field = [IndexField::numeric("n"), IndexField::text("body")];
                        let field = &field[rng.below(2)..][..1];
                        changes[1] += usize::from(source.alter_index(name, field).is_ok());
                    }
                    3 => {
                        let with_hashes = rng.below(3) == 0;
                        changes[2] += usize::from(source.drop_index(name, with_hashes).is_ok());
                    }
                    4 => {
                        let alias = ["x", "y"][rng.below(2)];
                        changes[3] += usize::from(source.update_alias(alias, name).is_ok());
                    }
                    5 => changes[4] += usize::from(source.delete_alias("x").is_ok()),
                    6 => drop(source.delete(&key)),
                    7 => drop(source.expire(&key, Duration::from_secs(60))),
                    8 => drop(source.hash_remove(&key, &["cat"])),
                    9 => {
                        let text = format!("text{}", rng.below(20));
                        drop(source.suggest_add("d", &text, 1.0, rng.below(2) == 0, Some(red)));
                    }
                    _ => {
                        let pairs = [("cat", red), ("n", n.as_bytes()), ("body", b"a word")];
                        let from = rng.below(3);
                        source.hash_set(&key, &pairs[from..]).expect("hash");
                    }
                }
            }
        };
        write(&mut rng, 150);
        let mut parts = Vec::new();
        let next = send_parts(
            source.db(),
            |part| parts.push(part),
            |_| {
                let count = rng.below(12);
                write(&mut rng, count);
                Ok(())
            },
        )?;
        write(&mut rng, 10);
        let target = Database::new(config(4, &clock, false));
        load(&target, parts, source.db(), next)?;
        assert_eq!(
            target.list_collections(),
            source.db().list_collections(),
            "seed {seed}"
        );
        assert_eq!(shown(&Rations::over(target)), shown(&source), "seed {seed}");
    }
    assert!(changes.iter().all(|&n| n > 50), "{changes:?}");
    Ok(())
}

/// Entries of many sizes, keys that are empty, long or not ASCII, collections without a name or a
/// record, and one byte at a time.
#[test]
fn large_and_odd_entries_between_the_shards_give_the_source() -> Result<()> {
    let clock = clock_at(UNIX_EPOCH + START);
    let source = Database::new(config(4, &clock, true));
    let mut keys = vec![
        String::new(),
        "\0".to_owned(),
        "\u{1F600}\u{0301}é".to_owned(),
        "x".repeat(100_000),
    ];
    keys.extend((0..20).map(|i| format!("k{i}")));
    let odd = "名\u{1F980}";
    for name in ["", odd, "z"] {
        source.create_collection(name, schema())?;
    }
    for key in &keys {
        source.collection("")?.insert(key, &[("t", b"old")])?;
        source.collection(odd)?.insert(key, &[("t", b"old")])?;
    }
    let mut parts = Vec::new();
    let next = send_parts(
        &source,
        |part| match part {
            SnapshotPart::Bytes(bytes) => {
                parts.push(SnapshotPart::Bytes(Vec::new()));
                parts.extend(bytes.iter().map(|&b| SnapshotPart::Bytes(vec![b])));
            }
            entries => {
                parts.push(SnapshotPart::Entries(Vec::new()));
                parts.push(entries);
            }
        },
        |shard| {
            let value = vec![b'v'; 3 << 20 >> (4 * (shard % 5))];
            for (i, key) in keys.iter().enumerate() {
                let c = source.collection(["", odd, "z"][(i + shard) % 3])?;
                match i % 4 {
                    0 if i < 4 => c.insert(key, &[("raw", &value)])?,
                    1 => c.set_fields(key, &[("", b""), ("é", b"\xff\0")])?,
                    2 => drop(c.delete(key)),
                    _ => c.insert(key, &[])?,
                }
            }
            Ok(())
        },
    )?;
    let target = Database::new(config(3, &clock, false));
    load(&target, parts, &source, next)?;
    assert_eq!(dump(&target, &keys), dump(&source, &keys));
    Ok(())
}

/// A database without a collection has no shard: whatever is made meanwhile comes after the end.
#[test]
fn a_snapshot_without_a_shard_takes_everything_after_its_end() -> Result<()> {
    let clock = clock_at(UNIX_EPOCH + START);
    let source = Database::new(config(2, &clock, true));
    let mut parts = Vec::new();
    let next = send_parts(&source, |part| parts.push(part), |_| unreachable!())?;
    source.create_collection("a", schema())?.insert("k", &[])?;
    source.drop_collection("a")?;
    source.create_collection("a", schema())?.insert("k2", &[])?;
    let target = Database::new(config(2, &clock, false));
    load(&target, parts, &source, next)?;
    let keys = ["k".to_owned(), "k2".to_owned()];
    assert_eq!(dump(&target, &keys), dump(&source, &keys));
    Ok(())
}
